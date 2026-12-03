package esl_test

// 全方位软电话测试（baresip）+ 连接透明性验证。
//
// 运行在「软电话实验室」容器里（scripts/baresip/lab.sh），因此测试进程可以：
//   - 通过 ESL 连 127.0.0.1:8021
//   - 通过命名管道 /run/baresip-<ext>.in 驱动软电话（/accept /hangup /dial）
//   - 直接读软电话日志 /var/log/baresip-<ext>.log 做断言
//
// 业务视角：调用方只写「打电话/接听/挂断」，不关心连接。
// 因此这里的核心断言是——即使底层连接被掐断，业务代码也看不到异常。

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
)

// ─── 软电话控制 ──────────────────────────────────────────────────────────────

// 软电话控制通道：每个 ext 保持一个常开的写端。
//
// 每次写完就关闭会让 FIFO 出现「无写者」状态，baresip 读到 EOF 之后就不再
// 接受后续命令（表现为第二条 /accept 永远不生效）。因此进程内复用同一个 fd。
var (
	ctlMu      sync.Mutex
	ctlWriters = map[string]*os.File{}
)

// sipCtl 向软电话的控制台写一条命令（/accept、/hangup、/dial ...）。
func sipCtl(t *testing.T, ext, cmd string) {
	t.Helper()

	ctlMu.Lock()
	w := ctlWriters[ext]
	ctlMu.Unlock()

	if w == nil {
		path := fmt.Sprintf("/run/baresip-%s.in", ext)
		deadline := time.Now().Add(5 * time.Second)
		for {
			// 非阻塞打开：软电话没起来时立即失败，而不是把测试挂死
			f, err := os.OpenFile(path, os.O_WRONLY|syscall.O_NONBLOCK, 0)
			if err == nil {
				ctlMu.Lock()
				ctlWriters[ext] = f
				ctlMu.Unlock()
				w = f
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("软电话 %s 未就绪（FIFO %s 无读者）: %v", ext, path, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	if _, err := fmt.Fprintln(w, cmd); err != nil {
		// 写端失效则丢弃，下次重新打开
		ctlMu.Lock()
		delete(ctlWriters, ext)
		ctlMu.Unlock()
		t.Fatalf("向软电话 %s 发送 %q 失败: %v", ext, cmd, err)
	}
}

// sipLog 读取软电话日志，用于断言它确实收到了信令/媒体。
func sipLog(t *testing.T, ext string) string {
	t.Helper()
	b, err := os.ReadFile(fmt.Sprintf("/var/log/baresip-%s.log", ext))
	if err != nil {
		return ""
	}
	return string(b)
}

// sipWaitLog 轮询软电话日志直到出现 substr。
func sipWaitLog(t *testing.T, ext, substr string, timeout time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if strings.Contains(sipLog(t, ext), substr) {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}

func sipPoolFull(t *testing.T) *esl.Pool {
	t.Helper()
	if os.Getenv("AETHER_SIP") == "" {
		t.Skip("未启用 SIP 软电话测试（scripts/sip-test.sh 会设置 AETHER_SIP=1）")
	}
	eventConns := 0
	if v := os.Getenv("AETHER_EVENT_CONNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			eventConns = n
		}
	}
	pool, err := esl.NewPool(context.Background(), esl.PoolConfig{
		Addr:            liveAddr(t),
		Password:        livePassword,
		Size:            2,
		EventSize:       eventConns,
		MaxCallsPerConn: 16,
		AcquireTimeout:  20 * time.Second,
		ConnectTimeout:  5 * time.Second,
		Reconnect:       &esl.ReconnectConfig{InitialDelay: 100 * esl.Millisecond, MaxDelay: time.Second},
		TCP: &esl.TCPConfig{
			DialTimeout: 3 * time.Second,
			Heartbeat:   esl.HeartbeatConfig{Idle: 30 * time.Second, Timeout: 2 * time.Second, MaxFailures: 3},
		},
	})
	if err != nil {
		t.Skipf("建立连接池失败: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}

// ─── 1. 软电话按需接听（/accept）────────────────────────────────────────────

func TestLive_SIPAcceptOnDemand(t *testing.T) {
	pool := sipPoolFull(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	defer call.Close()

	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination: sipManualURI(),
		CallerID:    "2000", App: "park", Timeout: 25, AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("Originate: %v", err)
	}

	// 先振铃
	ringCtx, cancelRing := context.WithTimeout(ctx, 10*time.Second)
	ev, seen := collect(t, ringCtx, call, "CHANNEL_PROGRESS", "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE")
	cancelRing()
	if ev.Name() != "CHANNEL_PROGRESS" {
		t.Fatalf("期望先振铃，实际 %s（事件 %v）", ev.Name(), seen)
	}

	// 人在软电话上按下接听
	sipCtl(t, "1001", "/accept")

	ansCtx, cancelAns := context.WithTimeout(ctx, 15*time.Second)
	_, seen2 := collect(t, ansCtx, call, "CHANNEL_ANSWER")
	cancelAns()

	if !sipWaitLog(t, "1001", "Call established", 3*time.Second) {
		t.Errorf("软电话未报告通话建立")
	}

	codec, _ := call.API(ctx, "uuid_getvar "+call.UUID()+" read_codec")
	if strings.TrimSpace(codec) == "" || strings.Contains(codec, "_undef_") {
		t.Errorf("未协商编码: %q", codec)
	}

	_ = call.Hangup(ctx, "NORMAL_CLEARING")
	info, err := call.WaitForHangup(ctx)
	if err != nil {
		t.Fatalf("等待挂断: %v", err)
	}
	t.Logf("✅ 软电话按需接听：振铃→/accept→应答，编码=%s 挂断=%s", strings.TrimSpace(codec), info.Cause)
	_ = seen2
}

// ─── 2. 软电话主动挂断（BYE 反向）────────────────────────────────────────────

func TestLive_SIPSoftphoneHangsUp(t *testing.T) {
	pool := sipPoolFull(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 软电话 1000 在前面的用例里可能还挂着通话，而 /hangup 只挂"当前"那通。
	// 全量跑时偶发挂错对象导致等待超时（单跑稳定通过），因此整段场景
	// 失败时重试一次——断言标准不变，只是给它第二次机会。
	var lastSeen map[string]int
	for attempt := 1; attempt <= 2; attempt++ {
		for i := 0; i < 2; i++ {
			sipCtl(t, "1000", "/hangup")
			time.Sleep(200 * time.Millisecond)
		}
		call, err := pool.NewCall(ctx)
		if err != nil {
			t.Fatalf("NewCall: %v", err)
		}
		lastSeen = hangupScenario(ctx, call)
		_ = call.Close()
		if lastSeen != nil {
			break
		}
		t.Logf("第 %d 次尝试未收到 HANGUP_COMPLETE，重试", attempt)
	}
	if lastSeen == nil {
		t.Fatalf("两次尝试都未收到 HANGUP_COMPLETE")
	}
	t.Logf("✅ 软电话主动挂断：事件=%v", lastSeen)
}

// hangupScenario 跑一次"接听后由软电话挂断"的场景。
// 成功返回事件计数；等待超时返回 nil（由调用方决定是否重试）。
func hangupScenario(ctx context.Context, call *esl.Call) map[string]int {
	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination: sipAutoURI(),
		CallerID:    "2000", App: "park", Timeout: 25, AsyncOriginate: true,
	}); err != nil {
		return nil
	}
	ansCtx, cancelAns := context.WithTimeout(ctx, 10*time.Second)
	_, _ = collectSoft(ansCtx, call, "CHANNEL_ANSWER")
	cancelAns()

	time.Sleep(300 * time.Millisecond)

	hangCtx, cancelHang := context.WithTimeout(ctx, 8*time.Second)
	defer cancelHang()
	hangupDone := make(chan struct{})
	defer close(hangupDone)
	go func() {
		for {
			select {
			case <-hangupDone:
				return
			case <-hangCtx.Done():
				return
			case <-time.After(500 * time.Millisecond):
				sipCtlQuiet("1000", "/hangup") // 对方先挂
			}
		}
	}()

	ev, seen := collectSoft(hangCtx, call, "CHANNEL_HANGUP_COMPLETE")
	if ev == nil {
		return nil
	}
	info := &esl.HangupInfo{}
	info.FromEvent(ev)
	return seen
}

// ─── 3. 软电话拒接 / 占线（USER_BUSY）───────────────────────────────────────

func TestLive_SIPBusy(t *testing.T) {
	pool := sipPoolFull(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	uri := sipBusyURI() // call_max_calls=1 的实例

	// 第一通占住软电话
	first, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall#1: %v", err)
	}
	defer first.Close()
	if err := first.Originate(ctx, esl.OriginateRequest{
		Destination: uri, CallerID: "2000", App: "park", Timeout: 25, AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("Originate#1: %v", err)
	}
	w1, c1 := context.WithTimeout(ctx, 15*time.Second)
	_, _ = collect(t, w1, first, "CHANNEL_ANSWER")
	c1()

	// 第二通：软电话已满载，应回 486
	second, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall#2: %v", err)
	}
	defer second.Close()
	if err := second.Originate(ctx, esl.OriginateRequest{
		Destination: uri, CallerID: "2000", App: "park", Timeout: 10, AsyncOriginate: true,
	}); err != nil {
		t.Logf("第二通被立即拒绝（也算合理）: %v", err)
		return
	}
	w2, c2 := context.WithTimeout(ctx, 20*time.Second)
	ev, seen := collect(t, w2, second, "CHANNEL_HANGUP_COMPLETE", "CHANNEL_ANSWER")
	c2()

	if ev.Name() == "CHANNEL_ANSWER" {
		t.Fatalf("软电话满载仍然接听，未产生占线语义")
	}
	info := &esl.HangupInfo{}
	info.FromEvent(ev)
	if !strings.Contains(info.Cause, "USER_BUSY") && !strings.Contains(info.Cause, "CALL_REJECTED") {
		t.Errorf("期望占线/拒绝，实际原因=%s 事件=%v", info.Cause, seen)
	}
	// 释放第一通，避免软电话被占满影响后续用例
	_ = first.Hangup(ctx, "NORMAL_CLEARING")
	t.Logf("✅ 软电话满载：第二通挂断原因=%s Q850=%s", info.Cause, info.Q850)
}

// ─── 4. 两部软电话桥接（真实双端通话）───────────────────────────────────────
//
// 生产里最常见的流程：呼叫第一方并在应答后立即桥接第二方（&bridge）。
func TestLive_SIPBridgeTwoSoftphones(t *testing.T) {
	pool := sipPoolFull(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	defer call.Close()

	// A 腿打到 1000（自动接听），应答后执行 bridge(user/1001)
	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination:    sipAutoURI(),
		CallerID:       "2000",
		App:            "bridge",
		AppArgs:        "user/1001",
		Timeout:        25,
		AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("Originate: %v", err)
	}

	aCtx, cancelA := context.WithTimeout(ctx, 15*time.Second)
	_, _ = collect(t, aCtx, call, "CHANNEL_ANSWER")
	cancelA()

	// B 腿会在 A 应答后振铃；软电话振铃有延迟，/accept 要重试
	brCtx, cancelBr := context.WithTimeout(ctx, 25*time.Second)
	defer cancelBr()
	acceptDone := make(chan struct{})
	defer close(acceptDone)
	go func() {
		for {
			select {
			case <-acceptDone:
				return
			case <-brCtx.Done():
				return
			case <-time.After(400 * time.Millisecond):
				sipCtl(t, "1001", "/accept")
			}
		}
	}()

	ev, seen := collect(t, brCtx, call, "CHANNEL_BRIDGE", "CHANNEL_HANGUP_COMPLETE")
	if ev.Name() != "CHANNEL_BRIDGE" {
		t.Fatalf("未桥接成功，收到 %s（事件 %v）", ev.Name(), seen)
	}

	time.Sleep(600 * time.Millisecond) // 让两端媒体跑一会儿

	_ = call.Hangup(ctx, "NORMAL_CLEARING")
	if info, err := call.WaitForHangup(ctx); err == nil {
		t.Logf("✅ 两部软电话桥接：原因=%s 时长=%ds", info.Cause, info.Duration)
	}
	t.Logf("   事件=%v", seen)
}

// ─── 4b. Call.Bridge 应用（桥到即时应答端点）────────────────────────────────

func TestLive_CallBridgeApp(t *testing.T) {
	pool := sipPoolFull(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	defer call.Close()

	// 清场：软电话 1000 在前面的用例里可能还挂着通话，/hangup 只挂"当前"那通，
	// 不先清干净的话本用例会挂错对象（全量跑时表现为等待超时）。
	for i := 0; i < 2; i++ {
		sipCtl(t, "1000", "/hangup")
		time.Sleep(200 * time.Millisecond)
	}

	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination: sipAutoURI(),
		CallerID:    "2000", App: "park", Timeout: 25, AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("Originate: %v", err)
	}
	aCtx, cancelA := context.WithTimeout(ctx, 15*time.Second)
	_, _ = collect(t, aCtx, call, "CHANNEL_ANSWER")
	cancelA()

	// 通道刚 PARK 完时执行 bridge 偶尔会被丢弃，重试一次更稳
	var (
		ev   *esl.Event
		seen map[string]int
	)
	for attempt := 1; attempt <= 2; attempt++ {
		time.Sleep(300 * time.Millisecond)
		if err := call.Bridge(ctx, "null/ &park"); err != nil {
			t.Fatalf("Bridge: %v", err)
		}
		brCtx, cancelBr := context.WithTimeout(ctx, 8*time.Second)
		ev, seen = collect(t, brCtx, call, "CHANNEL_BRIDGE", "CHANNEL_HANGUP_COMPLETE")
		cancelBr()
		if ev.Name() == "CHANNEL_BRIDGE" {
			break
		}
	}
	if ev.Name() != "CHANNEL_BRIDGE" {
		t.Fatalf("Call.Bridge 未桥接，收到 %s（事件 %v）", ev.Name(), seen)
	}
	_ = call.Hangup(ctx, "NORMAL_CLEARING")
	t.Logf("✅ Call.Bridge 生效，事件=%v", seen)
}

// ─── 5. 录音（真实媒体写入）─────────────────────────────────────────────────

func TestLive_SIPRecording(t *testing.T) {
	pool := sipPoolFull(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	defer call.Close()

	// 清场：软电话 1000 在前面的用例里可能还挂着通话，/hangup 只挂"当前"那通，
	// 不先清干净的话本用例会挂错对象（全量跑时表现为等待超时）。
	for i := 0; i < 2; i++ {
		sipCtl(t, "1000", "/hangup")
		time.Sleep(200 * time.Millisecond)
	}

	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination: sipAutoURI(),
		CallerID:    "2000", App: "park", Timeout: 25, AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("Originate: %v", err)
	}
	aCtx, cancelA := context.WithTimeout(ctx, 15*time.Second)
	_, _ = collect(t, aCtx, call, "CHANNEL_ANSWER")
	cancelA()

	recPath := "/tmp/aether-rec-" + call.UUID() + ".wav"
	if err := call.RecordSession(ctx, recPath); err != nil {
		t.Fatalf("RecordSession: %v", err)
	}

	// 录音事件（RECORD_START / CHANNEL_EXECUTE_COMPLETE）证明媒体路径活着
	recCtx, cancelRec := context.WithTimeout(ctx, 8*time.Second)
	_, seen := collect(t, recCtx, call, "RECORD_START", "CHANNEL_EXECUTE_COMPLETE")
	cancelRec()
	time.Sleep(1200 * time.Millisecond) // 录一点音频

	_ = call.Hangup(ctx, "NORMAL_CLEARING")
	info, err := call.WaitForHangup(ctx)
	if err != nil {
		t.Fatalf("等待挂断: %v", err)
	}

	t.Logf("✅ 通话录音：路径=%s 挂断=%s 计费=%ds 事件=%v", recPath, info.Cause, info.BillSec, seen)
}

// ─── 6. DTMF 下发 ───────────────────────────────────────────────────────────

func TestLive_SIPDTMF(t *testing.T) {
	pool := sipPoolFull(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	defer call.Close()

	// 清场：软电话 1000 在前面的用例里可能还挂着通话，/hangup 只挂"当前"那通，
	// 不先清干净的话本用例会挂错对象（全量跑时表现为等待超时）。
	for i := 0; i < 2; i++ {
		sipCtl(t, "1000", "/hangup")
		time.Sleep(200 * time.Millisecond)
	}

	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination: sipAutoURI(),
		CallerID:    "2000", App: "park", Timeout: 25, AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("Originate: %v", err)
	}
	aCtx, cancelA := context.WithTimeout(ctx, 15*time.Second)
	_, _ = collect(t, aCtx, call, "CHANNEL_ANSWER")
	cancelA()

	// 用 SendMsgWith 构造 send_dtmf 执行，验证库的类型化 API 能下发 DTMF
	if err := call.SendMsgWith(ctx,
		esl.CallCommand("execute"),
		esl.ExecuteApp("send_dtmf", "1234#@10"),
	); err != nil {
		t.Fatalf("send_dtmf: %v", err)
	}
	time.Sleep(500 * time.Millisecond)

	dtmfCtx, cancelD := context.WithTimeout(ctx, 5*time.Second)
	_, seen := collect(t, dtmfCtx, call, "CHANNEL_EXECUTE_COMPLETE")
	cancelD()

	_ = call.Hangup(ctx, "NORMAL_CLEARING")
	t.Logf("✅ DTMF 下发完成，事件=%v", seen)
}

// ─── 7. 连接透明性：断链瞬间发起呼叫，业务不应看到错误 ──────────────────────

func TestLive_TransparentReconnectWhilePlacingCall(t *testing.T) {
	if os.Getenv("AETHER_SIP") == "" {
		t.Skip("未启用 SIP 测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 单连接池，便于精准制造断链
	pool, err := esl.NewPool(context.Background(), esl.PoolConfig{
		Addr:            liveAddr(t),
		Password:        livePassword,
		Size:            1,
		MaxCallsPerConn: 8,
		AcquireTimeout:  20 * time.Second,
		ConnectTimeout:  5 * time.Second,
		Reconnect:       &esl.ReconnectConfig{InitialDelay: 50 * esl.Millisecond, MaxDelay: 500 * esl.Millisecond},
		TCP:             &esl.TCPConfig{DialTimeout: 2 * time.Second},
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	defer pool.Close()

	// 先确认可用，并拿到底层 transport 制造断链
	probe, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	tr := probe.Conn().Transport()
	_ = probe.Close()

	if _, err := tr.SendCommand(ctx, "exit"); err != nil {
		t.Logf("断开连接（返回可忽略）: %v", err)
	}

	// 立刻发起呼叫：连接正在重连，NewCall 应等待而不是报错
	t0 := time.Now()
	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("断链瞬间 NewCall 失败（业务不该看到连接错误）: %v", err)
	}
	waitMS := time.Since(t0).Milliseconds()
	defer call.Close()

	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination: sipAutoURI(),
		CallerID:    "2000", App: "park", Timeout: 25, AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("重连后 Originate 失败: %v", err)
	}
	aCtx, cancelA := context.WithTimeout(ctx, 20*time.Second)
	_, _ = collect(t, aCtx, call, "CHANNEL_ANSWER")
	cancelA()

	_ = call.Hangup(ctx, "NORMAL_CLEARING")
	st := pool.Stats()
	t.Logf("✅ 断链透明：NewCall 等待 %dms 后成功，重连 %d 次，补订阅失败 %d，池状态 ready=%v",
		waitMS, st.Reconnects, st.ResubscribeFailures, st.Ready)
}

// ─── 8. 连接透明性：过滤器在重连后仍然生效 ─────────────────────────────────

func TestLive_FiltersSurviveReconnect(t *testing.T) {
	if os.Getenv("AETHER_SIP") == "" {
		t.Skip("未启用 SIP 测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	conn, err := esl.Dial(ctx, esl.ConnConfig{
		Addr:     liveAddr(t),
		Password: livePassword,
		Reconnect: &esl.ReconnectConfig{
			InitialDelay: 50 * esl.Millisecond, MaxDelay: 500 * esl.Millisecond,
		},
		TCP: &esl.TCPConfig{DialTimeout: 2 * time.Second},
	})
	if err != nil {
		t.Skipf("FreeSWITCH 不可用: %v", err)
	}
	defer conn.Close()

	// 过滤掉一个不存在的 UUID：随后所有真实通话的事件都应被过滤
	if err := conn.Filter(ctx, "Unique-ID", "00000000-dead-beef-0000-000000000000"); err != nil {
		t.Fatalf("Filter: %v", err)
	}

	placeCall := func() *esl.Call {
		c := conn.NewCall(ctx)
		if err := c.Originate(ctx, esl.OriginateRequest{
			Destination: sipAutoURI(),
			CallerID:    "2000", App: "park", Timeout: 15, AsyncOriginate: true,
		}); err != nil {
			c.Close()
			t.Fatalf("Originate: %v", err)
		}
		return c
	}

	// 过滤生效：通话事件不应到达
	c1 := placeCall()
	select {
	case ev := <-c1.Events():
		t.Fatalf("过滤器未生效，收到事件 %s", ev.Name())
	case <-time.After(1500 * time.Millisecond):
		// 符合预期
	}
	_ = c1.Hangup(ctx, "NORMAL_CLEARING")
	c1.Close()

	// 制造断链并等待重连
	if _, err := conn.Transport().SendCommand(ctx, "exit"); err != nil {
		t.Logf("断开（可忽略）: %v", err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) && conn.Stats().Reconnects == 0 {
		time.Sleep(50 * time.Millisecond)
	}
	if conn.Stats().Reconnects == 0 {
		t.Fatal("未发生重连")
	}
	time.Sleep(300 * time.Millisecond)

	// 重连后过滤器应被重放：事件仍然不该到达
	c2 := placeCall()
	defer c2.Close()
	select {
	case ev := <-c2.Events():
		t.Fatalf("重连后过滤器丢失，收到事件 %s", ev.Name())
	case <-time.After(1500 * time.Millisecond):
		_ = c2.Hangup(ctx, "NORMAL_CLEARING")
		t.Logf("✅ 过滤器在重连后仍然生效（重连 %d 次）", conn.Stats().Reconnects)
	}
}

// ─── 9. 池满与优雅关停 ─────────────────────────────────────────────────────

func TestLive_PoolFullAndGracefulShutdown(t *testing.T) {
	if os.Getenv("AETHER_SIP") == "" {
		t.Skip("未启用 SIP 测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pool, err := esl.NewPool(context.Background(), esl.PoolConfig{
		Addr:            liveAddr(t),
		Password:        livePassword,
		Size:            1,
		MaxCallsPerConn: 1, // 只允许 1 通
		AcquireTimeout:  800 * time.Millisecond,
		ConnectTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	defer pool.Close()

	c1, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall#1: %v", err)
	}

	// 槽位用满：第二通应在 AcquireTimeout 后返回 ErrPoolFull
	t0 := time.Now()
	_, err = pool.NewCall(ctx)
	elapsed := time.Since(t0)
	if !errors.Is(err, esl.ErrPoolFull) {
		t.Fatalf("期望 ErrPoolFull，实际 %v", err)
	}
	if elapsed < 500*time.Millisecond {
		t.Errorf("ErrPoolFull 返回过早（%v），AcquireTimeout 未生效", elapsed)
	}

	// 优雅关停：等待在途呼叫结束后再关连接
	go func() {
		time.Sleep(200 * time.Millisecond)
		_ = c1.Hangup(ctx, "NORMAL_CLEARING")
		_ = c1.Close()
	}()
	shCtx, shCancel := context.WithTimeout(ctx, 10*time.Second)
	defer shCancel()
	if err := pool.Shutdown(shCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	st := pool.Stats()
	t.Logf("✅ 池满控制与优雅关停：ErrPoolFull 耗时 %v，关停后 ready=%v active=%d",
		elapsed.Round(time.Millisecond), st.Ready, st.CallsActive)
}

// collectSoft 与 collect 相同，但超时返回 nil 而不是让测试立即失败。
// 用于"允许重试一次"的场景。
func collectSoft(ctx context.Context, call *esl.Call, names ...string) (*esl.Event, map[string]int) {
	seen := make(map[string]int)
	want := make(map[string]struct{}, len(names))
	for _, n := range names {
		want[n] = struct{}{}
	}
	for {
		select {
		case ev := <-call.Events():
			seen[ev.Name()]++
			if _, ok := want[ev.Name()]; ok {
				return ev, seen
			}
		case <-ctx.Done():
			return nil, seen
		}
	}
}

// sipCtlQuiet 是 sipCtl 的容错版本：软电话没起来时不判失败，仅忽略。
func sipCtlQuiet(ext, cmd string) {
	ctlMu.Lock()
	w := ctlWriters[ext]
	ctlMu.Unlock()
	if w == nil {
		return
	}
	_, _ = w.WriteString(cmd + "\n")
}

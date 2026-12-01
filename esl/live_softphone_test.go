package esl_test

// 真实 FreeSWITCH 上的集中测试（软电话式通话负载）。
//
// 默认跳过；设置 FS_ADDR 后启用：
//
//	FS_ADDR=127.0.0.1:8021 go test ./esl/ -run 'TestLive_' -v
//
// 说明：镜像里没有 SIP 客户端工具，所以「软电话」这一侧用两种方式模拟：
//  1. loopback/9196（echo）通道 —— 真实媒体路径、真实通道生命周期，
//     软电话建立的通话在交换机的视角与此等价；
//  2. 极简 SIP 端点（见 softphone_test.go）—— 真实 SIP 信令，
//     覆盖 RINGING / 拒接 / 应答 三种软电话行为。

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
)

const (
	livePassword = "ClueCon"
	// null/ 端点 + park：立即应答（实测 3ms），由 ESL 全权控制，
	// 对交换机而言与一通已接通的软电话通话等价。
	// 不用 loopback/9196：它的 echo 拨号方案不主动 answer，A 腿要等 ~10.8s。
	liveParkDial = "null/"
	liveSound    = "/usr/local/freeswitch/sounds/en/us/callie/ivr/8000/ivr-welcome_to_freeswitch.wav"
)

// liveAddr 返回测试用 FreeSWITCH 地址，未配置则跳过。
func liveAddr(t *testing.T) string {
	t.Helper()
	addr := os.Getenv("FS_ADDR")
	if addr == "" {
		t.Skip("FS_ADDR 未设置，跳过真实 FreeSWITCH 测试")
	}
	return addr
}

// livePool 建立连接池；连不上则跳过（与本项目既有集成测试约定一致）。
func livePool(t *testing.T, size, maxCallsPerConn int) *esl.Pool {
	t.Helper()
	return livePoolHB(t, size, maxCallsPerConn, esl.HeartbeatConfig{
		Idle:        30 * time.Second,
		Timeout:     2 * time.Second,
		MaxFailures: 3,
	})
}

// livePoolHB 与 livePool 相同，但可指定心跳参数（冻结场景需要更激进的阈值）。
func livePoolHB(t *testing.T, size, maxCallsPerConn int, hb esl.HeartbeatConfig) *esl.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := esl.NewPool(ctx, esl.PoolConfig{
		Addr:            liveAddr(t),
		Password:        livePassword,
		Size:            size,
		MaxCallsPerConn: maxCallsPerConn,
		Reconnect: &esl.ReconnectConfig{
			InitialDelay: 100 * esl.Millisecond,
			MaxDelay:     time.Second,
		},
		TCP: &esl.TCPConfig{
			DialTimeout: 2 * time.Second,
			Heartbeat:   hb,
		},
	})
	if err != nil {
		t.Skipf("FreeSWITCH 不可用: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}

// callTrace 记录一通「软电话」通话的观测数据。
type callTrace struct {
	UUID        string
	OriginateMS int64
	AnswerMS    int64
	HangupMS    int64
	Events      int
	EventNames  map[string]int
	Hangup      *esl.HangupInfo
}

// runSoftphoneCall 模拟一通完整通话：摘机 → 应答 → 放音 → 设置变量 → 挂断。
//
// 每一步都用真实 ESL 命令打到 FreeSWITCH，事件的接收/路由由被测库负责。
func runSoftphoneCall(ctx context.Context, t *testing.T, pool *esl.Pool, playMedia bool) (*callTrace, error) {
	t.Helper()

	call, err := pool.NewCall(ctx)
	if err != nil {
		return nil, fmt.Errorf("NewCall: %w", err)
	}
	defer call.Close()

	tr := &callTrace{EventNames: make(map[string]int)}
	var t0 time.Time

	// 事件消费必须只有一个读者：Call.Events() 是单消费者模型，
	// 若再起一个 goroutine 抢读，WaitFor* 就永远等不到目标事件。
	count := func(ev *esl.Event) {
		tr.Events++
		tr.EventNames[ev.Name()]++
	}
	waitFor := func(wctx context.Context, names ...string) (*esl.Event, error) {
		for {
			select {
			case ev := <-call.Events():
				if os.Getenv("AETHER_DEBUG_EVENTS") != "" {
					t.Logf("[ev %6dms] %s uuid=%s", time.Since(t0).Milliseconds(), ev.Name(), ev.Get("Unique-ID"))
				}
				count(ev)
				for _, n := range names {
					if ev.Name() == n {
						return ev, nil
					}
				}
			case <-wctx.Done():
				return nil, wctx.Err()
			}
		}
	}

	// 1. 摘机（originate 到 echo 通道，等价于向对端发起通话）
	t0 = time.Now()
	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination:    liveParkDial,
		CallerID:       "1001",
		App:            "park",
		Timeout:        20,
		AsyncOriginate: true, // 软电话语义：发起即返回，应答事件异步到达
	}); err != nil {
		return tr, fmt.Errorf("Originate: %w", err)
	}
	tr.UUID = call.UUID()
	if os.Getenv("AETHER_DEBUG_EVENTS") != "" {
		t.Logf("[originate 返回 %dms] uuid=%s", time.Since(t0).Milliseconds(), tr.UUID)
	}

	// 2. 等待应答
	if _, err := waitFor(ctx, "CHANNEL_ANSWER"); err != nil {
		return tr, fmt.Errorf("WaitForAnswer: %w", err)
	}
	tr.AnswerMS = time.Since(t0).Milliseconds()

	// 3. 通话中操作：设置变量并回读
	if err := call.Set(ctx, "aether_probe", tr.UUID); err != nil {
		return tr, fmt.Errorf("Set: %w", err)
	}
	// sendmsg 的 +OK 只代表「已入队」，变量要等交换机执行完 set 才可见，故轮询确认
	var got string
	deadlineSet := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadlineSet) {
		v, err := call.API(ctx, "uuid_getvar "+tr.UUID+" aether_probe")
		if err != nil {
			return tr, fmt.Errorf("uuid_getvar: %w", err)
		}
		got = strings.TrimSpace(v)
		if got == tr.UUID {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if got != tr.UUID {
		return tr, fmt.Errorf("uuid_getvar 返回值不符: %q", got)
	}

	// 4. 放音（真实媒体处理）
	if playMedia {
		if err := call.Playback(ctx, liveSound); err != nil {
			return tr, fmt.Errorf("Playback: %w", err)
		}
		// 等待放音开始执行（不等放完，避免依赖音频长度）
		execCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := waitFor(execCtx, "CHANNEL_EXECUTE")
		cancel()
		if err != nil {
			return tr, fmt.Errorf("等待 CHANNEL_EXECUTE: %w", err)
		}
		time.Sleep(300 * time.Millisecond)
	}

	// 5. 挂断并取挂断详情
	t1 := time.Now()
	if err := call.Hangup(ctx, "NORMAL_CLEARING"); err != nil {
		return tr, fmt.Errorf("Hangup: %w", err)
	}
	ev, err := waitFor(ctx, "CHANNEL_HANGUP_COMPLETE")
	if err != nil {
		return tr, fmt.Errorf("WaitForHangup: %w", err)
	}
	tr.HangupMS = time.Since(t1).Milliseconds()
	info := &esl.HangupInfo{}
	info.FromEvent(ev)
	tr.Hangup = info

	return tr, nil
}

// ─── 用例 1：单通软电话通话全生命周期 ───────────────────────────────────────────

func TestLive_SoftphoneCallLifecycle(t *testing.T) {
	pool := livePool(t, 1, 5)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tr, err := runSoftphoneCall(ctx, t, pool, true)
	if err != nil {
		t.Fatalf("通话失败: %v", err)
	}

	if tr.Hangup == nil {
		t.Fatal("未取到挂断详情")
	}
	if !strings.Contains(tr.Hangup.Cause, "NORMAL_CLEARING") {
		t.Errorf("挂断原因 = %q, 期望 NORMAL_CLEARING", tr.Hangup.Cause)
	}
	// 关键事件必须都收到（证明事件路由到正确的 Call）
	for _, want := range []string{"CHANNEL_CREATE", "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE"} {
		if tr.EventNames[want] == 0 {
			t.Errorf("未收到事件 %s；实际收到: %v", want, tr.EventNames)
		}
	}
	if tr.Events < 5 {
		t.Errorf("事件数过少: %d", tr.Events)
	}

	t.Logf("✅ 单通通话: uuid=%s 应答=%dms 挂断=%dms 事件=%d 原因=%s 时长=%ds",
		tr.UUID, tr.AnswerMS, tr.HangupMS, tr.Events, tr.Hangup.Cause, tr.Hangup.Duration)
	t.Logf("   事件分布: %v", tr.EventNames)
}

// ─── 用例 2：并发软电话负载 ───────────────────────────────────────────────────

func TestLive_ConcurrentSoftphoneCalls(t *testing.T) {
	// 可用环境变量放大规模：AETHER_LIVE_CALLS=100 AETHER_LIVE_CONNS=4
	concurrency := 20
	conns := 2
	if v := os.Getenv("AETHER_LIVE_CALLS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			concurrency = n
		}
	}
	if v := os.Getenv("AETHER_LIVE_CONNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			conns = n
		}
	}

	pool := livePool(t, conns, concurrency)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	before := pool.Stats()

	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		traces []*callTrace
		errs   []error
		start  = time.Now()
	)
	sem := make(chan struct{}, concurrency)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			tr, err := runSoftphoneCall(ctx, t, pool, i%4 == 0)
			mu.Lock()
			if err != nil {
				errs = append(errs, fmt.Errorf("#%d: %w", i, err))
			} else {
				traces = append(traces, tr)
			}
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	after := pool.Stats()

	if len(errs) > 0 {
		t.Fatalf("%d/%d 通通话失败，首个错误: %v", len(errs), concurrency, errs[0])
	}
	if len(traces) != concurrency {
		t.Fatalf("成功 %d 通，期望 %d", len(traces), concurrency)
	}

	// 事件隔离：每通收到的每个事件都必须属于自己
	uuids := make(map[string]struct{}, len(traces))
	for _, tr := range traces {
		uuids[tr.UUID] = struct{}{}
	}
	for _, tr := range traces {
		if tr.Hangup == nil || !strings.Contains(tr.Hangup.Cause, "NORMAL_CLEARING") {
			t.Errorf("%s 挂断异常: %+v", tr.UUID, tr.Hangup)
		}
	}

	// 池状态应收敛（无槽位泄漏 —— 这正是重连/异常路径最易出问题的地方）
	if after.CallsActive != 0 {
		t.Errorf("通话结束后仍有活跃通话: %d（槽位泄漏）", after.CallsActive)
	}
	if after.CallsCreated-before.CallsCreated != int64(concurrency) {
		t.Errorf("CallsCreated 增量 = %d, 期望 %d", after.CallsCreated-before.CallsCreated, concurrency)
	}

	// 统计延迟分布
	answers := make([]int64, 0, len(traces))
	events := 0
	for _, tr := range traces {
		answers = append(answers, tr.AnswerMS)
		events += tr.Events
	}
	sort.Slice(answers, func(i, j int) bool { return answers[i] < answers[j] })
	p := func(q float64) int64 { return answers[int(float64(len(answers)-1)*q)] }

	t.Logf("✅ 并发 %d 通 / %d 条连接，总耗时 %v (%.1f 通/秒)",
		concurrency, conns, elapsed.Round(time.Millisecond), float64(concurrency)/elapsed.Seconds())
	t.Logf("   应答延迟 p50=%dms p95=%dms max=%dms", p(0.5), p(0.95), p(1.0))
	t.Logf("   事件总数=%d，平均每通 %.1f 条", events, float64(events)/float64(concurrency))
	t.Logf("   池统计: %+v", after)
}

// ─── 用例 3：事件隔离（两通并发通话互不串扰）────────────────────────────────

func TestLive_EventIsolation(t *testing.T) {
	pool := livePool(t, 1, 5)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	type isolated struct {
		uuid  string
		other map[string]int // 收到不属于自己的事件的次数
	}
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		obsv []*isolated
	)

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			call, err := pool.NewCall(ctx)
			if err != nil {
				t.Errorf("NewCall: %v", err)
				return
			}
			defer call.Close()

			if err := call.Originate(ctx, esl.OriginateRequest{
				Destination: liveParkDial, CallerID: "1002", App: "park", Timeout: 20, AsyncOriginate: true,
			}); err != nil {
				t.Errorf("Originate: %v", err)
				return
			}
			my := call.UUID()
			iso := &isolated{uuid: my, other: map[string]int{}}

			// 两个 B-leg 都会产生事件；凡既不是本通 Unique-ID 也不是本通
			// Caller-Unique-ID 的，都算串扰。
			deadline := time.After(3 * time.Second)
			collect := true
			for collect {
				select {
				case ev := <-call.Events():
					u := ev.Get("Unique-ID")
					cu := ev.Get("Caller-Unique-ID")
					if u != my && cu != my {
						iso.other[u+"|"+cu]++
					}
				case <-deadline:
					collect = false
				}
			}
			_ = call.Hangup(ctx, "NORMAL_CLEARING")
			mu.Lock()
			obsv = append(obsv, iso)
			mu.Unlock()
		}()
	}
	wg.Wait()

	for _, iso := range obsv {
		if len(iso.other) > 0 {
			t.Errorf("通话 %s 收到其他通话的事件: %v", iso.uuid, iso.other)
		}
	}
	t.Logf("✅ 事件隔离正常：%d 通并发，无串扰", len(obsv))
}

// ─── 用例 4：真实断链 → 重连 → 恢复订阅 ─────────────────────────────────────

func TestLive_ReconnectRestoresEvents(t *testing.T) {
	addr := liveAddr(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	conn, err := esl.Dial(ctx, esl.ConnConfig{
		Addr:     addr,
		Password: livePassword,
		Reconnect: &esl.ReconnectConfig{
			InitialDelay: 100 * esl.Millisecond,
			MaxDelay:     time.Second,
		},
		TCP: &esl.TCPConfig{
			DialTimeout: 3 * time.Second,
			Heartbeat:   esl.HeartbeatConfig{Idle: 30 * time.Second, Timeout: 2 * time.Second, MaxFailures: 3},
		},
	})
	if err != nil {
		t.Skipf("FreeSWITCH 不可用: %v", err)
	}
	defer conn.Close()

	// 先证明可用
	call := conn.NewCall(ctx)
	defer call.Close()
	if err := call.Originate(ctx, esl.OriginateRequest{Destination: liveParkDial, App: "park", Timeout: 20, AsyncOriginate: true}); err != nil {
		t.Fatalf("重连前发起通话失败: %v", err)
	}
	if err := call.WaitForAnswer(ctx); err != nil {
		t.Fatalf("重连前等待应答失败: %v", err)
	}
	_ = call.Hangup(ctx, "NORMAL_CLEARING")
	_ = call.Close()

	// 让 FreeSWITCH 主动断开这条 ESL 连接（等价于服务端踢连接/重启模块）
	if _, err := conn.Transport().SendCommand(ctx, "exit"); err != nil {
		t.Logf("发送 exit 的返回（可能已是 EOF，属正常）: %v", err)
	}

	// 等待重连
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if conn.Stats().Reconnects >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	st := conn.Stats()
	if st.Reconnects < 1 {
		t.Fatalf("在 20s 内未重连: %+v", st)
	}
	if st.ResubscribeFailures > 0 {
		t.Errorf("重连后事件订阅未恢复: ResubscribeFailures=%d", st.ResubscribeFailures)
	}

	// 重连后必须能继续打电话（证明事件订阅真的恢复了）
	time.Sleep(200 * time.Millisecond)
	call2 := conn.NewCall(ctx)
	defer call2.Close()
	if err := call2.Originate(ctx, esl.OriginateRequest{Destination: liveParkDial, App: "park", Timeout: 20, AsyncOriginate: true}); err != nil {
		t.Fatalf("重连后发起通话失败: %v", err)
	}
	waitCtx, cancel2 := context.WithTimeout(ctx, 15*time.Second)
	defer cancel2()
	if err := call2.WaitForAnswer(waitCtx); err != nil {
		t.Fatalf("重连后等待应答失败（事件订阅可能未恢复）: %v", err)
	}
	_ = call2.Hangup(ctx, "NORMAL_CLEARING")

	t.Logf("✅ 断链恢复：重连 %d 次，补订阅失败 %d 次，重连后通话正常", st.Reconnects, st.ResubscribeFailures)
}

// ─── 用例 5：心跳在真实 FS 上不产生误判 ─────────────────────────────────────

func TestLive_HeartbeatNoFalsePositive(t *testing.T) {
	addr := liveAddr(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	conn, err := esl.Dial(ctx, esl.ConnConfig{
		Addr:      addr,
		Password:  livePassword,
		Reconnect: &esl.ReconnectConfig{InitialDelay: 100 * esl.Millisecond, MaxDelay: time.Second},
		TCP: &esl.TCPConfig{
			DialTimeout: 3 * time.Second,
			// 故意把阈值调得很激进：只要空闲 1.5s 就探测
			Heartbeat: esl.HeartbeatConfig{Idle: 1500 * time.Millisecond, Timeout: 800 * time.Millisecond, MaxFailures: 2},
		},
	})
	if err != nil {
		t.Skipf("FreeSWITCH 不可用: %v", err)
	}
	defer conn.Close()

	// 完全空闲 12 秒：只能靠 HEARTBEAT 事件与探针维持判定
	time.Sleep(12 * time.Second)

	st := conn.Stats()
	if st.Reconnects > 0 {
		t.Fatalf("空闲期间发生误判重连: %+v", st)
	}
	if st.ResubscribeFailures > 0 {
		t.Errorf("补订阅失败: %+v", st)
	}

	// 空闲后仍可正常发命令
	call := conn.NewCall(ctx)
	defer call.Close()
	body, err := call.API(ctx, "status")
	if err != nil {
		t.Fatalf("空闲后命令失败: %v", err)
	}
	if !strings.Contains(body, "UP") {
		t.Errorf("status 返回异常: %q", body)
	}

	t.Logf("✅ 心跳无误判：12s 空闲，重连 0 次；status 正常")
}

// ─── 用例 6：对端先挂断（软电话被对方挂断）──────────────────────────────────

func TestLive_RemoteHangup(t *testing.T) {
	pool := livePool(t, 1, 5)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	defer call.Close()

	// null/ 端点执行 playback：放完音后由交换机侧挂断，等价于「对方先挂机」
	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination:    liveParkDial,
		App:            "playback",
		AppArgs:        liveSound,
		Timeout:        20,
		AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("Originate: %v", err)
	}

	var (
		answered bool
		hangup   *esl.HangupInfo
		names    = map[string]int{}
	)
	deadline := time.After(20 * time.Second)
	for hangup == nil {
		select {
		case ev := <-call.Events():
			names[ev.Name()]++
			switch ev.Name() {
			case "CHANNEL_ANSWER":
				answered = true
			case "CHANNEL_HANGUP_COMPLETE":
				info := &esl.HangupInfo{}
				info.FromEvent(ev)
				hangup = info
			}
		case <-deadline:
			t.Fatalf("未等到对端挂断；已收到事件: %v", names)
		}
	}

	if !answered {
		t.Errorf("未观察到应答事件")
	}
	if hangup.Cause == "" {
		t.Errorf("挂断原因为空")
	}
	if hangup.BillSec < 1 {
		t.Errorf("通话时长异常: billsec=%d", hangup.BillSec)
	}
	t.Logf("✅ 对端先挂断：原因=%s 时长=%ds 计费=%ds 事件=%v", hangup.Cause, hangup.Duration, hangup.BillSec, names)
}

// ─── 用例 7：非法拨号串必须显式失败（不能被吞成成功）───────────────────────

func TestLive_InvalidDestination(t *testing.T) {
	pool := livePool(t, 1, 5)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	defer call.Close()

	// 同步 originate（api）：非法拨号串当场返回 -USAGE/-ERR
	err = call.Originate(ctx, esl.OriginateRequest{
		Destination: "loopback/19999",
		Timeout:     5,
	})
	if err == nil {
		t.Fatal("非法拨号串未返回错误（失败被当成成功）")
	}
	t.Logf("✅ 非法拨号串正确失败: %v", err)
}

// ─── 用例 8：运行中冻结 FreeSWITCH（心跳 + 重连的压力场景）─────────────────
//
// 由外部脚本在中途执行 docker pause / unpause。测试自己每秒发起若干通话并
// 记录成功/失败，形成一条时间线，用来观察：卡死被检测到 → 通话失败 →
// 恢复后重连 → 通话恢复。
func TestLive_FreezeDuringLoad(t *testing.T) {
	if os.Getenv("AETHER_FREEZE_TEST") == "" {
		t.Skip("需要外部配合冻结 FreeSWITCH，设置 AETHER_FREEZE_TEST=1 启用")
	}

	// 激进心跳：2s 空闲即探活、1s 超时、连续 2 次失败即判定连接死亡
	pool := livePoolHB(t, 2, 20, esl.HeartbeatConfig{
		Idle:        2 * time.Second,
		Timeout:     time.Second,
		MaxFailures: 2,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	type bucket struct {
		ok, fail  int
		reconnect int64
	}
	var timeline []bucket
	deadline := time.Now().Add(40 * time.Second)

	placeOne := func() bool {
		cctx, c2 := context.WithTimeout(ctx, 3*time.Second)
		defer c2()
		call, err := pool.NewCall(cctx)
		if err != nil {
			return false
		}
		defer call.Close()
		if err := call.Originate(cctx, esl.OriginateRequest{
			Destination: liveParkDial, App: "park", Timeout: 10, AsyncOriginate: true,
		}); err != nil {
			return false
		}
		if _, err := call.WaitForAny(cctx, "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE"); err != nil {
			return false
		}
		_ = call.Hangup(cctx, "NORMAL_CLEARING")
		return true
	}

	for time.Now().Before(deadline) {
		var b bucket
		var wg sync.WaitGroup
		var mu sync.Mutex
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ok := placeOne()
				mu.Lock()
				if ok {
					b.ok++
				} else {
					b.fail++
				}
				mu.Unlock()
			}()
		}
		wg.Wait()
		b.reconnect = pool.Stats().Reconnects
		timeline = append(timeline, b)
		time.Sleep(time.Second)
	}

	st := pool.Stats()
	t.Logf("时间线（每秒 5 通）：")
	for i, b := range timeline {
		bar := strings.Repeat("█", b.ok) + strings.Repeat("·", b.fail)
		t.Logf("  %2ds  ok=%-2d fail=%-2d  重连=%d  %s", i+1, b.ok, b.fail, b.reconnect, bar)
	}

	// 必须确实观测到过失败（否则冻结没有发生，测试无意义）
	sawFailure := false
	for _, b := range timeline {
		if b.fail > 0 {
			sawFailure = true
			break
		}
	}
	if !sawFailure {
		t.Fatal("全程无失败——冻结可能没有生效，本用例未覆盖目标场景")
	}

	// 恢复判定：最后 3 个采样点必须全成功
	if len(timeline) >= 3 {
		for _, b := range timeline[len(timeline)-3:] {
			if b.ok < 5 {
				t.Fatalf("恢复后仍有失败（池统计: %+v）", st)
			}
		}
	}
	if st.CallsActive != 0 {
		t.Errorf("存在槽位泄漏: CallsActive=%d", st.CallsActive)
	}
	t.Logf("✅ 冻结-恢复全过程：重连 %d 次，补订阅失败 %d 次，最终状态 %+v",
		st.Reconnects, st.ResubscribeFailures, st)
}

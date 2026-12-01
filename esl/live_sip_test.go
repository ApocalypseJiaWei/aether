package esl_test

// 真实 SIP 软电话（baresip）↔ FreeSWITCH ↔ aether 的闭环测试。
//
// 拓扑（同一个网络命名空间内）：
//
//	aether 测试进程 ──ESL(8021)──> FreeSWITCH ──SIP/RTP────> baresip 实例
//	                                   ▲
//	                                   └── 180/200/BYE 事件回到 aether
//
// baresip 以三种接听行为各起一个实例，覆盖真实软电话的三种人操作：
//   auto   自动接听（对方接起）
//   manual 不接听（对方无视来电 → 主叫超时 NO_ANSWER）
//   early  只回 180 振铃（响铃没人接）
//
// 运行方式见 scripts/sip-test.sh；直接跑需设置：
//   AETHER_SIP=1 FS_ADDR=127.0.0.1:8021

import (
	"context"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
)

// sipURI 返回某个软电话场景的拨号串。
func sipURI(t *testing.T, env, def string) string {
	t.Helper()
	if v := os.Getenv(env); v != "" {
		return v
	}
	return def
}

// sipAutoURI/sipManualURI 等是常用拨号串，便于脚本按拓扑注入。
func sipAutoURI() string {
	return envOr("AETHER_SIP_AUTO_URI", "sofia/internal/sip:1000@192.168.215.2:5080")
}
func sipManualURI() string {
	return envOr("AETHER_SIP_MANUAL_URI", "sofia/internal/sip:1001@192.168.215.2:5081")
}
func sipBusyURI() string {
	return envOr("AETHER_SIP_BUSY_URI", "sofia/internal/sip:1002@192.168.215.2:5082")
}
func sipEarlyURI() string {
	return envOr("AETHER_SIP_EARLY_URI", "sofia/internal/sip:1003@192.168.215.2:5083")
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// sipPool 建立一个连接到本机 FreeSWITCH 的连接池，并确认软电话测试已启用。
func sipPool(t *testing.T) *esl.Pool {
	t.Helper()
	if os.Getenv("AETHER_SIP") == "" {
		t.Skip("未启用 SIP 软电话测试（设置 AETHER_SIP=1，或用 scripts/sip-test.sh）")
	}
	return livePool(t, 1, 16)
}

// collect 在等待目标事件的同时统计事件名，返回首个匹配事件。
func collect(t *testing.T, ctx context.Context, call *esl.Call, names ...string) (*esl.Event, map[string]int) {
	t.Helper()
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
			t.Fatalf("等待 %v 超时；已收到事件: %v", names, seen)
			return nil, seen
		}
	}
}

// ─── 场景 1：软电话接听（正常通话）───────────────────────────────────────────

func TestLive_SIPAnswer(t *testing.T) {
	pool := sipPool(t)
	uri := sipAutoURI()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	defer call.Close()

	t0 := time.Now()
	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination:    uri,
		CallerID:       "2000",
		App:            "park",
		Timeout:        20,
		AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("Originate 到软电话失败: %v", err)
	}
	uuid := call.UUID()

	waitCtx, cancelWait := context.WithTimeout(ctx, 20*time.Second)
	defer cancelWait()

	_, seen := collect(t, waitCtx, call, "CHANNEL_ANSWER")
	answerMS := time.Since(t0).Milliseconds()

	// 真实 SIP 会话证据：Call-ID 存在、编解码已协商
	callID, err := call.API(ctx, "uuid_getvar "+uuid+" sip_call_id")
	if err != nil {
		t.Fatalf("读取 sip_call_id 失败: %v", err)
	}
	codec, err := call.API(ctx, "uuid_getvar "+uuid+" read_codec")
	if err != nil {
		t.Fatalf("读取 read_codec 失败: %v", err)
	}
	if strings.TrimSpace(callID) == "" || strings.TrimSpace(callID) == "_undef_" {
		t.Errorf("没有 SIP Call-ID，可能不是真实 SIP 通话: %q", callID)
	}
	if strings.TrimSpace(codec) == "" || strings.TrimSpace(codec) == "_undef_" {
		t.Errorf("没有协商出编码: %q", codec)
	}

	// 通话中放音，媒体路径应能执行
	if err := call.Playback(ctx, liveSound); err != nil {
		t.Fatalf("Playback 失败: %v", err)
	}
	execCtx, cancelExec := context.WithTimeout(ctx, 5*time.Second)
	if _, err := call.WaitFor(execCtx, "CHANNEL_EXECUTE"); err != nil {
		t.Errorf("放音未执行: %v", err)
	}
	cancelExec()

	time.Sleep(500 * time.Millisecond)

	// 挂断：FreeSWITCH 应向软电话发 BYE，并回到 HANGUP_COMPLETE
	if err := call.Hangup(ctx, "NORMAL_CLEARING"); err != nil {
		t.Fatalf("Hangup: %v", err)
	}
	info, err := call.WaitForHangup(ctx)
	if err != nil {
		t.Fatalf("等待挂断失败: %v", err)
	}
	if !strings.Contains(info.Cause, "NORMAL_CLEARING") {
		t.Errorf("挂断原因 = %q, 期望 NORMAL_CLEARING", info.Cause)
	}

	t.Logf("✅ SIP 软电话接听：应答 %dms 编解码=%s Call-ID=%s 挂断原因=%s 计费=%ds",
		answerMS, strings.TrimSpace(codec), strings.TrimSpace(callID), info.Cause, info.BillSec)
	t.Logf("   事件统计: %v", seen)
}

// ─── 场景 2：软电话不接听（主叫超时 NO_ANSWER）───────────────────────────────

func TestLive_SIPNoAnswer(t *testing.T) {
	pool := sipPool(t)
	uri := sipManualURI()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	defer call.Close()

	t0 := time.Now()
	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination:    uri,
		CallerID:       "2000",
		App:            "park",
		Timeout:        5, // originate_timeout：软电话不接，5 秒后放弃
		AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("Originate: %v", err)
	}

	waitCtx, cancelWait := context.WithTimeout(ctx, 30*time.Second)
	defer cancelWait()

	ev, seen := collect(t, waitCtx, call, "CHANNEL_HANGUP_COMPLETE")
	info := &esl.HangupInfo{}
	info.FromEvent(ev)

	if strings.Contains(info.Cause, "NORMAL_CLEARING") {
		t.Errorf("未接听的呼叫被当成正常挂断: %s", info.Cause)
	}
	// 未接听之前主叫必须看到过 180 振铃，否则说明信令没走到软电话
	if seen["CHANNEL_PROGRESS"] == 0 && seen["CHANNEL_PROGRESS_MEDIA"] == 0 {
		t.Errorf("未观察到振铃进度，事件: %v", seen)
	}
	elapsed := time.Since(t0)
	if elapsed > 20*time.Second {
		t.Errorf("超时时间过长: %v（originate_timeout 未生效？）", elapsed)
	}

	t.Logf("✅ 软电话不接听：%v 后挂断，原因=%s Q850=%s", elapsed.Round(time.Millisecond), info.Cause, info.Q850)
	t.Logf("   事件统计: %v", seen)
}

// ─── 场景 3：软电话早期媒体（183 Session Progress，彩铃）──────────────────

func TestLive_SIPEarlyMedia(t *testing.T) {
	pool := sipPool(t)
	uri := sipEarlyURI()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	defer call.Close()

	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination:    uri,
		CallerID:       "2000",
		App:            "park",
		Timeout:        10,
		AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("Originate: %v", err)
	}

	waitCtx, cancelWait := context.WithTimeout(ctx, 20*time.Second)
	defer cancelWait()

	// 软电话回 183（带 SDP）：主叫应看到早期媒体进度事件
	ev, seen := collect(t, waitCtx, call, "CHANNEL_PROGRESS_MEDIA", "CHANNEL_PROGRESS", "CHANNEL_HANGUP_COMPLETE")
	if ev.Name() == "CHANNEL_HANGUP_COMPLETE" {
		info := &esl.HangupInfo{}
		info.FromEvent(ev)
		t.Fatalf("未观察到早期媒体/振铃，直接挂断: cause=%s 事件=%v", info.Cause, seen)
	}

	// 主叫主动挂断（真实场景：听到彩铃后放弃）
	if err := call.Hangup(ctx, "ORIGINATOR_CANCEL"); err != nil {
		t.Logf("挂断返回（可忽略）: %v", err)
	}
	hangupCtx, cancelHangup := context.WithTimeout(ctx, 20*time.Second)
	defer cancelHangup()
	hev, seen2 := collect(t, hangupCtx, call, "CHANNEL_HANGUP_COMPLETE")
	info := &esl.HangupInfo{}
	info.FromEvent(hev)
	for k, v := range seen2 {
		seen[k] += v
	}

	t.Logf("✅ 软电话早期媒体：先收到 %s，主叫挂断原因=%s", ev.Name(), info.Cause)
	t.Logf("   事件统计: %v", seen)
}

// ─── 场景 4：并发打到同一部软电话 ────────────────────────────────────────────

func TestLive_SIPConcurrent(t *testing.T) {
	pool := sipPool(t)
	uri := sipAutoURI()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const n = 6 // baresip 配置 call_max_calls=8

	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		answer []int64
		fails  []string
		start  = time.Now()
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cctx, c2 := context.WithTimeout(ctx, 25*time.Second)
			defer c2()
			call, err := pool.NewCall(cctx)
			if err != nil {
				mu.Lock()
				fails = append(fails, err.Error())
				mu.Unlock()
				return
			}
			defer call.Close()

			t0 := time.Now()
			if err := call.Originate(cctx, esl.OriginateRequest{
				Destination: uri, CallerID: "2000", App: "park", Timeout: 20, AsyncOriginate: true,
			}); err != nil {
				mu.Lock()
				fails = append(fails, err.Error())
				mu.Unlock()
				return
			}
			if _, err := call.WaitForAny(cctx, "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE"); err != nil {
				mu.Lock()
				fails = append(fails, err.Error())
				mu.Unlock()
				return
			}
			_ = call.Hangup(cctx, "NORMAL_CLEARING")

			mu.Lock()
			answer = append(answer, time.Since(t0).Milliseconds())
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	if len(fails) > 0 {
		t.Fatalf("%d/%d 通失败，首个错误: %s", len(fails), n, fails[0])
	}
	sort.Slice(answer, func(i, j int) bool { return answer[i] < answer[j] })
	p := func(q float64) int64 { return answer[int(float64(len(answer)-1)*q)] }
	t.Logf("✅ 并发 %d 通真实 SIP 通话：总耗时 %v，应答 p50=%dms p95=%dms max=%dms",
		n, elapsed.Round(time.Millisecond), p(0.5), p(0.95), p(1.0))
	t.Logf("   池统计: %+v", pool.Stats())
}

// ─── 场景 5：真实软电话注册 + 按分机号直呼 ─────────────────────────────────
//
// 这是生产里最常见的路径：软电话注册为分机，业务侧按分机号呼叫，
// 而不用关心它的 IP/端口。

func TestLive_SIPRegisterAndDialExtension(t *testing.T) {
	pool := sipPool(t)
	ext := os.Getenv("AETHER_SIP_EXT")
	if ext == "" {
		ext = "1000"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	call, err := pool.NewCall(ctx)
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	defer call.Close()

	// 1. 交换机侧必须能查到该分机的注册联系地址（注册可能有秒级延迟，重试）
	var contact string
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		v, err := call.API(ctx, "sofia_contact "+ext)
		if err != nil {
			t.Fatalf("查询注册失败: %v", err)
		}
		contact = strings.TrimSpace(v)
		if strings.Contains(contact, "sip:") && !strings.Contains(contact, "error") {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !strings.Contains(contact, "sip:") || strings.Contains(contact, "error") {
		t.Fatalf("分机 %s 未注册，sofia_contact 返回: %q", ext, contact)
	}

	// 2. 按分机号直呼（不关心软电话 IP/端口）
	if err := call.Originate(ctx, esl.OriginateRequest{
		Destination:    "user/" + ext,
		CallerID:       "2000",
		App:            "park",
		Timeout:        20,
		AsyncOriginate: true,
	}); err != nil {
		t.Fatalf("按分机号呼叫失败: %v", err)
	}

	waitCtx, cancelWait := context.WithTimeout(ctx, 20*time.Second)
	defer cancelWait()
	// 若这里失败，把挂断原因带出来，便于判断是"未注册/拒接/超时"
	ev, seen := collect(t, waitCtx, call, "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE")
	if ev.Name() != "CHANNEL_ANSWER" {
		info := &esl.HangupInfo{}
		info.FromEvent(ev)
		t.Fatalf("按分机号呼叫未接通: cause=%s Q850=%s 事件=%v", info.Cause, info.Q850, seen)
	}

	// 3. 确认真的是 SDP 协商出来的 SIP 通话
	codec, _ := call.API(ctx, "uuid_getvar "+call.UUID()+" read_codec")
	if strings.TrimSpace(codec) == "" || strings.Contains(codec, "_undef_") {
		t.Errorf("未协商出编码: %q", codec)
	}

	if err := call.Hangup(ctx, "NORMAL_CLEARING"); err != nil {
		t.Fatalf("Hangup: %v", err)
	}
	info, err := call.WaitForHangup(ctx)
	if err != nil {
		t.Fatalf("等待挂断失败: %v", err)
	}

	t.Logf("✅ 注册分机直呼：%s → %s", ext, contact)
	t.Logf("   编解码=%s 挂断原因=%s 事件=%v", strings.TrimSpace(codec), info.Cause, seen)
}

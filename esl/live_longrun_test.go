package esl_test

// 长跑/长稳验证：业务服务可能连续运行数月，连接池必须能长期持有。
//
// 这里用「反复通话 + 反复断链重连」模拟长期运行，断言：
//   - goroutine 数不随通话/重连次数增长（无泄漏）
//   - 事件竞态缓存不增长（无内存累积）
//   - 池始终保持可用（Ready），且没有槽位泄漏

import (
	"context"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
)

func TestLive_LongRunChurn(t *testing.T) {
	if os.Getenv("AETHER_SIP") == "" {
		t.Skip("未启用 SIP 测试")
	}
	pool := sipPoolFull(t)

	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	placeCall := func() error {
		cctx, c2 := context.WithTimeout(ctx, 20*time.Second)
		defer c2()
		call, err := pool.NewCall(cctx)
		if err != nil {
			return err
		}
		defer call.Close()

		if err := call.Originate(cctx, esl.OriginateRequest{
			Destination: sipAutoURI(), CallerID: "2000", App: "park",
			Timeout: 15, AsyncOriginate: true,
		}); err != nil {
			return err
		}
		if _, err := call.WaitForAny(cctx, "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE"); err != nil {
			return err
		}
		_ = call.Hangup(cctx, "NORMAL_CLEARING")

		// 周期性制造断链：验证重连不会泄漏资源
		if time.Now().UnixNano()%5 == 0 {
			if tr := call.Conn().Transport(); tr != nil {
				_, _ = tr.SendCommand(cctx, "exit")
			}
		}
		return nil
	}

	// 预热（建立连接池、加载模块）
	for i := 0; i < 3; i++ {
		if err := placeCall(); err != nil {
			t.Fatalf("预热失败: %v", err)
		}
	}
	time.Sleep(500 * time.Millisecond)
	runtime.GC()
	baseline := runtime.NumGoroutine()
	baseStats := pool.Stats()

	const (
		rounds          = 8
		callsPerRound   = 5
		forceDisconnect = 2 // 两轮断一次链
	)
	var disconnects int
	for r := 0; r < rounds; r++ {
		for i := 0; i < callsPerRound; i++ {
			if err := placeCall(); err != nil {
				t.Fatalf("第 %d 轮第 %d 通失败: %v", r+1, i+1, err)
			}
		}
		if r%forceDisconnect == forceDisconnect-1 {
			// 主动断开当前连接，逼迫重连
			if c, err := pool.NewCall(ctx); err == nil {
				if tr := c.Conn().Transport(); tr != nil {
					_, _ = tr.SendCommand(ctx, "exit")
					disconnects++
				}
				_ = c.Close()
			}
		}
	}

	time.Sleep(2 * time.Second) // 让重连与清扫落定
	runtime.GC()
	after := runtime.NumGoroutine()
	st := pool.Stats()

	goroutineGrowth := after - baseline
	t.Logf("通话 %d 通，主动断链 %d 次", rounds*callsPerRound, disconnects)
	t.Logf("goroutine: 基线 %d → 结束 %d（增长 %d）", baseline, after, goroutineGrowth)
	t.Logf("池统计: ready=%v readyConns=%d reconnects=%d(基线 %d) cachedEvents=%d active=%d",
		st.Ready, st.ReadyConns, st.Reconnects, baseStats.Reconnects, st.CachedEvents, st.CallsActive)

	if !st.Ready {
		t.Fatalf("长跑结束后连接池不可用: %+v", st)
	}
	if st.CallsActive != 0 {
		t.Errorf("存在槽位泄漏: CallsActive=%d", st.CallsActive)
	}
	// 允许少量波动（测试框架/GC 线程），但不应随通话数线性增长
	if goroutineGrowth > 12 {
		t.Errorf("goroutine 增长异常：%d（基线 %d → %d）", goroutineGrowth, baseline, after)
	}
	// 缓存上限 = 连接数 × EventCacheSize(1024)，这里给足余量
	if st.CachedEvents > 2*1024 {
		t.Errorf("事件缓存增长: %d", st.CachedEvents)
	}
	if disconnects > 0 && st.Reconnects <= baseStats.Reconnects {
		t.Errorf("主动断链后未观察到重连")
	}
}

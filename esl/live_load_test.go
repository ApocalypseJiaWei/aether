package esl_test

// 持续吞吐压测：真实软电话 + 真实 FreeSWITCH，按固定 CPS 打进呼叫。
//
// 用来回答「50 通/秒的高并发场景能不能撑住」，并量化两个关键的规模效应：
//   - 并发度 = CPS × 通话时长（池容量必须覆盖）
//   - 事件量 = 交换机事件率 × 连接数（event plain ALL 时每条连接都收全量）
//
// 环境变量：
//   AETHER_CPS            目标每秒呼叫数（默认 50）
//   AETHER_CPS_DURATION   持续秒数（默认 10）
//   AETHER_MIN_EVENTS=1   订阅最小事件集（而非 event plain ALL）
//   AETHER_POOL_CONNS     连接数（默认 4）
//   AETHER_POOL_MAXCALLS  每连接最大并发（默认 100）

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
)

func envInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

// minimalEvents 是软电话测试实际关心的事件，替代 event plain ALL。
func minimalEvents() []string {
	return []string{
		"CHANNEL_CREATE", "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE",
		"CHANNEL_PROGRESS", "CHANNEL_PROGRESS_MEDIA", "CHANNEL_BRIDGE",
		"CHANNEL_EXECUTE", "CHANNEL_EXECUTE_COMPLETE", "RECORD_START",
	}
}

func TestLive_SustainedCPS(t *testing.T) {
	if os.Getenv("AETHER_SIP") == "" {
		t.Skip("未启用 SIP 测试")
	}
	cps := envInt("AETHER_CPS", 50)
	seconds := envInt("AETHER_CPS_DURATION", 10)
	conns := envInt("AETHER_POOL_CONNS", 4)
	maxCalls := envInt("AETHER_POOL_MAXCALLS", 100)
	eventConns := envInt("AETHER_EVENT_CONNS", 0) // >0：把事件面拆出去
	total := cps * seconds

	cfg := esl.PoolConfig{
		Addr:            liveAddr(t),
		Password:        livePassword,
		Size:            conns,
		EventSize:       eventConns,
		MaxCallsPerConn: maxCalls,
		AcquireTimeout:  10 * time.Second,
		ConnectTimeout:  5 * time.Second,
		CommandTimeout:  10 * time.Second,
		Reconnect:       &esl.ReconnectConfig{InitialDelay: 100 * esl.Millisecond, MaxDelay: time.Second},
		TCP: &esl.TCPConfig{
			DialTimeout: 3 * time.Second,
			Heartbeat:   esl.HeartbeatConfig{Idle: 30 * time.Second, Timeout: 2 * time.Second, MaxFailures: 3},
		},
	}
	eventMode := "event plain ALL"
	if os.Getenv("AETHER_MIN_EVENTS") != "" {
		cfg.Events = minimalEvents()
		eventMode = fmt.Sprintf("最小事件集 (%d 种)", len(cfg.Events))
	}

	pool, err := esl.NewPool(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	defer pool.Close()
	if err := pool.WaitReady(context.Background()); err != nil {
		t.Fatalf("等待就绪: %v", err)
	}
	baseStats := pool.Stats()

	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(seconds+30)*time.Second)
	defer cancel()

	type result struct {
		ok      bool
		answer  time.Duration
		total   time.Duration
		errText string
	}

	jobs := make(chan int, cps)
	results := make(chan result, total)
	var (
		workers  = cps // 足够接住瞬时堆积
		wg       sync.WaitGroup
		started  = make(chan struct{})
		attempts int64
	)

	// 生产者：严格按 CPS 投放
	go func() {
		defer close(jobs)
		ticker := time.NewTicker(time.Second / time.Duration(cps))
		defer ticker.Stop()
		for i := 0; i < total; i++ {
			<-ticker.C
			select {
			case jobs <- i:
			case <-ctx.Done():
				return
			}
		}
		close(started)
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				atomic.AddInt64(&attempts, 1)
				cctx, c2 := context.WithTimeout(ctx, 25*time.Second)
				t0 := time.Now()

				call, err := pool.NewCall(cctx)
				if err != nil {
					results <- result{errText: "NewCall: " + err.Error()}
					c2()
					continue
				}
				if err := call.Originate(cctx, esl.OriginateRequest{
					Destination: sipAutoURI(), CallerID: "2000", App: "park",
					Timeout: 15, AsyncOriginate: true,
				}); err != nil {
					results <- result{errText: "Originate: " + err.Error()}
					call.Close()
					c2()
					continue
				}
				if _, err := call.WaitForAny(cctx, "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE"); err != nil {
					results <- result{errText: "Wait: " + err.Error()}
					call.Close()
					c2()
					continue
				}
				answer := time.Since(t0)
				_ = call.Hangup(cctx, "NORMAL_CLEARING")
				results <- result{ok: true, answer: answer, total: time.Since(t0)}
				call.Close()
				c2()
			}
		}()
	}

	wallStart := time.Now()
	// 等待生产者发完 + 消费完
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	<-done
	elapsed := time.Since(wallStart)

	close(results)
	var (
		oks, fails          int
		answerLat, totalLat []time.Duration
		firstErr            string
		eventCountBefore    = baseStats.EventsReceived
	)
	for r := range results {
		if r.ok {
			oks++
			answerLat = append(answerLat, r.answer)
			totalLat = append(totalLat, r.total)
		} else {
			fails++
			if firstErr == "" {
				firstErr = r.errText
			}
		}
	}

	sort.Slice(answerLat, func(i, j int) bool { return answerLat[i] < answerLat[j] })
	pct := func(v []time.Duration, q float64) time.Duration {
		if len(v) == 0 {
			return 0
		}
		return v[int(float64(len(v)-1)*q)]
	}

	time.Sleep(500 * time.Millisecond)
	runtime.GC()
	afterGoroutines := runtime.NumGoroutine()
	st := pool.Stats()

	achieved := float64(oks) / elapsed.Seconds()
	plane := "单平面（每条连接都收事件）"
	if eventConns > 0 {
		plane = fmt.Sprintf("拆分平面（%d 条命令连接 + %d 条事件连接）", conns, eventConns)
	}
	t.Logf("目标 %d CPS × %ds = %d 通；%s；每连接 %d；%s", cps, seconds, total, plane, maxCalls, eventMode)
	t.Logf("结果: 成功 %d / 失败 %d（%.2f%%），实际吞吐 %.1f 通/秒，总耗时 %v",
		oks, fails, float64(fails)*100/float64(oks+fails), achieved, elapsed.Round(time.Millisecond))
	t.Logf("应答延迟: p50=%v p95=%v p99=%v max=%v",
		pct(answerLat, 0.50).Round(time.Millisecond), pct(answerLat, 0.95).Round(time.Millisecond),
		pct(answerLat, 0.99).Round(time.Millisecond), pct(answerLat, 1.0).Round(time.Millisecond))
	t.Logf("单通耗时: p50=%v p95=%v", pct(totalLat, 0.50).Round(time.Millisecond), pct(totalLat, 0.95).Round(time.Millisecond))
	t.Logf("事件: 共收到 %d 条（%.1f 条/通）", st.EventsReceived-eventCountBefore,
		float64(st.EventsReceived-eventCountBefore)/float64(max(1, oks)))
	t.Logf("goroutine: %d → %d；池: ready=%v active=%d reconnects=%d cached=%d 看门狗替换=%d",
		baseGoroutines, afterGoroutines, st.Ready, st.CallsActive, st.Reconnects, st.CachedEvents, st.WatchdogReplacements)

	if fails > 0 && firstErr != "" {
		t.Logf("首个错误: %s", firstErr)
	}
	if fails*100 > oks+fails {
		t.Errorf("失败率过高: %d/%d", fails, oks+fails)
	}
	if achieved < float64(cps)*0.9 {
		t.Errorf("吞吐未达标: %.1f < %d CPS 的 90%%", achieved, cps)
	}
	if st.CallsActive != 0 {
		t.Errorf("存在槽位泄漏: CallsActive=%d", st.CallsActive)
	}
	if afterGoroutines-baseGoroutines > workers/2 {
		t.Errorf("goroutine 增长异常: %d → %d", baseGoroutines, afterGoroutines)
	}
}

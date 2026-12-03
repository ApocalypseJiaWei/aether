package inbound

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// syntheticClients 返回合成客户端数量（默认 200；AETHER_INBOUND_CLIENTS 可覆盖）。
func syntheticClients() int {
	if v := os.Getenv("AETHER_INBOUND_CLIENTS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 200
}

// fakeFSClient 扮演一份 FreeSWITCH 连接：发 connect、回真实帧、应答命令。
//
// 与 server_test.go 的 fakeFS 不同，这里不做断言，只求高并发下稳定跑完，
// 因此它直接把真实帧当作 connect 回复，并对每条 sendmsg 回 +OK。
func fakeFSClient(t *testing.T, addr string, replies int) error {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	r := bufio.NewReaderSize(conn, 64*1024)

	// 1. 读 connect
	line, err := r.ReadString('\n')
	if err != nil {
		return fmt.Errorf("read connect: %w", err)
	}
	if strings.TrimSpace(line) != "connect" {
		return fmt.Errorf("expected connect, got %q", strings.TrimSpace(line))
	}
	if blank, err := r.ReadString('\n'); err != nil || strings.TrimSpace(blank) != "" {
		return fmt.Errorf("connect not terminated by blank line")
	}

	// 2. 回真实 CHANNEL_DATA 帧
	if _, err := conn.Write(fixtureRaw); err != nil {
		return fmt.Errorf("write fixture: %w", err)
	}

	// 3. 为每条 sendmsg 回 +OK
	for i := 0; i < replies; i++ {
		var sb strings.Builder
		for {
			l, err := r.ReadString('\n')
			if err != nil {
				return fmt.Errorf("read command %d: %w", i, err)
			}
			if strings.TrimSpace(l) == "" {
				break
			}
			sb.WriteString(l)
		}
		if !strings.Contains(sb.String(), "sendmsg") {
			return fmt.Errorf("expected sendmsg, got %q", sb.String())
		}
		if _, err := conn.Write([]byte("Content-Type: command/reply\nReply-Text: %2BOK%0A\n\n")); err != nil {
			return fmt.Errorf("reply %d: %w", i, err)
		}
	}
	return nil
}

// fixtureRaw 在包初始化时载入一次，避免每个并发客户端都读文件。
var fixtureRaw = mustFixture()

func mustFixture() []byte {
	b, err := os.ReadFile("testdata/connect-reply.txt")
	if err != nil {
		panic("inbound: missing testdata/connect-reply.txt: " + err.Error())
	}
	return b
}

// TestConcurrentSessionsSynthetic 用 N 个合成客户端验证服务端并发容量。
//
// 与 scripts/inbound-load.sh 的区别：那条路径受 FreeSWITCH loopback 建立速率限制
// （实测峰值只有 ~23 并发），压不到服务端；这里直接说协议，能压到任意并发。
func TestConcurrentSessionsSynthetic(t *testing.T) {
	if testing.Short() {
		t.Skip("skip in -short")
	}
	n := syntheticClients()

	baseGoroutines := runtime.NumGoroutine()

	srv := startServer(t, Config{
		MaxSessions:    n * 2,
		SessionTimeout: 30 * time.Second,
		Handler: func(ctx context.Context, c *Call) {
			if err := c.Answer(ctx); err != nil {
				return
			}
			_ = c.Hangup(ctx, "NORMAL_CLEARING")
		},
	})

	var wg sync.WaitGroup
	errs := make(chan error, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fakeFSClient(t, srv.Addr(), 2); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("客户端失败: %v", err)
	}
	elapsed := time.Since(start)

	// 等所有会话收尾（handler 返回 → serveSession 退出）
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if srv.Stats().Active == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	st := srv.Stats()
	if st.Accepted != int64(n) {
		t.Errorf("Accepted=%d，期望 %d", st.Accepted, n)
	}
	if st.Completed != int64(n) {
		t.Errorf("Completed=%d，期望 %d", st.Completed, n)
	}
	if st.Active != 0 {
		t.Errorf("结束时 Active=%d，期望 0（会话泄漏）", st.Active)
	}
	if st.Rejected != 0 {
		t.Errorf("Rejected=%d，上限足够时不应拒绝", st.Rejected)
	}

	// goroutine 必须回落（允许少量残留：测试框架自身）
	deadline = time.Now().Add(5 * time.Second)
	var final int
	for time.Now().Before(deadline) {
		final = runtime.NumGoroutine()
		if final <= baseGoroutines+10 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if final > baseGoroutines+10 {
		got := make([]byte, 1<<20)
		nb := runtime.Stack(got, true)
		t.Errorf("goroutine 未回落：baseline=%d final=%d\n%s", baseGoroutines, final, got[:nb])
	}

	t.Logf("✅ %d 并发会话：accepted=%d completed=%d active=0 rejected=0，耗时 %s，goroutine %d→%d",
		n, st.Accepted, st.Completed, elapsed.Round(time.Millisecond), baseGoroutines, final)
}

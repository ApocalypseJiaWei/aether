package inbound

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// fixtureBytes 返回真实的 connect 回复帧（FreeSWITCH 1.11.1 抓包，脱敏）。
func fixtureBytes(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/connect-reply.txt")
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
	return b
}

// fakeFS 扮演 FreeSWITCH 一侧：先读 connect，再回帧、应答命令。
type fakeFS struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
	mu   sync.Mutex
	sent []string
}

func newFakeFS(t *testing.T, conn net.Conn) *fakeFS {
	return &fakeFS{t: t, conn: conn, r: bufio.NewReader(conn)}
}

// expectConnect 断言服务端先说话，且第一条命令必须是 connect。
func (f *fakeFS) expectConnect() {
	f.t.Helper()
	_ = f.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	line, err := f.r.ReadString('\n')
	if err != nil {
		f.t.Fatalf("读第一条命令失败: %v", err)
	}
	if strings.TrimSpace(line) != "connect" {
		f.t.Fatalf("第一条命令必须是 connect，实际 %q", strings.TrimSpace(line))
	}
	// 命令块以空行结束
	if blank, err := f.r.ReadString('\n'); err != nil || strings.TrimSpace(blank) != "" {
		f.t.Fatalf("connect 后应为空行，实际 %q err=%v", blank, err)
	}
}

// sendFixture 发出真实的 CHANNEL_DATA 回复。
func (f *fakeFS) sendFixture() { f.write(fixtureBytes(f.t)) }

func (f *fakeFS) write(b []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, err := f.conn.Write(b); err != nil {
		f.t.Logf("fakeFS write: %v", err)
	}
}

func (f *fakeFS) sendReply(text string) {
	f.write([]byte("Content-Type: command/reply\nReply-Text: " + text + "\n\n"))
}

// readCommand 读一个命令块（到空行为止），返回整块文本。
func (f *fakeFS) readCommand() string {
	f.t.Helper()
	_ = f.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	var sb strings.Builder
	for {
		line, err := f.r.ReadString('\n')
		if err != nil {
			f.t.Fatalf("读命令失败: %v (已读 %q)", err, sb.String())
		}
		if strings.TrimSpace(line) == "" {
			return sb.String()
		}
		sb.WriteString(line)
	}
}

// startServer 起一个监听随机端口的服务端。
func startServer(t *testing.T, cfg Config) *Server {
	t.Helper()
	cfg.Addr = "127.0.0.1:0"
	srv, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Listen(); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		shCtx, shCancel := context.WithTimeout(context.Background(), time.Second)
		defer shCancel()
		_ = srv.Shutdown(shCtx)
		<-done
	})
	return srv
}

// dialFS 连上服务端并返回 fakeFS。
func dialFS(t *testing.T, srv *Server) *fakeFS {
	t.Helper()
	conn, err := net.DialTimeout("tcp", srv.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return newFakeFS(t, conn)
}

// TestServerSpeaksFirstWithConnect 验证协议第 1 条：服务端先发 connect。
func TestServerSpeaksFirstWithConnect(t *testing.T) {
	srv := startServer(t, Config{Handler: func(ctx context.Context, c *Call) {}})
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()
}

// TestHandlerReceivesChannelData 验证处理器拿到完整通道快照。
func TestHandlerReceivesChannelData(t *testing.T) {
	got := make(chan *Call, 1)
	srv := startServer(t, Config{Handler: func(ctx context.Context, c *Call) {
		got <- c
	}})
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()

	select {
	case c := <-got:
		if len(c.UUID()) != 36 {
			t.Errorf("UUID 异常: %q", c.UUID())
		}
		if c.Context() != "default" {
			t.Errorf("Context = %q", c.Context())
		}
		if c.CallerID() == "" || c.Destination() == "" {
			t.Errorf("主被叫为空: %q -> %q", c.CallerID(), c.Destination())
		}
		if c.SocketMode() != "static" || c.Control() != "single-channel" {
			t.Errorf("标志: mode=%q control=%q", c.SocketMode(), c.Control())
		}
		if c.Var("call_uuid") == "" {
			t.Error("通道变量未暴露")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("处理器未被调用")
	}
}

// TestAnswerSendsSendmsg 验证控制命令的线格式，并等待 command/reply。
func TestAnswerSendsSendmsg(t *testing.T) {
	done := make(chan error, 1)
	srv := startServer(t, Config{Handler: func(ctx context.Context, c *Call) {
		done <- c.Answer(ctx)
	}})
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()

	cmd := fs.readCommand()
	for _, want := range []string{"sendmsg ", "call-command: execute", "execute-app-name: answer"} {
		if !strings.Contains(cmd, want) {
			t.Errorf("sendmsg 缺少 %q，实际:\n%s", want, cmd)
		}
	}
	fs.sendReply("+OK")
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Answer 返回错误: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Answer 未返回")
	}
}

// TestCommandRejectedSurfacesError 验证 -ERR 回复转成错误。
func TestCommandRejectedSurfacesError(t *testing.T) {
	done := make(chan error, 1)
	srv := startServer(t, Config{Handler: func(ctx context.Context, c *Call) {
		done <- c.Playback(ctx, "missing.wav")
	}})
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()
	_ = fs.readCommand()
	fs.sendReply("-ERR FILE NOT FOUND")

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "FILE NOT FOUND") {
			t.Errorf("应把 -ERR 变成错误，得到 %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("未返回")
	}
}

// TestGetVar 验证 getvar 命令与 Reply-Text 解析。
func TestGetVar(t *testing.T) {
	type res struct {
		v   string
		err error
	}
	done := make(chan res, 1)
	srv := startServer(t, Config{Handler: func(ctx context.Context, c *Call) {
		v, err := c.GetVar(ctx, "caller_id_number")
		done <- res{v, err}
	}})
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()

	cmd := fs.readCommand()
	if !strings.Contains(cmd, "getvar caller_id_number") {
		t.Errorf("getvar 命令格式错误: %q", cmd)
	}
	fs.sendReply("+OK 13800138000")

	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("GetVar: %v", r.err)
		}
		if !strings.Contains(r.v, "13800138000") {
			t.Errorf("GetVar = %q", r.v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("GetVar 未返回")
	}
}

// TestMaxSessionsRejects 验证并发上限：超限连接被立刻关闭。
func TestMaxSessionsRejects(t *testing.T) {
	release := make(chan struct{})
	srv := startServer(t, Config{MaxSessions: 1, Handler: func(ctx context.Context, c *Call) {
		<-release
	}})

	first := dialFS(t, srv)
	first.expectConnect()
	first.sendFixture()
	// 等第一个会话进入 handler
	deadline := time.Now().Add(2 * time.Second)
	for srv.Stats().Active < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	second, err := net.DialTimeout("tcp", srv.Addr(), time.Second)
	if err != nil {
		t.Fatalf("dial second: %v", err)
	}
	defer second.Close()
	_ = second.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadAll(second); err != nil {
		t.Logf("第二连接读结束（预期被关闭）: %v", err)
	}
	if got := srv.Stats().Rejected; got != 1 {
		t.Errorf("Rejected 应为 1，实际 %d", got)
	}
	close(release)
}

// TestSessionTimeoutClosesCall 验证超时会关闭会话（卡住的处理器不能永久占坑）。
func TestSessionTimeoutClosesCall(t *testing.T) {
	closed := make(chan struct{})
	srv := startServer(t, Config{
		SessionTimeout: 150 * time.Millisecond,
		Handler: func(ctx context.Context, c *Call) {
			select {
			case <-c.Done(): // 会话被关闭时应立刻返回
				close(closed)
			case <-time.After(3 * time.Second):
			}
		},
	})
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()

	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("会话超时未关闭 Call")
	}
}

// TestDisconnectNoticeClosesCall 验证 text/disconnect-notice 结束会话。
func TestDisconnectNoticeClosesCall(t *testing.T) {
	closed := make(chan struct{})
	srv := startServer(t, Config{Handler: func(ctx context.Context, c *Call) {
		select {
		case <-c.Done():
			close(closed)
		case <-time.After(3 * time.Second):
		}
	}})
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()
	fs.write([]byte("Content-Type: text/disconnect-notice\nContent-Length: 9\n\nbye now!\n"))

	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("收到 disconnect-notice 后未关闭会话")
	}
}

// TestEventsDeliveredAndDropped 验证事件投递；处理器不读时丢弃而不是阻塞。
func TestEventsDeliveredAndDropped(t *testing.T) {
	got := make(chan int, 1)
	srv := startServer(t, Config{Handler: func(ctx context.Context, c *Call) {
		if err := c.Subscribe(ctx); err != nil {
			got <- -1
			return
		}
		// 只读 1 条，其余应被丢弃而不是卡住读循环
		ev := <-c.Events()
		if ev.Get("Event-Name") != "CHANNEL_STATE" {
			got <- -2
			return
		}
		time.Sleep(300 * time.Millisecond)
		got <- int(c.Dropped())
	}})
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()

	cmd := fs.readCommand()
	if !strings.Contains(cmd, "myevents") {
		t.Errorf("Subscribe 应发送 myevents，实际 %q", cmd)
	}
	fs.sendReply("+OK")

	// 200 条普通事件（CHANNEL_STATE 非临界），远超过普通队列上限 64
	for i := 0; i < 200; i++ {
		fs.write([]byte(fmt.Sprintf("Event-Name: CHANNEL_STATE\nEvent-Sequence: %d\n\n", i)))
	}

	select {
	case n := <-got:
		if n <= 0 {
			t.Errorf("应丢弃事件（Dropped>0），实际 %d", n)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("事件投递阻塞（读循环被卡住）")
	}
}

// TestHangupSendsCommand 验证挂断命令的线上格式（不主动关 socket，
// 以便继续收 CHANNEL_HANGUP_COMPLETE 这类尾随事件）。
func TestHangupSendsCommand(t *testing.T) {
	errc := make(chan error, 1)
	srv := startServer(t, Config{Handler: func(ctx context.Context, c *Call) {
		errc <- c.Hangup(ctx, "NORMAL_CLEARING")
	}})
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()

	cmd := fs.readCommand()
	for _, want := range []string{"sendmsg ", "execute-app-name: hangup", "execute-app-arg: NORMAL_CLEARING"} {
		if !strings.Contains(cmd, want) {
			t.Errorf("hangup 命令缺少 %q，实际:\n%s", want, cmd)
		}
	}
	fs.sendReply("+OK")

	select {
	case err := <-errc:
		if err != nil {
			t.Errorf("Hangup 返回错误: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Hangup 未返回")
	}

	// 挂断应答之后 socket 仍应开着：对端还能继续推事件
	fs.write([]byte("Content-Type: text/event-plain\nContent-Length: 42\n\nEvent-Name: CHANNEL_HANGUP_COMPLETE\n"))
	time.Sleep(100 * time.Millisecond)
}

// TestHandshakeFailureIsCounted 验证握手失败被计数且不影响服务继续 accept。
func TestHandshakeFailureIsCounted(t *testing.T) {
	srv := startServer(t, Config{Handler: func(ctx context.Context, c *Call) {}})

	bad, err := net.DialTimeout("tcp", srv.Addr(), time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	// 读掉 connect 但不回帧，直接关掉 → 握手失败
	_, _ = bufio.NewReader(bad).ReadString('\n')
	_ = bad.Close()

	deadline := time.Now().Add(2 * time.Second)
	for srv.Stats().Handshake == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := srv.Stats().Handshake; got != 1 {
		t.Errorf("Handshake 失败计数应为 1，实际 %d", got)
	}

	// 服务应仍然可用
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()
}

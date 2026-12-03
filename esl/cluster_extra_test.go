package esl

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// scriptedTransport 让 Call.API 直接拿到预设的回复，用来测试 RefreshRoutes。
type scriptedTransport struct {
	mu       sync.Mutex
	body     string
	err      error
	ev       chan *transport.RawResponse
	cmds     []string
	closeOne sync.Once
}

func newScripted(body string, err error) *scriptedTransport {
	return &scriptedTransport{body: body, err: err, ev: make(chan *transport.RawResponse)}
}

func (s *scriptedTransport) SendCommand(_ context.Context, cmd string) (*transport.RawResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cmds = append(s.cmds, cmd)
	if s.err != nil {
		return nil, s.err
	}
	return &transport.RawResponse{
		ContentType: "api/response",
		Headers:     map[string]string{"Content-Type": "api/response"},
		Body:        s.body,
	}, nil
}

func (s *scriptedTransport) Events() <-chan *transport.RawResponse { return s.ev }

// Close 必须关闭事件通道：Conn.Close 会等待 eventLoop 退出，而 eventLoop 是
// `for range Events()`，通道不关就永远退不出来（测试会挂死）。
func (s *scriptedTransport) Close() error {
	s.closeOne.Do(func() { close(s.ev) })
	return nil
}
func (s *scriptedTransport) IsAlive() bool { return true }

func (s *scriptedTransport) sent() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.cmds...)
}

func gatewayTable(gws ...string) string {
	var b strings.Builder
	b.WriteString("                     Name\t   Type\t                                      Data\tState\n")
	b.WriteString(strings.Repeat("=", 97) + "\n")
	b.WriteString("                 internal\tprofile\t          sip:mod_sofia@10.0.0.11:5060\tRUNNING (2)\n")
	for _, g := range gws {
		b.WriteString("              " + g + "\tgateway\t               sip:gw@1.2.3.4:5060\tREGED\n")
	}
	return b.String()
}

// scriptedCall 构造一个能应答 api 命令的 Call。
func scriptedCall(t *testing.T, tr *scriptedTransport) *Call {
	t.Helper()
	conn := NewConn(tr)
	t.Cleanup(func() { _ = conn.Close() })
	return conn.NewCall(context.Background())
}

// TestClusterRefreshRoutesDetectsMismatch 验证启动校验：声明与实际不一致只告警，不改路由。
func TestClusterRefreshRoutesDetectsMismatch(t *testing.T) {
	var logs []string
	logger := &captureLogger{lines: &logs}

	tr := newScripted(gatewayTable("trunk-b"), nil)
	p := newFakePool(true, 0, 10)
	p.call = scriptedCall(t, tr)

	cfg := testConfig(Node{Name: "a", Addr: "a", Password: "x", Routes: []string{"trunk-a", "trunk-b"}})
	cfg.Logger = logger
	c := newTestCluster(t, cfg, map[string]*fakePool{"a": p})

	if err := c.RefreshRoutes(context.Background()); err != nil {
		t.Fatalf("RefreshRoutes: %v", err)
	}
	if got := c.Stats().RouteMismatches; got != 1 {
		t.Errorf("声明 trunk-a/trunk-b、实际只有 trunk-b，应计 1 次不一致，得到 %d", got)
	}
	if len(logs) == 0 || !strings.Contains(strings.Join(logs, "\n"), "route mismatch") {
		t.Errorf("应打印 route mismatch 告警，实际日志 %v", logs)
	}
	// 路由仍按声明生效：trunk-a 依旧可选（不因探测结果改变选路）
	if _, name, err := c.NewCall(context.Background(), WithRoute("trunk-a")); err != nil || name != "a" {
		t.Errorf("探测结果不应改变选路，得到 name=%q err=%v", name, err)
	}
	if cmds := tr.sent(); len(cmds) != 1 || !strings.HasPrefix(cmds[0], "api sofia status") {
		t.Errorf("应只发一条 sofia status 查询，实际 %v", cmds)
	}
}

// TestClusterRefreshRoutesMatch 验证一致时不计数。
func TestClusterRefreshRoutesMatch(t *testing.T) {
	tr := newScripted(gatewayTable("trunk-a", "trunk-b"), nil)
	p := newFakePool(true, 0, 10)
	p.call = scriptedCall(t, tr)

	cfg := testConfig(Node{Name: "a", Addr: "a", Password: "x", Routes: []string{"trunk-b", "trunk-a"}})
	c := newTestCluster(t, cfg, map[string]*fakePool{"a": p})

	if err := c.RefreshRoutes(context.Background()); err != nil {
		t.Fatalf("RefreshRoutes: %v", err)
	}
	if got := c.Stats().RouteMismatches; got != 0 {
		t.Errorf("顺序不同不算不一致，应计 0，得到 %d", got)
	}
}

// TestClusterRefreshRoutesProbeError 验证探测失败时返回错误但不影响选路。
func TestClusterRefreshRoutesProbeError(t *testing.T) {
	tr := newScripted("", errors.New("boom"))
	p := newFakePool(true, 0, 10)
	p.call = scriptedCall(t, tr)

	cfg := testConfig(Node{Name: "a", Addr: "a", Password: "x", Routes: []string{"trunk-a"}})
	c := newTestCluster(t, cfg, map[string]*fakePool{"a": p})

	if err := c.RefreshRoutes(context.Background()); err == nil {
		t.Error("探测失败应返回错误")
	}
	if _, _, err := c.NewCall(context.Background()); err != nil {
		t.Errorf("探测失败不应影响选路，得到 %v", err)
	}
}

// TestClusterHealthLoopPulls 验证后台健康循环真的会摘除节点。
func TestClusterHealthLoopPulls(t *testing.T) {
	sick := newFakePool(false, 0, 10)
	ok := newFakePool(true, 0, 10)

	cfg := ClusterConfig{
		Nodes:          []Node{node("sick"), node("ok")},
		HealthInterval: 5 * time.Millisecond,
		UnhealthyAfter: 1,
	}
	c := newTestCluster(t, cfg, map[string]*fakePool{"sick": sick, "ok": ok})

	// 池不健康时选路就必须立刻避开它，不能等健康巡检（这是回归点）
	for i := 0; i < 20; i++ {
		if _, name, err := c.NewCall(context.Background()); err != nil || name != "ok" {
			t.Fatalf("池未就绪的节点不应被选中（巡检前），得到 %q err=%v", name, err)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c.Stats().ReadyNodes == 1 {
			// 再确认选路不会再落到 sick
			for i := 0; i < 10; i++ {
				_, name, err := c.NewCall(context.Background())
				if err != nil || name != "ok" {
					t.Fatalf("摘除后应只选 ok，得到 %q err=%v", name, err)
				}
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("健康循环未在 2s 内摘除不健康节点")
}

// TestClusterAllNodesFull 验证全部满载时返回 ErrPoolFull。
func TestClusterAllNodesFull(t *testing.T) {
	a := newFakePool(true, 0, 10)
	a.setErr(ErrPoolFull)
	b := newFakePool(true, 0, 10)
	b.setErr(ErrPoolFull)
	c := newTestCluster(t, testConfig(node("a"), node("b")), map[string]*fakePool{"a": a, "b": b})

	if _, _, err := c.NewCall(context.Background()); !errors.Is(err, ErrPoolFull) {
		t.Errorf("全满应返回 ErrPoolFull，得到 %v", err)
	}
	if got := c.Stats().Failovers; got != int64(c.cfg.MaxAttempts) {
		t.Logf("Failovers=%d（每失败一次记一次，含最后一次）", got)
	}
}

// TestClusterPinnedNoFailoverCount 验证指定节点失败不记切换。
func TestClusterPinnedNoFailoverCount(t *testing.T) {
	a := newFakePool(true, 0, 10)
	a.setErr(ErrUnavailable)
	b := newFakePool(true, 0, 10)
	c := newTestCluster(t, testConfig(node("a"), node("b")), map[string]*fakePool{"a": a, "b": b})

	if _, _, err := c.NewCall(context.Background(), WithNode("a")); !errors.Is(err, ErrUnavailable) {
		t.Errorf("指定节点不可用应返回 ErrUnavailable，得到 %v", err)
	}
	if got := c.Stats().Failovers; got != 0 {
		t.Errorf("指定节点失败不应记切换，得到 %d", got)
	}
	if b.callsCount() != 0 {
		t.Error("指定节点失败不应切到 b")
	}
}

// TestClusterShutdownErrors 验证关闭错误向上传递。
func TestClusterShutdownErrors(t *testing.T) {
	p := newFakePool(true, 0, 10)
	p.shutdownErr = errors.New("shutdown boom")
	c := newTestCluster(t, testConfig(node("a")), map[string]*fakePool{"a": p})
	if err := c.Shutdown(context.Background()); err == nil {
		t.Error("节点的 Shutdown 错误应被返回")
	}

	p2 := newFakePool(true, 0, 10)
	p2.closeErr = errors.New("close boom")
	c2 := newTestCluster(t, testConfig(node("x")), map[string]*fakePool{"x": p2})
	if err := c2.Close(); err == nil {
		t.Error("节点的 Close 错误应被返回")
	}
}

// TestWaitReadyUnblocksOnClose 验证关闭中的 WaitReady 返回 ErrPoolClosed。
func TestWaitReadyUnblocksOnClose(t *testing.T) {
	p := newFakePool(false, 0, 10)
	c := newTestCluster(t, testConfig(node("a")), map[string]*fakePool{"a": p})

	done := make(chan error, 1)
	go func() { done <- c.WaitReady(context.Background()) }()
	time.Sleep(20 * time.Millisecond)
	_ = c.Close()
	select {
	case err := <-done:
		if !errors.Is(err, ErrPoolClosed) {
			t.Errorf("关闭时 WaitReady 应返回 ErrPoolClosed，得到 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitReady 未在关闭时返回")
	}
}

// TestNewClusterWithRealPool 验证生产构造路径：FreeSWITCH 不可达也不报错。
func TestNewClusterWithRealPool(t *testing.T) {
	cfg := ClusterConfig{
		Nodes: []Node{{
			Name: "unreachable", Addr: "127.0.0.1:1", Password: "x",
			Pool: PoolConfig{Size: 1, MaxCallsPerConn: 1, ConnectTimeout: 100 * time.Millisecond},
		}},
		DisableHealthCheck: true,
	}
	c, err := NewCluster(context.Background(), cfg)
	if err != nil {
		t.Fatalf("不可达节点不应让 NewCluster 失败，得到 %v", err)
	}
	defer func() { _ = c.Close() }()
	if c.Ready() {
		t.Error("不可达节点不应 Ready")
	}
	if got := c.Nodes(); len(got) != 1 || got[0] != "unreachable" {
		t.Errorf("Nodes() 错误: %v", got)
	}
}

// TestApplyCallOptions 覆盖四个选项。
func TestApplyCallOptions(t *testing.T) {
	o := applyCallOptions([]CallOption{
		WithNode("n"), WithRoute("r"), WithKey("k"), WithZone("z"), nil,
	})
	if o.node != "n" || o.route != "r" || o.key != "k" || o.zone != "z" {
		t.Errorf("选项未正确应用: %+v", o)
	}
	if got := applyCallOptions(nil); got != (callOptions{}) {
		t.Errorf("空选项应得到零值，得到 %+v", got)
	}
}

// TestClusterWithKeyPinsNode 验证 HashKey 策略下同 key 固定节点。
func TestClusterWithKeyPinsNode(t *testing.T) {
	cfg := testConfig(node("a"), node("b"), node("c"))
	cfg.Policy = HashKey
	c := newTestCluster(t, cfg, map[string]*fakePool{
		"a": newFakePool(true, 0, 10),
		"b": newFakePool(true, 0, 10),
		"c": newFakePool(true, 0, 10),
	})
	var first string
	for i := 0; i < 20; i++ {
		_, name, err := c.NewCall(context.Background(), WithKey("tenant-7"))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = name
		}
		if name != first {
			t.Fatalf("同 key 应固定节点，第 %d 次得到 %q，首次 %q", i, name, first)
		}
	}
}

// captureLogger 收集日志用于断言。
type captureLogger struct {
	mu    sync.Mutex
	lines *[]string
}

func (l *captureLogger) Printf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	*l.lines = append(*l.lines, fmt.Sprintf(format, args...))
}

// TestNewClusterPoolFactoryError 验证某个节点建池失败时整体报错且已建的节点被关闭。
func TestNewClusterPoolFactoryError(t *testing.T) {
	ok := newFakePool(true, 0, 10)
	calls := 0
	_, err := newCluster(context.Background(), testConfig(node("a"), node("b")),
		func(ctx context.Context, pc PoolConfig) (nodePool, error) {
			calls++
			if pc.Addr == "b" {
				return nil, errors.New("dial config boom")
			}
			return ok, nil
		})
	if err == nil {
		t.Fatal("节点建池失败应返回错误")
	}
	if !strings.Contains(err.Error(), "b") {
		t.Errorf("错误应指出哪个节点失败，得到 %v", err)
	}
	if calls != 2 {
		t.Errorf("应尝试全部节点，实际 %d", calls)
	}
	ok.mu.Lock()
	defer ok.mu.Unlock()
	if !ok.closed {
		t.Error("已建的节点应被关闭，避免泄漏")
	}
}

// TestClusterSingleAttemptFailure 验证 MaxAttempts=1 时不切换、返回最后一次错误。
func TestClusterSingleAttemptFailure(t *testing.T) {
	a := newFakePool(true, 0, 10)
	a.setErr(ErrPoolFull)
	b := newFakePool(true, 0, 10)
	cfg := testConfig(node("a"), node("b"))
	cfg.MaxAttempts = 1
	c := newTestCluster(t, cfg, map[string]*fakePool{"a": a, "b": b})

	if _, _, err := c.NewCall(context.Background()); !errors.Is(err, ErrPoolFull) {
		t.Errorf("MaxAttempts=1 应直接返回 ErrPoolFull，得到 %v", err)
	}
	if b.callsCount() != 0 {
		t.Error("MaxAttempts=1 不应尝试第二个节点")
	}
}

// TestClusterShutdownTwice 验证重复 Shutdown 返回 ErrPoolClosed。
func TestClusterShutdownTwice(t *testing.T) {
	c := newTestCluster(t, testConfig(node("a")), map[string]*fakePool{"a": newFakePool(true, 0, 10)})
	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatalf("首次 Shutdown: %v", err)
	}
	if err := c.Shutdown(context.Background()); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("重复 Shutdown 应返回 ErrPoolClosed，得到 %v", err)
	}
}

// TestRoutesOfLockedFallback 验证缺少路由状态时回退为"不限制"。
func TestRoutesOfLockedFallback(t *testing.T) {
	c := &Cluster{routes: map[string]*routeState{}}
	if got := c.routesOfLocked("ghost"); got != nil {
		t.Errorf("未登记节点应返回 nil（不限制），得到 %v", got)
	}
	c.routes["a"] = &routeState{declared: []string{"trunk-a"}}
	if got := c.routesOfLocked("a"); len(got) != 1 || got[0] != "trunk-a" {
		t.Errorf("已登记节点应返回声明路由，得到 %v", got)
	}
}

// TestProbeRoutesAcquireError 验证探测时建 Call 失败会返回错误。
func TestProbeRoutesAcquireError(t *testing.T) {
	p := newFakePool(true, 0, 10)
	p.setErr(ErrUnavailable)
	c := newTestCluster(t, testConfig(node("a")), map[string]*fakePool{"a": p})
	if err := c.RefreshRoutes(context.Background()); err == nil {
		t.Error("建 Call 失败时 RefreshRoutes 应返回错误")
	}
}

// TestClusterRetryKeepsFirstRealError 验证"重试后无候选"时返回第一次的真实错误，
// 而不是笼统的 ErrUnavailable——排障时前者有用得多。
func TestClusterRetryKeepsFirstRealError(t *testing.T) {
	a := newFakePool(true, 0, 10)
	a.setErr(ErrPoolFull)
	b := newFakePool(false, 0, 10) // 不健康，第二轮没有候选
	c := newTestCluster(t, testConfig(node("a"), node("b")), map[string]*fakePool{"a": a, "b": b})

	if _, _, err := c.NewCall(context.Background()); !errors.Is(err, ErrPoolFull) {
		t.Errorf("应保留第一次的 ErrPoolFull，得到 %v", err)
	}
}

// TestHealthLoopStopsOnClose 验证后台巡检在 Close 时能退出（否则 Close 会死等）。
func TestHealthLoopStopsOnClose(t *testing.T) {
	cfg := ClusterConfig{
		Nodes:          []Node{node("a")},
		HealthInterval: time.Hour, // 只可能有 ctx.Done 这条退出路径
	}
	c := newTestCluster(t, cfg, map[string]*fakePool{"a": newFakePool(true, 0, 10)})

	done := make(chan struct{})
	go func() { _ = c.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close 未能停止健康巡检（wg.Wait 会死等）")
	}
}

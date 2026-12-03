package esl

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// cmdTransport 按命令返回不同结果，用来驱动真实的 Call.Originate 路径。
type cmdTransport struct {
	mu       sync.Mutex
	handle   func(cmd string) (*transport.RawResponse, error)
	cmds     []string
	ev       chan *transport.RawResponse
	closeOne sync.Once
}

func newCmdTransport(handle func(cmd string) (*transport.RawResponse, error)) *cmdTransport {
	return &cmdTransport{handle: handle, ev: make(chan *transport.RawResponse)}
}

func (t *cmdTransport) SendCommand(_ context.Context, cmd string) (*transport.RawResponse, error) {
	t.mu.Lock()
	t.cmds = append(t.cmds, cmd)
	handle := t.handle
	t.mu.Unlock()
	return handle(cmd)
}

func (t *cmdTransport) Events() <-chan *transport.RawResponse { return t.ev }
func (t *cmdTransport) Close() error                          { t.closeOne.Do(func() { close(t.ev) }); return nil }
func (t *cmdTransport) IsAlive() bool                         { return true }

func (t *cmdTransport) sent() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.cmds...)
}

func okResp(body string) *transport.RawResponse {
	return &transport.RawResponse{
		ContentType: "api/response",
		Headers:     map[string]string{"Content-Type": "api/response", "Reply-Text": "+OK"},
		Body:        body,
	}
}

const testUUID = "11111111-2222-3333-4444-555555555555"

// goodHandler 模拟一台正常的交换机：create_uuid 给 UUID，originate 回 +OK。
func goodHandler(cmd string) (*transport.RawResponse, error) {
	switch {
	case strings.HasPrefix(cmd, "api create_uuid"):
		return okResp(testUUID), nil
	case strings.Contains(cmd, "originate"):
		return okResp("+OK " + testUUID), nil
	default:
		return okResp("+OK"), nil
	}
}

// connErrHandler create_uuid 正常，但 originate 时连接断了。
func connErrHandler(cmd string) (*transport.RawResponse, error) {
	if strings.HasPrefix(cmd, "api create_uuid") {
		return okResp(testUUID), nil
	}
	return nil, transport.ErrNotConnected
}

// errHandler originate 返回业务失败（-ERR）。
func errHandler(cmd string) (*transport.RawResponse, error) {
	if strings.HasPrefix(cmd, "api create_uuid") {
		return okResp(testUUID), nil
	}
	return okResp("-ERR NO_ROUTE_DESTINATION"), nil
}

// slowHandler originate 不回包，直到 ctx 超时。
func slowHandler(cmd string) (*transport.RawResponse, error) {
	if strings.HasPrefix(cmd, "api create_uuid") {
		return okResp(testUUID), nil
	}
	return nil, context.DeadlineExceeded
}

func callFor(t *testing.T, tr *cmdTransport) *Call {
	t.Helper()
	conn := NewConn(tr)
	t.Cleanup(func() { _ = conn.Close() })
	return conn.NewCall(context.Background())
}

// TestClassifyOriginateErr 覆盖全部四类判定。
func TestClassifyOriginateErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want originateOutcome
	}{
		{"nil", nil, originateOK},
		{"uncertain", ErrCallUncertain, originateUnknown},
		{"deadline", context.DeadlineExceeded, originateUnknown},
		{"canceled", context.Canceled, originateUnknown},
		{"pool closed", ErrPoolClosed, originateTerminal},
		{"conn closed", ErrConnClosed, originateRetrySafe},
		{"not connected", transport.ErrNotConnected, originateRetrySafe},
		{"originate error", &OriginateError{Reason: "-ERR NO_ROUTE"}, originateTerminal},
		{"other", errors.New("nope"), originateTerminal},
	}
	for _, c := range cases {
		if got := classifyOriginateErr(c.err); got != c.want {
			t.Errorf("%s: 期望 %v，得到 %v", c.name, c.want, got)
		}
	}
}

// TestApplyRoute 验证"业务只给号码"的路由改写规则。
func TestApplyRoute(t *testing.T) {
	cases := []struct{ dest, route, want string }{
		{"13800138000", "trunk-a", "sofia/gateway/trunk-a/13800138000"},
		{"13800138000", "", "13800138000"},    // 无路由不改写
		{"user/1000", "trunk-a", "user/1000"}, // 已指定端点
		{"loopback/1234/public", "trunk-a", "loopback/1234/public"},
		{"sip:1000@host", "trunk-a", "sip:1000@host"},
		{"", "trunk-a", ""},
	}
	for _, c := range cases {
		if got := applyRoute(c.dest, c.route); got != c.want {
			t.Errorf("applyRoute(%q,%q) = %q，期望 %q", c.dest, c.route, got, c.want)
		}
	}
}

// TestRouteHelpers 验证三个构造器的输出格式。
func TestRouteHelpers(t *testing.T) {
	if got := RouteGateway("trunk-a", "13800138000"); got != "sofia/gateway/trunk-a/13800138000" {
		t.Errorf("RouteGateway = %q", got)
	}
	if got := RouteUser("1001"); got != "user/1001" {
		t.Errorf("RouteUser = %q", got)
	}
	if got := RouteLoopback("1234", "public"); got != "loopback/1234/public" {
		t.Errorf("RouteLoopback = %q", got)
	}
	if got := RouteLoopback("1234", ""); got != "loopback/1234" {
		t.Errorf("RouteLoopback 空 context = %q", got)
	}
}

// clusterWithTransports 构造一个双节点集群，每个节点的 Call 走各自的 transport。
func clusterWithTransports(t *testing.T, cfg ClusterConfig, trs map[string]*cmdTransport) *Cluster {
	t.Helper()
	pools := make(map[string]*fakePool, len(trs))
	for name, tr := range trs {
		p := newFakePool(true, 0, 100)
		p.call = callFor(t, tr)
		pools[name] = p
	}
	return newTestCluster(t, cfg, pools)
}

// TestClusterOriginateSuccess 验证正常路径：路由改写、节点名返回。
func TestClusterOriginateSuccess(t *testing.T) {
	tr := newCmdTransport(goodHandler)
	c := clusterWithTransports(t, testConfig(node("a", "trunk-a")), map[string]*cmdTransport{"a": tr})

	call, name, err := c.Originate(context.Background(), OriginateRequest{Destination: "13800138000"})
	if err != nil {
		t.Fatalf("Originate: %v", err)
	}
	if name != "a" {
		t.Errorf("应落在 a，得到 %q", name)
	}
	if call == nil {
		t.Fatal("返回的 Call 为空")
	}
	_ = call.Close()

	// 没有 RouteRules 时不改写，拨号串原样透传（改写由 TestClusterOriginateRouteFromRules 覆盖）
	for _, cmd := range tr.sent() {
		if strings.Contains(cmd, "originate") {
			if !strings.Contains(cmd, "13800138000") {
				t.Errorf("拨号串丢失: %s", cmd)
			}
			return
		}
	}
	t.Fatalf("没有发出 originate 命令，实际 %v", tr.sent())
}

// TestClusterOriginateRetriesBeforeReachingSwitch 验证连接类失败会换节点并计数。
func TestClusterOriginateRetriesBeforeReachingSwitch(t *testing.T) {
	a := newCmdTransport(connErrHandler)
	b := newCmdTransport(goodHandler)
	cfg := testConfig(node("a"), node("b"))
	cfg.MaxAttempts = 2
	c := clusterWithTransports(t, cfg, map[string]*cmdTransport{"a": a, "b": b})

	// RoundRobin 先选 a
	_, name, err := c.Originate(context.Background(), OriginateRequest{Destination: "user/1000"})
	if err != nil {
		t.Fatalf("应切换到 b 并成功，得到 %v", err)
	}
	if name != "b" {
		t.Errorf("应切换到 b，得到 %q", name)
	}
	if got := c.Stats().Failovers; got != 1 {
		t.Errorf("Failovers 应为 1，得到 %d", got)
	}
	if got := c.Stats().UncertainCalls; got != 0 {
		t.Errorf("连接类失败不应计入 uncertain，得到 %d", got)
	}
}

// TestClusterOriginateTerminalNoRetry 验证业务失败不换节点。
func TestClusterOriginateTerminalNoRetry(t *testing.T) {
	a := newCmdTransport(errHandler)
	b := newCmdTransport(goodHandler)
	cfg := testConfig(node("a"), node("b"))
	cfg.MaxAttempts = 2
	c := clusterWithTransports(t, cfg, map[string]*cmdTransport{"a": a, "b": b})

	_, _, err := c.Originate(context.Background(), OriginateRequest{Destination: "user/1000"})
	if err == nil {
		t.Fatal("应返回业务失败")
	}
	if !strings.Contains(err.Error(), "NO_ROUTE") {
		t.Errorf("应保留原始失败原因，得到 %v", err)
	}
	if got := c.Stats().Failovers; got != 0 {
		t.Errorf("业务失败不应切换节点，Failovers=%d", got)
	}
	if len(b.sent()) != 0 {
		t.Error("业务失败不应打到 b 节点")
	}
}

// TestClusterOriginateUncertainNoRetry 是"不双呼"的核心用例：
// 回应丢失时绝不重试，并计入 uncertain。
func TestClusterOriginateUncertainNoRetry(t *testing.T) {
	a := newCmdTransport(slowHandler)
	b := newCmdTransport(goodHandler)
	cfg := testConfig(node("a"), node("b"))
	cfg.MaxAttempts = 2
	c := clusterWithTransports(t, cfg, map[string]*cmdTransport{"a": a, "b": b})

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, _, err := c.Originate(ctx, OriginateRequest{Destination: "user/1000"})
	if !errors.Is(err, ErrCallUncertain) {
		t.Fatalf("应返回 ErrCallUncertain，得到 %v", err)
	}
	if got := c.Stats().UncertainCalls; got != 1 {
		t.Errorf("UncertainCalls 应为 1，得到 %d", got)
	}
	if got := c.Stats().Failovers; got != 0 {
		t.Errorf("结果未知不应记切换，得到 %d", got)
	}
	if len(b.sent()) != 0 {
		t.Error("结果未知时绝不能重试到另一个节点（会双呼）")
	}
}

// TestClusterOriginateExhausted 验证全部节点都失败时返回具体错误。
func TestClusterOriginateExhausted(t *testing.T) {
	a := newCmdTransport(connErrHandler)
	b := newCmdTransport(connErrHandler)
	cfg := testConfig(node("a"), node("b"))
	cfg.MaxAttempts = 2
	c := clusterWithTransports(t, cfg, map[string]*cmdTransport{"a": a, "b": b})

	_, _, err := c.Originate(context.Background(), OriginateRequest{Destination: "user/1000"})
	if !errors.Is(err, transport.ErrNotConnected) {
		t.Errorf("应返回最后一次的连接错误，得到 %v", err)
	}
	if got := c.Stats().Failovers; got != 2 {
		t.Errorf("两次失败应各记一次，得到 %d", got)
	}
}

// TestClusterOriginatePinnedNode 验证指定节点失败不切换。
func TestClusterOriginatePinnedNode(t *testing.T) {
	a := newCmdTransport(connErrHandler)
	b := newCmdTransport(goodHandler)
	c := clusterWithTransports(t, testConfig(node("a"), node("b")),
		map[string]*cmdTransport{"a": a, "b": b})

	_, _, err := c.Originate(context.Background(), OriginateRequest{Destination: "user/1000"}, WithNode("a"))
	if err == nil {
		t.Fatal("指定节点失败应返回错误")
	}
	if len(b.sent()) != 0 {
		t.Error("指定节点失败不应切换到 b")
	}
}

// TestClusterOriginateRouteFromRules 验证号段→路由的自动解析（业务零路由代码）。
func TestClusterOriginateRouteFromRules(t *testing.T) {
	tr := newCmdTransport(goodHandler)
	cfg := testConfig(node("a", "trunk-a"))
	cfg.RouteRules = []RouteRule{{Prefix: "138", Route: "trunk-a"}}
	c := clusterWithTransports(t, cfg, map[string]*cmdTransport{"a": tr})

	call, _, err := c.Originate(context.Background(), OriginateRequest{Destination: "13811234567"})
	if err != nil {
		t.Fatalf("Originate: %v", err)
	}
	_ = call.Close()
	for _, cmd := range tr.sent() {
		if strings.Contains(cmd, "originate") && !strings.Contains(cmd, "sofia/gateway/trunk-a/13811234567") {
			t.Errorf("号段应解析为 trunk-a 网关，实际: %s", cmd)
		}
	}
}

// TestClusterOriginateExplicitRouteWins 验证显式路由覆盖号段规则。
func TestClusterOriginateExplicitRouteWins(t *testing.T) {
	tr := newCmdTransport(goodHandler)
	cfg := testConfig(node("a", "trunk-b"))
	cfg.RouteRules = []RouteRule{{Prefix: "138", Route: "trunk-a"}} // 规则指向 trunk-a
	c := clusterWithTransports(t, cfg, map[string]*cmdTransport{"a": tr})

	// 节点只有 trunk-b；显式指定 trunk-b 才能过路由过滤
	call, _, err := c.Originate(context.Background(), OriginateRequest{Destination: "13811234567"},
		WithRoute("trunk-b"))
	if err != nil {
		t.Fatalf("Originate: %v", err)
	}
	_ = call.Close()
	for _, cmd := range tr.sent() {
		if strings.Contains(cmd, "originate") && !strings.Contains(cmd, "sofia/gateway/trunk-b/13811234567") {
			t.Errorf("显式路由应覆盖号段规则，实际: %s", cmd)
		}
	}
}

// TestClusterOriginateClosed 验证关闭后拒绝发起。
func TestClusterOriginateClosed(t *testing.T) {
	c := clusterWithTransports(t, testConfig(node("a")), map[string]*cmdTransport{"a": newCmdTransport(goodHandler)})
	_ = c.Close()
	if _, _, err := c.Originate(context.Background(), OriginateRequest{Destination: "user/1000"}); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("关闭后应返回 ErrPoolClosed，得到 %v", err)
	}
}

// TestClusterOriginateKeepsFirstRealError 验证重试后无候选时保留第一次的真实错误。
func TestClusterOriginateKeepsFirstRealError(t *testing.T) {
	a := newCmdTransport(connErrHandler)
	pa := newFakePool(true, 0, 100)
	pa.call = callFor(t, a)
	pb := newFakePool(false, 0, 100) // 不健康：第二轮没有候选

	cfg := testConfig(node("a"), node("b"))
	cfg.MaxAttempts = 2
	c := newTestCluster(t, cfg, map[string]*fakePool{"a": pa, "b": pb})

	_, _, err := c.Originate(context.Background(), OriginateRequest{Destination: "user/1000"})
	if !errors.Is(err, transport.ErrNotConnected) {
		t.Errorf("应保留第一次的连接错误，得到 %v", err)
	}
}

// TestClusterOriginateAcquireErrors 验证取连接失败时的两条拒绝路径。
func TestClusterOriginateAcquireErrors(t *testing.T) {
	// 指定节点取连接失败：直接返回，不切换
	a := newFakePool(true, 0, 10)
	a.setErr(ErrUnavailable)
	b := newFakePool(true, 0, 10)
	c := newTestCluster(t, testConfig(node("a"), node("b")), map[string]*fakePool{"a": a, "b": b})
	if _, _, err := c.Originate(context.Background(), OriginateRequest{Destination: "user/1"}, WithNode("a")); !errors.Is(err, ErrUnavailable) {
		t.Errorf("指定节点取连接失败应返回 ErrUnavailable，得到 %v", err)
	}
	if b.callsCount() != 0 {
		t.Error("指定节点失败不应切到 b")
	}

	// 不可重试的取连接错误：原样返回
	d := newFakePool(true, 0, 10)
	d.setErr(ErrPoolClosed)
	c2 := newTestCluster(t, testConfig(node("d")), map[string]*fakePool{"d": d})
	if _, _, err := c2.Originate(context.Background(), OriginateRequest{Destination: "user/1"}); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("不可重试错误应原样返回，得到 %v", err)
	}
}

// TestClusterNewCallAcquireError 验证 NewCall 侧同样的拒绝路径。
func TestClusterNewCallAcquireError(t *testing.T) {
	a := newFakePool(true, 0, 10)
	a.setErr(ErrPoolClosed)
	b := newFakePool(true, 0, 10)
	c := newTestCluster(t, testConfig(node("a"), node("b")), map[string]*fakePool{"a": a, "b": b})
	if _, _, err := c.NewCall(context.Background()); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("应原样返回 ErrPoolClosed，得到 %v", err)
	}
	if b.callsCount() != 0 {
		t.Error("不可重试错误不应切到 b")
	}
}

// TestClusterOriginateRouteUnavailable 验证路由无人声明时直接失败，不落到别的中继。
func TestClusterOriginateRouteUnavailable(t *testing.T) {
	a := newCmdTransport(goodHandler)
	c := clusterWithTransports(t, testConfig(node("a", "trunk-a")), map[string]*cmdTransport{"a": a})

	_, _, err := c.Originate(context.Background(), OriginateRequest{Destination: "13800138000"},
		WithRoute("trunk-z"))
	if !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("应返回 ErrRouteUnavailable，得到 %v", err)
	}
	if len(a.sent()) != 0 {
		t.Error("路由不可用时不应发出任何命令（打错运营商比失败更糟）")
	}
}

// TestClusterOriginateRetriesAcquireFailure 验证取连接失败（池满）时换节点后成功。
func TestClusterOriginateRetriesAcquireFailure(t *testing.T) {
	full := newFakePool(true, 0, 10)
	full.setErr(ErrPoolFull)
	good := newFakePool(true, 0, 100)
	good.call = callFor(t, newCmdTransport(goodHandler))

	cfg := testConfig(node("a"), node("b"))
	cfg.MaxAttempts = 2
	c := newTestCluster(t, cfg, map[string]*fakePool{"a": full, "b": good})

	call, name, err := c.Originate(context.Background(), OriginateRequest{Destination: "user/1000"})
	if err != nil {
		t.Fatalf("池满应切到 b 并成功，得到 %v", err)
	}
	if name != "b" {
		t.Errorf("应落在 b，得到 %q", name)
	}
	_ = call.Close()
	if got := c.Stats().Failovers; got != 1 {
		t.Errorf("Failovers 应为 1，得到 %d", got)
	}
}

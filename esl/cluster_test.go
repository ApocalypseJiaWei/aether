package esl

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// fakePool 是 nodePool 的测试替身：只暴露选路/健康/统计需要的行为。
type fakePool struct {
	mu          sync.Mutex
	ready       bool
	stats       PoolStats
	newErr      error
	call        *Call // 非空时 NewCall 返回它（用于探测路由）
	calls       int
	closed      bool
	shutdown    bool
	shutdownErr error
	closeErr    error
}

func newFakePool(ready bool, active int64, capacity int) *fakePool {
	return &fakePool{ready: ready, stats: PoolStats{CallsActive: active, MaxCalls: capacity}}
}

func (f *fakePool) NewCall(ctx context.Context) (*Call, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.newErr != nil {
		return nil, f.newErr
	}
	if f.call != nil {
		return f.call, nil
	}
	return &Call{}, nil
}

func (f *fakePool) WaitReady(ctx context.Context) error { return nil }

func (f *fakePool) Ready() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ready
}

func (f *fakePool) Stats() PoolStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats
}

func (f *fakePool) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return f.closeErr
}

func (f *fakePool) Shutdown(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.shutdown = true
	return f.shutdownErr
}

func (f *fakePool) setReady(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ready = v
}

func (f *fakePool) setErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.newErr = err
}

func (f *fakePool) callsCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// newTestCluster 构造一个用假池的 Cluster，池按节点名注入。
func newTestCluster(t *testing.T, cfg ClusterConfig, pools map[string]*fakePool) *Cluster {
	t.Helper()
	c, err := newCluster(context.Background(), cfg, func(ctx context.Context, pc PoolConfig) (nodePool, error) {
		for name, p := range pools {
			if pc.Addr == name {
				return p, nil
			}
		}
		return nil, errors.New("fake pool not found for addr " + pc.Addr)
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func testConfig(nodes ...Node) ClusterConfig {
	return ClusterConfig{Nodes: nodes, DisableHealthCheck: true} // 测试手动驱动健康检查
}

func node(name string, routes ...string) Node {
	return Node{Name: name, Addr: name, Password: "x", Routes: routes}
}

// TestNewClusterValidation 覆盖构造期校验与默认值。
func TestNewClusterValidation(t *testing.T) {
	if _, err := NewCluster(context.Background(), ClusterConfig{}); !errors.Is(err, errNoNodes) {
		t.Errorf("空节点列表应报 errNoNodes，得到 %v", err)
	}
	if _, err := NewCluster(context.Background(), ClusterConfig{Nodes: []Node{{Addr: "a"}}}); err == nil {
		t.Error("缺 Name 应报错")
	}
	if _, err := NewCluster(context.Background(), ClusterConfig{Nodes: []Node{{Name: "a"}}}); err == nil {
		t.Error("缺 Addr 应报错")
	}
	if _, err := NewCluster(context.Background(), ClusterConfig{
		Nodes: []Node{node("a"), node("a")},
	}); err == nil {
		t.Error("重复 Name 应报错")
	}
	if _, err := NewCluster(context.Background(), ClusterConfig{
		Nodes:  []Node{node("a")},
		Policy: Policy("bogus"),
	}); err == nil {
		t.Error("非法策略应报错")
	}
}

// TestClusterDefaults 验证默认值落到配置里。
func TestClusterDefaults(t *testing.T) {
	c := newTestCluster(t, testConfig(node("a"), node("b")), map[string]*fakePool{
		"a": newFakePool(true, 0, 10),
		"b": newFakePool(true, 0, 10),
	})
	if c.cfg.Policy != RoundRobin {
		t.Errorf("默认策略应为 RoundRobin，得到 %q", c.cfg.Policy)
	}
	if c.cfg.MaxAttempts != defaultClusterAttempts {
		t.Errorf("默认 MaxAttempts 应为 %d，得到 %d", defaultClusterAttempts, c.cfg.MaxAttempts)
	}
	if c.cfg.UnhealthyAfter != defaultUnhealthyAfter {
		t.Errorf("默认 UnhealthyAfter 应为 %d，得到 %d", defaultUnhealthyAfter, c.cfg.UnhealthyAfter)
	}
	if got := c.Nodes(); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Errorf("Nodes() 应保持声明顺序，得到 %v", got)
	}
}

// TestClusterNewCallRoundRobin 验证跨节点轮询与返回的节点名。
func TestClusterNewCallRoundRobin(t *testing.T) {
	pools := map[string]*fakePool{
		"a": newFakePool(true, 0, 100),
		"b": newFakePool(true, 0, 100),
	}
	c := newTestCluster(t, testConfig(node("a"), node("b")), pools)

	counts := map[string]int{}
	for i := 0; i < 100; i++ {
		call, name, err := c.NewCall(context.Background())
		if err != nil {
			t.Fatalf("NewCall: %v", err)
		}
		if call == nil {
			t.Fatal("NewCall 返回 nil call")
		}
		counts[name]++
	}
	if counts["a"] != 50 || counts["b"] != 50 {
		t.Errorf("轮询应各 50 次，实际 %v", counts)
	}
}

// TestClusterNewCallRouteFilter 验证路由过滤：只能落在有该路由的节点。
func TestClusterNewCallRouteFilter(t *testing.T) {
	pools := map[string]*fakePool{
		"a": newFakePool(true, 0, 100),
		"b": newFakePool(true, 0, 100),
	}
	c := newTestCluster(t, testConfig(node("a", "trunk-a"), node("b", "trunk-b")), pools)

	for i := 0; i < 10; i++ {
		_, name, err := c.NewCall(context.Background(), WithRoute("trunk-a"))
		if err != nil {
			t.Fatalf("NewCall: %v", err)
		}
		if name != "a" {
			t.Fatalf("trunk-a 只能落在 a，实际 %s", name)
		}
	}

	// 没有节点声明该路由 → ErrRouteUnavailable，且不能落到 b
	if _, _, err := c.NewCall(context.Background(), WithRoute("trunk-z")); !errors.Is(err, ErrRouteUnavailable) {
		t.Errorf("未知路由应返回 ErrRouteUnavailable，得到 %v", err)
	}
	if pools["b"].callsCount() != 0 {
		t.Errorf("未知路由不应落到 b，实际 Call 了 %d 次", pools["b"].callsCount())
	}
}

// TestClusterWithNodePinned 验证 WithNode：不可用时不切换，直接失败。
func TestClusterWithNodePinned(t *testing.T) {
	pools := map[string]*fakePool{
		"a": newFakePool(true, 0, 10),
		"b": newFakePool(true, 0, 10),
	}
	c := newTestCluster(t, testConfig(node("a"), node("b")), pools)

	_, name, err := c.NewCall(context.Background(), WithNode("b"))
	if err != nil || name != "b" {
		t.Fatalf("指定 b 应落在 b，得到 %q err=%v", name, err)
	}

	// 指定节点满载 → 直接 ErrUnavailable，不得落到 a
	pools["b"].mu.Lock()
	pools["b"].stats.CallsActive = 10
	pools["b"].mu.Unlock()
	before := pools["a"].callsCount()
	if _, _, err := c.NewCall(context.Background(), WithNode("b")); !errors.Is(err, ErrUnavailable) {
		t.Errorf("指定节点满应返回 ErrUnavailable，得到 %v", err)
	}
	if pools["a"].callsCount() != before {
		t.Error("指定节点失败时不得切换到其它节点")
	}

	if _, _, err := c.NewCall(context.Background(), WithNode("nope")); err == nil {
		t.Error("不存在的节点名应报错")
	}
}

// TestClusterFailoverBeforeCommand 验证"命令未发出"的失败会换节点并计数。
func TestClusterFailoverBeforeCommand(t *testing.T) {
	full := newFakePool(true, 0, 10)
	full.setErr(ErrPoolFull)
	ok := newFakePool(true, 0, 10)
	c := newTestCluster(t, testConfig(node("a"), node("b")), map[string]*fakePool{"a": full, "b": ok})

	_, name, err := c.NewCall(context.Background())
	if err != nil {
		t.Fatalf("一个节点满时应切换成功，得到 %v", err)
	}
	if name != "b" {
		t.Errorf("应切换到 b，实际 %s", name)
	}
	if got := c.Stats().Failovers; got != 1 {
		t.Errorf("Failovers 应为 1，得到 %d", got)
	}
}

// TestClusterNoFailoverOnOtherErrors 验证非"未发出"类错误不换节点。
func TestClusterNoFailoverOnOtherErrors(t *testing.T) {
	a := newFakePool(true, 0, 10)
	a.setErr(ErrPoolClosed) // 关闭态不属于可重试，换节点也没意义
	b := newFakePool(true, 0, 10)
	c := newTestCluster(t, testConfig(node("a"), node("b")), map[string]*fakePool{"a": a, "b": b})

	if _, _, err := c.NewCall(context.Background()); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("应原样返回 ErrPoolClosed，得到 %v", err)
	}
	if b.callsCount() != 0 {
		t.Error("不可重试的错误不应切到 b")
	}
	if got := c.Stats().Failovers; got != 0 {
		t.Errorf("不应记录切换，实际 %d", got)
	}
}

// TestClusterHealthPullsAndRecovers 验证连续不健康后摘除、恢复后回归。
func TestClusterHealthPullsAndRecovers(t *testing.T) {
	sick := newFakePool(true, 0, 10)
	healthy := newFakePool(true, 0, 10)
	cfg := testConfig(node("sick"), node("healthy"))
	cfg.UnhealthyAfter = 2
	c := newTestCluster(t, cfg, map[string]*fakePool{"sick": sick, "healthy": healthy})

	sick.setReady(false)
	c.checkHealth() // 1 次：还没到阈值
	if st := c.Stats(); st.ReadyNodes != 1 {
		t.Errorf("第 1 次不健康后仍有 2 个节点可用希望：ReadyNodes=%d", st.ReadyNodes)
	}
	c.checkHealth() // 2 次：摘除
	if st := c.Stats(); st.ReadyNodes != 1 {
		t.Errorf("摘除后 ReadyNodes 应为 1，得到 %d", st.ReadyNodes)
	}
	// 摘除后选路不再落到 sick
	for i := 0; i < 20; i++ {
		_, name, err := c.NewCall(context.Background())
		if err != nil {
			t.Fatalf("NewCall: %v", err)
		}
		if name == "sick" {
			t.Fatal("已摘除的节点仍被选中")
		}
	}

	sick.setReady(true)
	c.checkHealth()
	if st := c.Stats(); st.ReadyNodes != 2 {
		t.Errorf("恢复后 ReadyNodes 应为 2，得到 %d", st.ReadyNodes)
	}
}

// TestClusterStatsAggregation 验证汇总口径。
func TestClusterStatsAggregation(t *testing.T) {
	a := newFakePool(true, 7, 100)
	b := newFakePool(false, 3, 50)
	c := newTestCluster(t, testConfig(node("a"), node("b")), map[string]*fakePool{"a": a, "b": b})

	st := c.Stats()
	if st.TotalNodes != 2 || st.ReadyNodes != 1 || !st.Ready {
		t.Errorf("节点计数错误: %+v", st)
	}
	if st.CallsActive != 10 {
		t.Errorf("CallsActive 应为 10，得到 %d", st.CallsActive)
	}
	if st.Capacity != 150 {
		t.Errorf("Capacity 应为 150，得到 %d", st.Capacity)
	}
	if _, ok := st.Nodes["a"]; !ok {
		t.Error("Stats().Nodes 应含每个节点")
	}
}

// TestClusterWaitReady 验证等待就绪与超时。
func TestClusterWaitReady(t *testing.T) {
	dead := newFakePool(false, 0, 10)
	c := newTestCluster(t, testConfig(node("a")), map[string]*fakePool{"a": dead})

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	if err := c.WaitReady(ctx); err == nil {
		t.Error("无就绪节点时应返回超时错误")
	}

	dead.setReady(true)
	if err := c.WaitReady(context.Background()); err != nil {
		t.Errorf("节点就绪后 WaitReady 应立即返回，得到 %v", err)
	}
}

// TestClusterCloseIdempotentAndShutdown 验证关闭语义。
func TestClusterCloseIdempotentAndShutdown(t *testing.T) {
	p := newFakePool(true, 0, 10)
	c := newTestCluster(t, testConfig(node("a")), map[string]*fakePool{"a": p})

	if err := c.Close(); err != nil {
		t.Fatalf("首次 Close: %v", err)
	}
	if err := c.Close(); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("重复 Close 应返回 ErrPoolClosed，得到 %v", err)
	}
	if _, _, err := c.NewCall(context.Background()); !errors.Is(err, ErrPoolClosed) {
		t.Errorf("关闭后 NewCall 应返回 ErrPoolClosed，得到 %v", err)
	}
	if c.Ready() {
		t.Error("关闭后 Ready 应为 false")
	}

	p2 := newFakePool(true, 0, 10)
	c2 := newTestCluster(t, testConfig(node("x")), map[string]*fakePool{"x": p2})
	if err := c2.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	p2.mu.Lock()
	defer p2.mu.Unlock()
	if !p2.shutdown {
		t.Error("Shutdown 应调用节点的 Shutdown")
	}
}

// TestParseGateways 验证 `api sofia status` 文本解析。
func TestParseGateways(t *testing.T) {
	out := `                     Name	   Type	                                      Data	State
=================================================================================================
            external-ipv6	profile	                  sip:mod_sofia@[::1]:5080	RUNNING (0)
                 internal	profile	          sip:mod_sofia@10.0.0.11:5060	RUNNING (4)
               trunk-main	gateway	               sip:gw@1.2.3.4:5060	REGED
               trunk-backup	gateway	               sip:gw@5.6.7.8:5060	NOREG
`
	got := parseGateways(out)
	want := []string{"trunk-backup", "trunk-main"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("解析结果应为 %v，得到 %v", want, got)
	}

	if got := parseGateways("Invalid Gateway!"); len(got) != 0 {
		t.Errorf("非表格输出应返回空，得到 %v", got)
	}
}

// TestSameStrings 验证无序列比较。
func TestSameStrings(t *testing.T) {
	if !sameStrings([]string{"b", "a"}, []string{"a", "b"}) {
		t.Error("同集合不同顺序应相等")
	}
	if sameStrings([]string{"a"}, []string{"a", "b"}) || sameStrings(nil, []string{"a"}) {
		t.Error("长度不同应不相等")
	}
	if sameStrings([]string{"a"}, []string{"b"}) {
		t.Error("内容不同应不相等")
	}
}

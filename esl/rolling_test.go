package esl

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
)

// versionedPool 是可注入 FS 版本与就绪状态的假池。
type versionedPool struct {
	mu      sync.Mutex
	version string
	ready   bool
	calls   int
	conn    *Conn // 真实 Conn（基于假 transport），让 Call 能正常 Bind/Close
}

func newVersionedPool(version string) *versionedPool {
	conn := NewConn(newCmdTransport(goodHandler))
	return &versionedPool{version: version, ready: true, conn: conn}
}

func (p *versionedPool) NewCall(ctx context.Context) (*Call, error) {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	return p.conn.NewCall(ctx), nil
}
func (p *versionedPool) WaitReady(ctx context.Context) error { return nil }
func (p *versionedPool) Ready() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ready
}

// setReady 让测试安全地翻转就绪状态（健康巡检会并发读取）。
func (p *versionedPool) setReady(v bool) {
	p.mu.Lock()
	p.ready = v
	p.mu.Unlock()
}
func (p *versionedPool) Stats() PoolStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return PoolStats{Ready: p.ready, FSVersion: p.version, MaxCalls: 100}
}
func (p *versionedPool) Close() error                       { return nil }
func (p *versionedPool) Shutdown(ctx context.Context) error { return nil }

// TestParseVersionParts 覆盖版本串解析（含 FreeSWITCH 完整版本串）。
func TestParseVersionParts(t *testing.T) {
	cases := []struct {
		in   string
		want [3]int
		ok   bool
	}{
		{"1.11.1", [3]int{1, 11, 1}, true},
		{"1.12", [3]int{1, 12, 0}, true},
		{"2.0.0", [3]int{2, 0, 0}, true},
		{"1.11.1-release+git~20260526T204126Z~c2c59645f6~64bit", [3]int{1, 11, 1}, true},
		{"", [3]int{}, false},
		{"abc", [3]int{}, false},
	}
	for _, c := range cases {
		got, ok := parseVersionParts(c.in)
		if ok != c.ok || got != c.want {
			t.Errorf("parseVersionParts(%q) = %v,%v 期望 %v,%v", c.in, got, ok, c.want, c.ok)
		}
	}
}

// TestCompareFSVersion 覆盖比较语义：未知版本视为更旧。
func TestCompareFSVersion(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"1.12.0", "1.11.1", 1},
		{"1.11.1", "1.12.0", -1},
		{"1.12.0", "1.12", 0},
		{"1.11.1-release+git", "1.11.1", 0},
		{"", "1.11.1", -1},        // 未知版本视为太旧
		{"1.10.12", "1.11.1", -1}, // 数字比较而非字典序
		{"1.9.0", "1.10.0", -1},   // 1.9 < 1.10
	}
	for _, c := range cases {
		if got := compareFSVersion(c.a, c.b); got != c.want {
			t.Errorf("compareFSVersion(%q,%q) = %d 期望 %d", c.a, c.b, got, c.want)
		}
	}
}

// newMixedCluster 建一个"旧节点 + 新节点"的集群，模拟滚动升级中的状态。
func newMixedCluster(t *testing.T) (*Cluster, *versionedPool, *versionedPool) {
	t.Helper()
	oldPool := newVersionedPool("1.11.1")
	newPool := newVersionedPool("1.12.0")
	c, err := newCluster(context.Background(), ClusterConfig{
		Policy:             RoundRobin,
		DisableHealthCheck: true,
		Nodes: []Node{
			{Name: "fs-old", Addr: "fs-old", Routes: []string{"trunk-a"}},
			{Name: "fs-new", Addr: "fs-new", Routes: []string{"trunk-a"}},
		},
	}, func(ctx context.Context, pc PoolConfig) (nodePool, error) {
		switch pc.Addr {
		case "fs-old":
			return oldPool, nil
		case "fs-new":
			return newPool, nil
		}
		return nil, errors.New("no fake pool for " + pc.Addr)
	})
	if err != nil {
		t.Fatalf("newCluster: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, oldPool, newPool
}

// TestMinFSVersionPicksUpgradedNode 验证滚动升级期间可以只把呼叫派给新节点。
func TestMinFSVersionPicksUpgradedNode(t *testing.T) {
	c, oldPool, newPool := newMixedCluster(t)

	for i := 0; i < 4; i++ {
		if _, node, err := c.NewCall(context.Background(), WithRoute("trunk-a"), WithMinFSVersion("1.12.0")); err != nil {
			t.Fatalf("NewCall: %v", err)
		} else if node != "fs-new" {
			t.Fatalf("第 %d 次派到 %s，期望 fs-new", i, node)
		}
	}
	if oldPool.calls != 0 {
		t.Errorf("旧版本节点不应收到呼叫，实际 %d", oldPool.calls)
	}
	if newPool.calls != 4 {
		t.Errorf("新版本节点应收到 4 通，实际 %d", newPool.calls)
	}
}

// TestMinFSVersionExcludesUnknown 验证版本未知的节点在设约束时被排除。
func TestMinFSVersionExcludesUnknown(t *testing.T) {
	unknown := newVersionedPool("") // 探测失败
	newPool := newVersionedPool("1.12.0")
	c, err := newCluster(context.Background(), ClusterConfig{
		Policy:             RoundRobin,
		DisableHealthCheck: true,
		Nodes: []Node{
			{Name: "fs-unknown", Addr: "fs-unknown", Routes: []string{"trunk-a"}},
			{Name: "fs-new", Addr: "fs-new", Routes: []string{"trunk-a"}},
		},
	}, func(ctx context.Context, pc PoolConfig) (nodePool, error) {
		switch pc.Addr {
		case "fs-unknown":
			return unknown, nil
		case "fs-new":
			return newPool, nil
		}
		return nil, errors.New("no fake pool for " + pc.Addr)
	})
	if err != nil {
		t.Fatalf("newCluster: %v", err)
	}
	defer c.Close()

	node, err := func() (string, error) {
		_, n, e := c.NewCall(context.Background(), WithRoute("trunk-a"), WithMinFSVersion("1.12.0"))
		return n, e
	}()
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	if node != "fs-new" {
		t.Errorf("版本未知的节点应被排除，实际派到 %s", node)
	}
}

// TestMinFSVersionUnavailable 验证没有满足版本的节点时返回明确错误。
func TestMinFSVersionUnavailable(t *testing.T) {
	c, _, _ := newMixedCluster(t)
	_, _, err := c.NewCall(context.Background(), WithRoute("trunk-a"), WithMinFSVersion("2.0.0"))
	if !errors.Is(err, ErrVersionUnavailable) {
		t.Fatalf("期望 ErrVersionUnavailable，得到 %v", err)
	}
	// 路由不存在时应仍报 ErrRouteUnavailable（错误语义可区分）
	_, _, err = c.NewCall(context.Background(), WithRoute("trunk-zzz"), WithMinFSVersion("2.0.0"))
	if !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("期望 ErrRouteUnavailable，得到 %v", err)
	}
}

// TestDrainExcludesFromPlacement 验证排水节点不再接收新呼叫，但仍算健康。
func TestDrainExcludesFromPlacement(t *testing.T) {
	c, oldPool, _ := newMixedCluster(t)

	if err := c.Drain("fs-old", true); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, node, err := c.NewCall(context.Background(), WithRoute("trunk-a")); err != nil {
			t.Fatalf("NewCall: %v", err)
		} else if node != "fs-new" {
			t.Fatalf("排水节点不应再派单，实际派到 %s", node)
		}
	}
	if oldPool.calls != 0 {
		t.Errorf("排水节点收到 %d 通", oldPool.calls)
	}
	if !c.Ready() {
		t.Error("排水不应让集群不可用")
	}
	if err := c.Drain("fs-unknown", true); err == nil {
		t.Error("未知节点应报错")
	}
}

// TestNodesInfoReportsVersions 验证 NodesInfo 暴露每节点版本与排水状态，
// 这是判断"滚动升级是否完成"的依据。
func TestNodesInfoReportsVersions(t *testing.T) {
	c, _, _ := newMixedCluster(t)
	_ = c.Drain("fs-old", true)

	infos := c.NodesInfo()
	if len(infos) != 2 {
		t.Fatalf("NodesInfo 长度 %d", len(infos))
	}
	byName := map[string]NodeInfo{}
	for _, i := range infos {
		byName[i.Name] = i
	}
	if byName["fs-old"].FSVersion != "1.11.1" || !byName["fs-old"].Draining {
		t.Errorf("fs-old: %+v", byName["fs-old"])
	}
	if byName["fs-new"].FSVersion != "1.12.0" || byName["fs-new"].Draining {
		t.Errorf("fs-new: %+v", byName["fs-new"])
	}

	// 升级完成后应能一眼看出所有节点版本一致
	_ = c.Drain("fs-old", false)
	allNew := true
	for _, i := range c.NodesInfo() {
		if compareFSVersion(i.FSVersion, "1.12.0") < 0 {
			allNew = false
		}
	}
	if allNew {
		t.Log("当前仍有旧版本节点（预期，测试里 oldPool 版本固定为 1.11.1）")
	}
}

// TestAllDrainingSemantics 是 B1 的回归用例：
// 全部节点排水时 Ready() 必须为 false（看板不能显示"Ready 但呼叫全失败"），
// Healthy() 仍为 true（交换机是活的，只是不接单），且错误必须是 ErrAllNodesDraining
// ——而不是把"排水"说成"不可用"。
func TestAllDrainingSemantics(t *testing.T) {
	c, _, _ := newMixedCluster(t)

	if err := c.Drain("fs-old", true); err != nil {
		t.Fatal(err)
	}
	// 只排水一个：仍可接单
	if !c.Ready() {
		t.Error("只排水一个节点时 Ready 应为 true")
	}
	if !c.Healthy() {
		t.Error("Healthy 应为 true")
	}

	if err := c.Drain("fs-new", true); err != nil {
		t.Fatal(err)
	}

	if c.Ready() {
		t.Error("全部排水后 Ready 应为 false")
	}
	if !c.Healthy() {
		t.Error("全部排水后 Healthy 仍应为 true（交换机是活的）")
	}

	_, _, err := c.NewCall(context.Background(), WithRoute("trunk-a"))
	if !errors.Is(err, ErrAllNodesDraining) {
		t.Fatalf("期望 ErrAllNodesDraining，得到 %v", err)
	}
	// 错误信息应说明这是排水（可恢复），而不是"不可用"（故障）
	if !strings.Contains(err.Error(), "draining") {
		t.Errorf("错误信息应提到 draining: %v", err)
	}

	// 放回一个节点即恢复
	if err := c.Drain("fs-old", false); err != nil {
		t.Fatal(err)
	}
	if !c.Ready() {
		t.Error("放回节点后 Ready 应恢复")
	}
	if _, _, err := c.NewCall(context.Background(), WithRoute("trunk-a")); err != nil {
		t.Errorf("放回后应能接单: %v", err)
	}
}

// TestDrainingVsUnavailableErrors 确认排水与故障是两种可区分的错误。
func TestDrainingVsUnavailableErrors(t *testing.T) {
	c, oldPool, newPool := newMixedCluster(t)
	_ = c.Drain("fs-old", true)
	_ = c.Drain("fs-new", true)

	_, _, drainingErr := c.NewCall(context.Background(), WithRoute("trunk-a"))
	if !errors.Is(drainingErr, ErrAllNodesDraining) {
		t.Fatalf("全部排水: %v", drainingErr)
	}

	// 撤销排水、让池子不健康 → 应回到"不可用"语义
	_ = c.Drain("fs-old", false)
	_ = c.Drain("fs-new", false)
	oldPool.setReady(false)
	newPool.setReady(false)

	_, _, unavailableErr := c.NewCall(context.Background(), WithRoute("trunk-a"))
	if !errors.Is(unavailableErr, ErrRouteUnavailable) {
		t.Fatalf("节点不健康: %v", unavailableErr)
	}
	if errors.Is(unavailableErr, ErrAllNodesDraining) {
		t.Error("故障不应被报成排水")
	}
}

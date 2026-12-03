package esl

import (
	"errors"
	"testing"
)

// mkNode 构造一个测试节点；active/cap 决定是否有余量。
func mkNode(name string, routes []string, ready bool, active int64, capacity int) nodeView {
	return nodeView{name: name, routes: routes, ready: ready, active: active, cap: capacity}
}

// TestResolveRoute 覆盖号段 → 路由的最长前缀匹配。
func TestResolveRoute(t *testing.T) {
	rules := []RouteRule{
		{Prefix: "138", Route: "trunk-a"},
		{Prefix: "1380", Route: "trunk-a2"},
		{Prefix: "139", Route: "trunk-b"},
		{Prefix: "", Route: "bogus"},    // 空前缀是配置错误，必须忽略
		{Prefix: "0086", Route: ""},     // 空路由同样忽略
		{Prefix: "10086", Route: "ivr"}, // 短号码
	}

	cases := []struct {
		dest string
		want string
	}{
		{"13811234567", "trunk-a"},  // 只命中 138（不是 1380 开头）
		{"13801234567", "trunk-a2"}, // 1380 更长，优先
		{"13912345678", "trunk-b"},  // 139
		{"10086", "ivr"},            // 短号码精确匹配
		{"8613800138000", ""},       // 无匹配 → 不限制路由
		{"", ""},                    // 空号码不炸
	}
	for _, c := range cases {
		if got := resolveRoute(rules, c.dest); got != c.want {
			t.Errorf("resolveRoute(%q) = %q, 期望 %q", c.dest, got, c.want)
		}
	}

	if got := resolveRoute(nil, "13800138000"); got != "" {
		t.Errorf("无规则时应返回空路由，得到 %q", got)
	}
}

// TestChoosePlacementFiltering 验证过滤：不可用/满载节点永不被选中。
func TestChoosePlacementFiltering(t *testing.T) {
	nodes := []nodeView{
		mkNode("down", nil, false, 0, 10),
		mkNode("full", nil, true, 10, 10),
		mkNode("ok", nil, true, 0, 10),
	}
	seen := map[string]int{}
	cursor := uint64(0)
	for i := 0; i < 200; i++ {
		idx, next, err := choosePlacement(RoundRobin, nodes, "", "", cursor)
		if err != nil {
			t.Fatalf("第 %d 次选择失败: %v", i, err)
		}
		seen[nodes[idx].name]++
		cursor = next
	}
	if seen["down"] != 0 || seen["full"] != 0 {
		t.Errorf("不可用节点被选中: %v", seen)
	}
	if seen["ok"] != 200 {
		t.Errorf("唯一可用节点应被选中 200 次，实际 %d", seen["ok"])
	}
}

// TestChoosePlacementUnavailable 全部不可用时返回 ErrUnavailable。
func TestChoosePlacementUnavailable(t *testing.T) {
	nodes := []nodeView{
		mkNode("a", nil, false, 0, 10),
		mkNode("b", nil, true, 10, 10),
	}
	if _, _, err := choosePlacement(RoundRobin, nodes, "", "", 0); !errors.Is(err, ErrUnavailable) {
		t.Errorf("期望 ErrUnavailable，得到 %v", err)
	}
	if _, _, err := choosePlacement(RoundRobin, nil, "", "", 0); !errors.Is(err, ErrUnavailable) {
		t.Errorf("空节点列表应返回 ErrUnavailable，得到 %v", err)
	}
}

// TestChoosePlacementRoundRobinFair 验证轮询公平性。
func TestChoosePlacementRoundRobinFair(t *testing.T) {
	nodes := []nodeView{
		mkNode("a", nil, true, 0, 100),
		mkNode("b", nil, true, 0, 100),
		mkNode("c", nil, true, 0, 100),
	}
	counts := map[string]int{}
	cursor := uint64(0)
	const n = 300
	for i := 0; i < n; i++ {
		idx, next, err := choosePlacement(RoundRobin, nodes, "", "", cursor)
		if err != nil {
			t.Fatal(err)
		}
		counts[nodes[idx].name]++
		cursor = next
	}
	for _, name := range []string{"a", "b", "c"} {
		if counts[name] != n/3 {
			t.Errorf("节点 %s 被选中 %d 次，期望 %d（分布不均说明游标取模有问题）",
				name, counts[name], n/3)
		}
	}
}

// TestChoosePlacementSkipsDownWithoutStarvation 节点下线后不再被选中，且不空转。
func TestChoosePlacementSkipsDownWithoutStarvation(t *testing.T) {
	nodes := []nodeView{
		mkNode("a", nil, true, 0, 100),
		mkNode("b", nil, false, 0, 100), // 下线
		mkNode("c", nil, true, 0, 100),
	}
	counts := map[string]int{}
	cursor := uint64(0)
	for i := 0; i < 100; i++ {
		idx, next, err := choosePlacement(RoundRobin, nodes, "", "", cursor)
		if err != nil {
			t.Fatal(err)
		}
		counts[nodes[idx].name]++
		cursor = next
	}
	if counts["b"] != 0 {
		t.Errorf("下线节点被选中 %d 次", counts["b"])
	}
	// 两个可用节点各 50 次；若游标按"节点总数"取模会退化
	if counts["a"] != 50 || counts["c"] != 50 {
		t.Errorf("分布应为 a=50 c=50，实际 %v", counts)
	}
}

// TestChoosePlacementLeastActive 验证水位最低优先，平手时轮询。
func TestChoosePlacementLeastActive(t *testing.T) {
	nodes := []nodeView{
		mkNode("busy", nil, true, 8, 10), // 0.8
		mkNode("idle", nil, true, 1, 10), // 0.1
		mkNode("mid", nil, true, 5, 10),  // 0.5
	}
	idx, _, err := choosePlacement(LeastActive, nodes, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if nodes[idx].name != "idle" {
		t.Errorf("期望选中 idle，实际 %s", nodes[idx].name)
	}

	// 三个节点水位相同时应均匀分布（平手退化为轮询）
	same := []nodeView{
		mkNode("a", nil, true, 5, 10),
		mkNode("b", nil, true, 5, 10),
		mkNode("c", nil, true, 5, 10),
	}
	counts := map[string]int{}
	cursor := uint64(0)
	for i := 0; i < 300; i++ {
		i2, next, err := choosePlacement(LeastActive, same, "", "", cursor)
		if err != nil {
			t.Fatal(err)
		}
		counts[same[i2].name]++
		cursor = next
	}
	if counts["a"] != 100 || counts["b"] != 100 || counts["c"] != 100 {
		t.Errorf("平手时应均匀分布，实际 %v", counts)
	}
}

// TestChoosePlacementHashKey 验证同一 key 固定节点、不同 key 分散、空 key 退化。
func TestChoosePlacementHashKey(t *testing.T) {
	nodes := []nodeView{
		mkNode("a", nil, true, 0, 100),
		mkNode("b", nil, true, 0, 100),
		mkNode("c", nil, true, 0, 100),
	}

	first, _, err := choosePlacement(HashKey, nodes, "", "tenant-42", 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		idx, _, err := choosePlacement(HashKey, nodes, "", "tenant-42", uint64(i))
		if err != nil {
			t.Fatal(err)
		}
		if idx != first {
			t.Fatalf("同一 key 应固定节点：第 %d 次得到 %s，首次是 %s",
				i, nodes[idx].name, nodes[first].name)
		}
	}

	// 不同 key 应覆盖多个节点
	spread := map[int]bool{}
	for i := 0; i < 60; i++ {
		idx, _, _ := choosePlacement(HashKey, nodes, "", string(rune('a'+i)), 0)
		spread[idx] = true
	}
	if len(spread) < 2 {
		t.Errorf("不同 key 应分散到多个节点，实际只用了 %d 个", len(spread))
	}

	// 空 key 退化为轮询
	counts := map[string]int{}
	cursor := uint64(0)
	for i := 0; i < 30; i++ {
		idx, next, _ := choosePlacement(HashKey, nodes, "", "", cursor)
		counts[nodes[idx].name]++
		cursor = next
	}
	if counts["a"] != 10 || counts["b"] != 10 || counts["c"] != 10 {
		t.Errorf("空 key 应退化为轮询，实际 %v", counts)
	}
}

// TestChoosePlacementPriority 验证主备顺序与回切。
func TestChoosePlacementPriority(t *testing.T) {
	primary := mkNode("primary", nil, true, 0, 100)
	standby := mkNode("standby", nil, true, 0, 100)
	nodes := []nodeView{primary, standby}

	idx, _, err := choosePlacement(Priority, nodes, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if nodes[idx].name != "primary" {
		t.Errorf("主节点可用时应选 primary，实际 %s", nodes[idx].name)
	}

	// 主节点下线 → 落备
	nodes[0].ready = false
	idx, _, err = choosePlacement(Priority, nodes, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if nodes[idx].name != "standby" {
		t.Errorf("主节点下线后应选 standby，实际 %s", nodes[idx].name)
	}

	// 主节点恢复 → 自动回切
	nodes[0].ready = true
	idx, _, err = choosePlacement(Priority, nodes, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if nodes[idx].name != "primary" {
		t.Errorf("主节点恢复后应回切 primary，实际 %s", nodes[idx].name)
	}
}

// TestChoosePlacementRoute 验证路由过滤与两种失败语义。
func TestChoosePlacementRoute(t *testing.T) {
	nodes := []nodeView{
		mkNode("a", []string{"trunk-a", "trunk-b"}, true, 0, 100),
		mkNode("b", []string{"trunk-b"}, true, 0, 100),
		mkNode("any", nil, true, 0, 100), // 不声明路由 = 不限制
	}

	// trunk-a 只有 a 有
	for i := 0; i < 20; i++ {
		idx, _, err := choosePlacement(RoundRobin, nodes, "trunk-a", "", uint64(i))
		if err != nil {
			t.Fatal(err)
		}
		if nodes[idx].name != "a" && nodes[idx].name != "any" {
			t.Errorf("trunk-a 只应落在 a 或 any，实际 %s", nodes[idx].name)
		}
	}

	// 所有节点都声明了路由、但没人有该路由 → ErrRouteUnavailable。
	// 注意：不声明路由的节点是"不限制"，会接受任意路由，所以这里要排除它。
	strict := []nodeView{
		mkNode("a", []string{"trunk-a", "trunk-b"}, true, 0, 100),
		mkNode("b", []string{"trunk-b"}, true, 0, 100),
	}
	_, _, err := choosePlacement(RoundRobin, strict, "trunk-z", "", 0)
	if !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("期望 ErrRouteUnavailable，得到 %v", err)
	}

	// 声明了该路由的节点全下线 → 仍是 ErrRouteUnavailable（不是 ErrUnavailable）
	down := []nodeView{
		mkNode("a", []string{"trunk-a"}, false, 0, 100),
		mkNode("b", []string{"trunk-b"}, true, 0, 100),
	}
	_, _, err = choosePlacement(RoundRobin, down, "trunk-a", "", 0)
	if !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("路由类故障也应是 ErrRouteUnavailable，得到 %v", err)
	}

	// 不指定路由时，声明了路由的节点照常参与
	idx, _, err := choosePlacement(RoundRobin, nodes, "", "", 0)
	if err != nil || nodes[idx].name != "a" {
		t.Errorf("无路由限制时应从第一个节点开始，得到 %v err=%v", nodes[idx].name, err)
	}
}

// TestPolicyValid 验证策略枚举校验（NewCluster 构造时会用到）。
func TestPolicyValid(t *testing.T) {
	for _, p := range []Policy{RoundRobin, LeastActive, HashKey, Priority} {
		if !p.valid() {
			t.Errorf("%q 应视为合法策略", p)
		}
	}
	for _, p := range []Policy{"", "random", "ROUND_ROBIN"} {
		if p.valid() {
			t.Errorf("%q 不应视为合法策略", p)
		}
	}
}

// TestWatermark 验证水位计算与容量为 0 的兜底。
func TestWatermark(t *testing.T) {
	if got := (nodeView{active: 5, cap: 10}).watermark(); got != 0.5 {
		t.Errorf("5/10 应为 0.5，得到 %v", got)
	}
	// 容量为 0 是配置错误，按"没余量"处理，避免除零
	if got := (nodeView{active: 0, cap: 0}).watermark(); got != 1 {
		t.Errorf("容量为 0 应返回 1，得到 %v", got)
	}
}

// TestCircularLessUnknownIndex 保证传入不在 eligible 里的下标时安全返回 false。
func TestCircularLessUnknownIndex(t *testing.T) {
	eligible := []int{1, 3, 5}
	if circularLess(eligible, 0, 99, 1) {
		t.Error("下标不在 eligible 中时应返回 false")
	}
	if circularLess(eligible, 0, 1, 99) {
		t.Error("下标不在 eligible 中时应返回 false")
	}
}

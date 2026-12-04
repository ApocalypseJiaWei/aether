package esl

import (
	"context"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// ─── G1: 集群级事件流 ────────────────────────────────────────────────────────

// TestEventFanoutPriority 验证全局事件流的两级丢弃：
// 普通事件被噪音挤掉时，DTMF/挂断必须还在。
func TestEventFanoutPriority(t *testing.T) {
	f := newEventFanout(8)
	defer f.close()

	for i := 0; i < observerNormalCap+50; i++ {
		f.push(NodeEvent{Node: "fs1", Event: &Event{RawResponse: &transport.RawResponse{
			Headers: map[string]string{"Event-Name": "CHANNEL_STATE"},
		}}})
	}
	f.push(NodeEvent{Node: "fs2", Event: &Event{RawResponse: &transport.RawResponse{
		Headers: map[string]string{"Event-Name": "DTMF", "DTMF-Digit": "5"},
	}}})

	normal, critical := f.dropped.Load(), f.droppedCritical.Load()
	if normal == 0 {
		t.Error("普通事件应有丢弃计数")
	}
	if critical != 0 {
		t.Errorf("临界事件不应被丢弃，实际 %d", critical)
	}
}

// TestEventFanoutTagsNode 验证事件带来源节点。
func TestEventFanoutTagsNode(t *testing.T) {
	f := newEventFanout(8)
	defer f.close()
	f.push(NodeEvent{Node: "fs2", Event: &Event{RawResponse: &transport.RawResponse{
		Headers: map[string]string{"Event-Name": "CHANNEL_CREATE"},
	}}})
	select {
	case ne := <-f.out:
		if ne.Node != "fs2" || ne.Event.Name() != "CHANNEL_CREATE" {
			t.Errorf("事件标注错误: %+v", ne)
		}
	case <-time.After(time.Second):
		t.Fatal("事件未送达")
	}
}

// TestClusterEventsChannelNilWhenDisabled 验证未配置 Events 时零成本且 range 安全。
func TestClusterEventsChannelNilWhenDisabled(t *testing.T) {
	c, _, _ := newMixedCluster(t)
	if c.Events() != nil {
		t.Error("未配置 Events 时不应有事件通道")
	}
	if n, crit := c.EventDropped(); n != 0 || crit != 0 {
		t.Errorf("未启用时不应有丢弃计数: %d/%d", n, crit)
	}
	if got := c.ObserversConnected(); got != 0 {
		t.Errorf("未启用时不应有观察连接: %d", got)
	}
}

// ─── G3: 在途通话记账 ────────────────────────────────────────────────────────

// TestInflightAccounting 验证记账：跟踪到 Close 为止。
func TestInflightAccounting(t *testing.T) {
	c, _, _ := newMixedCluster(t)

	call, node, err := c.NewCall(context.Background(), WithRoute("trunk-a"))
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	call.BindUUID(testUUID)
	if got := c.CallsOn(node); len(got) != 1 || got[0] != testUUID {
		t.Fatalf("CallsOn(%s) = %v", node, got)
	}
	if inflight := c.Inflight(); len(inflight[node]) != 1 {
		t.Errorf("Inflight = %v", inflight)
	}

	_ = call.Close()
	if got := c.CallsOn(node); len(got) != 0 {
		t.Errorf("Close 后应注销，实际 %v", got)
	}
}

// TestNodeDownMarksLost 验证节点判死时把在途通话转入 lost 并触发回调。
func TestNodeDownMarksLost(t *testing.T) {
	// 回调在健康巡检 goroutine 上执行，用 channel 传递避免数据竞争
	type downEvent struct {
		node string
		lost []string
	}
	downCh := make(chan downEvent, 1)
	hook := func(node string, lost []string) { downCh <- downEvent{node: node, lost: lost} }

	oldPool := newVersionedPool("1.11.4")
	newPool := newVersionedPool("1.11.4")
	c, err := newCluster(context.Background(), ClusterConfig{
		Policy:             RoundRobin,
		HealthInterval:     20 * time.Millisecond,
		UnhealthyAfter:     1,
		DisableHealthCheck: false,
		OnNodeDown:         hook,
		Nodes: []Node{
			{Name: "fs1", Addr: "fs1", Routes: []string{"trunk-a"}},
			{Name: "fs2", Addr: "fs2", Routes: []string{"trunk-a"}},
		},
	}, func(ctx context.Context, pc PoolConfig) (nodePool, error) {
		switch pc.Addr {
		case "fs1":
			return oldPool, nil
		default:
			return newPool, nil
		}
	})
	if err != nil {
		t.Fatalf("newCluster: %v", err)
	}
	defer c.Close()

	call, node, err := c.NewCall(context.Background(), WithNode("fs1"))
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	call.BindUUID(testUUID)
	if node != "fs1" {
		t.Fatalf("node = %s", node)
	}

	// 让 fs1 的池判定不健康 → 健康巡检摘除 → markNodeDown
	oldPool.setReady(false)

	select {
	case ev := <-downCh:
		if ev.node != "fs1" {
			t.Errorf("OnNodeDown node = %q，期望 fs1", ev.node)
		}
		if len(ev.lost) != 1 || ev.lost[0] != testUUID {
			t.Errorf("OnNodeDown lost = %v，期望 [%s]", ev.lost, testUUID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("OnNodeDown 未触发")
	}
	if got := c.CallsOn("fs1"); len(got) != 0 {
		t.Errorf("判死后不应再算在途: %v", got)
	}
}

// ─── G4: WaitDrained ────────────────────────────────────────────────────────

// TestWaitDrained 覆盖归零、超时与未知节点三种结局。
func TestWaitDrained(t *testing.T) {
	c, _, _ := newMixedCluster(t)

	// 空节点：立即返回
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.WaitDrained(ctx, "fs-old"); err != nil {
		t.Errorf("空节点应立即返回: %v", err)
	}

	// 有在途通话：超时
	call, node, err := c.NewCall(context.Background(), WithRoute("trunk-a"))
	if err != nil {
		t.Fatalf("NewCall: %v", err)
	}
	call.BindUUID(testUUID)

	short, cancelShort := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelShort()
	if err := c.WaitDrained(short, node); err == nil {
		t.Error("有在途通话时应超时返回错误")
	}

	// 通话结束后应返回 nil
	go func() { time.Sleep(50 * time.Millisecond); _ = call.Close() }()
	wait, cancelWait := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelWait()
	if err := c.WaitDrained(wait, node); err != nil {
		t.Errorf("通话结束后应返回 nil: %v", err)
	}
}

// ─── G2: 节点权重 ───────────────────────────────────────────────────────────

// TestWeightDefaultKeepsSequence 是兼容性硬要求：
// 全部权重为 1 时，RoundRobin 的分配序列必须与 v1.3.3 完全一致。
func TestWeightDefaultKeepsSequence(t *testing.T) {
	nodes := []nodeView{
		{name: "a", ready: true, cap: 100},
		{name: "b", ready: true, cap: 100},
		{name: "c", ready: true, cap: 100},
	}
	var got []int
	var cursor uint64
	for i := 0; i < 9; i++ {
		idx, next, err := choosePlacementVersion(RoundRobin, nodes, "", "", "", cursor)
		if err != nil {
			t.Fatalf("choosePlacementVersion: %v", err)
		}
		got = append(got, idx)
		cursor = next
	}
	want := []int{0, 1, 2, 0, 1, 2, 0, 1, 2}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("序列与 v1.3.3 不一致：得到 %v，期望 %v", got, want)
		}
	}
}

// TestWeightProportional 验证 3:1 权重下分配比例正确且不成簇。
func TestWeightProportional(t *testing.T) {
	nodes := []nodeView{
		{name: "heavy", ready: true, cap: 1000, weight: 3},
		{name: "light", ready: true, cap: 1000, weight: 1},
	}
	counts := map[int]int{}
	var cursor uint64
	var seq []int
	for i := 0; i < 400; i++ {
		idx, next, err := choosePlacementVersion(RoundRobin, nodes, "", "", "", cursor)
		if err != nil {
			t.Fatalf("choose: %v", err)
		}
		counts[idx]++
		seq = append(seq, idx)
		cursor = next
	}
	if counts[0] != 300 || counts[1] != 100 {
		t.Errorf("3:1 权重分配错误: heavy=%d light=%d", counts[0], counts[1])
	}
	// 成簇检查：不应出现 4 个连续相同
	run := 1
	for i := 1; i < len(seq); i++ {
		if seq[i] == seq[i-1] {
			run++
			if run >= 4 {
				t.Fatalf("出现连续 %d 个相同节点（成簇）: %v", run, seq[:12])
			}
		} else {
			run = 1
		}
	}
}

// TestWeightAffectsLeastActive 验证权重让重节点"看起来更闲"。
func TestWeightAffectsLeastActive(t *testing.T) {
	nodes := []nodeView{
		{name: "heavy", ready: true, cap: 100, active: 10, weight: 3}, // 10/100/3 = 0.033
		{name: "light", ready: true, cap: 100, active: 5, weight: 1},  // 5/100/1  = 0.05
	}
	idx, _, err := choosePlacementVersion(LeastActive, nodes, "", "", "", 0)
	if err != nil {
		t.Fatalf("choose: %v", err)
	}
	if idx != 0 {
		t.Errorf("应选权重高的节点（水位更低），实际 %d", idx)
	}
}

// TestZeroWeightTreatedAsOne 验证 0/负权重按 1 处理。
func TestZeroWeightTreatedAsOne(t *testing.T) {
	for _, w := range []int{0, -5} {
		n := nodeView{name: "x", ready: true, cap: 100, weight: w}
		if got := n.watermark(); got != 0 {
			t.Errorf("weight=%d 的 watermark = %v，期望与 weight=1 相同（0）", w, got)
		}
	}
}

package esl_test

// 双节点 Cluster 真机测试。
//
// 由 scripts/cluster-test.sh 提供环境：
//   CLUSTER_FS_A=fs-cluster-a:8021   节点 A 的 ESL 地址
//   CLUSTER_FS_B=fs-cluster-b:8021   节点 B 的 ESL 地址
//   CLUSTER_EXT_A=1000               注册在 A 上的分机
//   CLUSTER_EXT_B=1002               注册在 B 上的分机
//
// 未提供这些变量时整组跳过，因此普通 `go test ./...` 不受影响。

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
)

func clusterEnv(t *testing.T) (aAddr, bAddr, extA, extB string) {
	t.Helper()
	aAddr, bAddr = os.Getenv("CLUSTER_FS_A"), os.Getenv("CLUSTER_FS_B")
	extA, extB = os.Getenv("CLUSTER_EXT_A"), os.Getenv("CLUSTER_EXT_B")
	if aAddr == "" || bAddr == "" {
		t.Skip("CLUSTER_FS_A/CLUSTER_FS_B 未设置，跳过双节点真机测试")
	}
	if extA == "" {
		extA = "1000"
	}
	if extB == "" {
		extB = "1002"
	}
	return
}

func clusterPassword() string {
	if p := os.Getenv("FS_PASSWORD"); p != "" {
		return p
	}
	return "ClueCon"
}

// liveNode 描述一个真实节点。
func liveNode(name, addr string) esl.Node {
	return esl.Node{
		Name: name, Addr: addr, Password: clusterPassword(),
		Pool: esl.PoolConfig{Size: 2, MaxCallsPerConn: 20, AcquireTimeout: 3 * time.Second},
	}
}

// adminConn 直接连某个节点，用来旁证"这个节点上到底发生了什么"。
func adminConn(t *testing.T, addr string) *esl.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := esl.Dial(ctx, esl.ConnConfig{Addr: addr, Password: clusterPassword()})
	if err != nil {
		t.Fatalf("连接 %s 失败: %v", addr, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// channelCount 返回某节点当前通道数，用于证明"没有多拨一通"。
func channelCount(t *testing.T, addr string) int {
	t.Helper()
	c := adminConn(t, addr)
	call := c.NewCall(context.Background())
	defer call.Close()
	out, err := call.API(context.Background(), "show channels count")
	if err != nil {
		t.Fatalf("show channels count: %v", err)
	}
	var n int
	if _, err := fmt.Sscanf(strings.TrimSpace(out), "%d", &n); err != nil {
		t.Fatalf("解析通道数失败: %q", out)
	}
	return n
}

// TestClusterLive_RoundRobinAcrossNodes 验证真实双节点上的轮询分流。
func TestClusterLive_RoundRobinAcrossNodes(t *testing.T) {
	aAddr, bAddr, extA, extB := clusterEnv(t)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c, err := esl.NewCluster(ctx, esl.ClusterConfig{
		Nodes:  []esl.Node{liveNode("fs-a", aAddr), liveNode("fs-b", bAddr)},
		Policy: esl.RoundRobin,
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer func() { _ = c.Shutdown(context.Background()) }()

	if err := c.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}

	extOf := map[string]string{"fs-a": extA, "fs-b": extB}
	counts := map[string]int{}
	const calls = 10

	for i := 0; i < calls; i++ {
		call, node, err := c.NewCall(ctx)
		if err != nil {
			t.Fatalf("第 %d 通 NewCall: %v", i, err)
		}
		ext, ok := extOf[node]
		if !ok {
			t.Fatalf("未知节点 %q", node)
		}
		if err := call.Originate(ctx, esl.OriginateRequest{
			Destination: "user/" + ext, App: "park", AsyncOriginate: true, Timeout: 20,
		}); err != nil {
			_ = call.Close()
			t.Fatalf("第 %d 通 Originate(%s): %v", i, node, err)
		}
		counts[node]++
		_ = call.Hangup(ctx, "NORMAL_CLEARING")
		_ = call.Close()
	}

	if counts["fs-a"] != 5 || counts["fs-b"] != 5 {
		t.Errorf("轮询应各 5 通，实际 %v", counts)
	}
	st := c.Stats()
	if st.Placements["fs-a"] != 5 || st.Placements["fs-b"] != 5 {
		t.Errorf("Stats.Placements 应各 5，实际 %v", st.Placements)
	}
	if st.Failovers != 0 {
		t.Errorf("全程健康不应有切换，实际 Failovers=%d", st.Failovers)
	}
}

// TestClusterLive_DeadNodeIsSkipped 验证不可达节点在选路阶段就被过滤，
// 呼叫直接落在健康节点上。
//
// 注意：这里断言 Failovers==0 是**预期**而非缺陷——死节点从未 Ready，
// 根本没被尝试，"跳过"比"先撞墙再切换"更好。真正的"选中后失败再切换"
// 由单元测试 TestClusterFailoverBeforeCommand 覆盖。
func TestClusterLive_DeadNodeIsSkipped(t *testing.T) {
	_, bAddr, _, extB := clusterEnv(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	dead := esl.Node{
		Name: "dead", Addr: "127.0.0.1:1", Password: clusterPassword(),
		Pool: esl.PoolConfig{Size: 1, MaxCallsPerConn: 5, AcquireTimeout: 500 * time.Millisecond, ConnectTimeout: 300 * time.Millisecond},
	}
	c, err := esl.NewCluster(ctx, esl.ClusterConfig{
		Nodes:          []esl.Node{dead, liveNode("fs-b", bAddr)},
		Policy:         esl.RoundRobin,
		MaxAttempts:    2,
		HealthInterval: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer func() { _ = c.Close() }()

	if err := c.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}

	call, node, err := c.Originate(ctx, esl.OriginateRequest{
		Destination: "user/" + extB, App: "park", AsyncOriginate: true, Timeout: 20,
	})
	if err != nil {
		t.Fatalf("应切到健康节点并成功，得到 %v", err)
	}
	if node != "fs-b" {
		t.Errorf("应落在 fs-b，实际 %q", node)
	}
	_ = call.Hangup(ctx, "NORMAL_CLEARING")
	_ = call.Close()

	st := c.Stats()
	if st.ReadyNodes != 1 {
		t.Errorf("死节点不应计入就绪，ReadyNodes=%d", st.ReadyNodes)
	}
	if st.Failovers != 0 {
		t.Errorf("死节点在选路阶段被过滤时不应产生切换，实际 %d", st.Failovers)
	}
	if st.Placements["dead"] != 0 {
		t.Errorf("死节点不应被选中，实际 %d 次", st.Placements["dead"])
	}
	if st.Placements["fs-b"] != 1 {
		t.Errorf("呼叫应落在 fs-b，实际 %v", st.Placements)
	}
}

// TestClusterLive_AllNodesUnreachable 验证全不可达时的错误快而明确。
func TestClusterLive_AllNodesUnreachable(t *testing.T) {
	clusterEnv(t)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dead := func(name string) esl.Node {
		return esl.Node{
			Name: name, Addr: "127.0.0.1:1", Password: clusterPassword(),
			Pool: esl.PoolConfig{Size: 1, MaxCallsPerConn: 5, AcquireTimeout: 400 * time.Millisecond, ConnectTimeout: 300 * time.Millisecond},
		}
	}
	c, err := esl.NewCluster(ctx, esl.ClusterConfig{Nodes: []esl.Node{dead("x"), dead("y")}})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer func() { _ = c.Close() }()

	start := time.Now()
	_, _, err = c.NewCall(ctx)
	if err == nil {
		t.Fatal("全不可达时应返回错误")
	}
	if !errors.Is(err, esl.ErrUnavailable) && !errors.Is(err, esl.ErrPoolFull) {
		t.Errorf("应返回 ErrUnavailable/ErrPoolFull，得到 %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("失败应快速返回，实际耗时 %v", elapsed)
	}
	if c.Ready() {
		t.Error("全不可达时 Ready 应为 false")
	}
}

// fakeESLServer 是一个"握手成功但永不回复命令"的假交换机，用来制造
// 「命令可能已发出、但没等到回复」的不确定态。
const fakeUUID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

type fakeESLServer struct {
	ln   net.Listener
	mu   sync.Mutex
	cmds []string
}

func newFakeESLServer(t *testing.T) *fakeESLServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &fakeESLServer{ln: ln}
	t.Cleanup(func() { _ = ln.Close() })
	go s.serve()
	return s
}

func (s *fakeESLServer) addr() string { return s.ln.Addr().String() }

func (s *fakeESLServer) serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handle(conn)
	}
}

func (s *fakeESLServer) handle(conn net.Conn) {
	defer conn.Close()
	// 握手：与真实 FreeSWITCH 的 auth/request → auth → +OK 顺序一致
	fmt.Fprint(conn, "Content-Type: auth/request\n\n")

	r := bufio.NewReader(conn)
	for {
		// 读一条命令（命令以空行结束）
		var cmd strings.Builder
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			t := strings.TrimSpace(line)
			if t == "" {
				break
			}
			cmd.WriteString(t)
		}
		c := strings.TrimSpace(cmd.String())
		if c == "" {
			continue
		}
		s.mu.Lock()
		s.cmds = append(s.cmds, c)
		s.mu.Unlock()

		// 关键：originate 收到但**永不回复**，制造"命令已发出、回应丢失"的不确定态。
		// 其余命令必须正常回复，否则 esl.Dial 会卡在握手后的订阅命令上。
		if strings.Contains(c, "originate") {
			continue
		}

		switch {
		case strings.HasPrefix(c, "auth"):
			fmt.Fprint(conn, "Content-Type: command/reply\nReply-Text: +OK accepted\n\n")
		case strings.HasPrefix(c, "event"):
			fmt.Fprint(conn, "Content-Type: command/reply\nReply-Text: +OK\n\n")
		case strings.HasPrefix(c, "api version"):
			s.replyAPI(conn, "FreeSWITCH Version 1.11.1-fake (git fake)")
		case strings.HasPrefix(c, "api create_uuid"):
			s.replyAPI(conn, fakeUUID)
		default:
			fmt.Fprint(conn, "Content-Type: command/reply\nReply-Text: +OK\n\n")
		}
	}
}

// replyAPI 按 api/response 格式回复（带 Content-Length，与真实交换机一致）。
func (s *fakeESLServer) replyAPI(conn net.Conn, body string) {
	fmt.Fprintf(conn, "Content-Type: api/response\nContent-Length: %d\n\n%s\n", len(body)+1, body)
}

func (s *fakeESLServer) sent() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.cmds...)
}

// TestClusterLive_UncertainDoesNotDoubleDial 是 P4 最关键的一条：
// 节点 A 收到 originate 但永不回复 → 必须返回 ErrCallUncertain，
// 且**绝不能**把同一通电话再发到节点 B（那就是双呼）。
func TestClusterLive_UncertainDoesNotDoubleDial(t *testing.T) {
	_, bAddr, _, extB := clusterEnv(t)

	fake := newFakeESLServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	silent := esl.Node{
		Name: "silent", Addr: fake.addr(), Password: clusterPassword(),
		Pool: esl.PoolConfig{Size: 1, MaxCallsPerConn: 5, AcquireTimeout: 2 * time.Second, ConnectTimeout: 2 * time.Second},
	}
	c, err := esl.NewCluster(ctx, esl.ClusterConfig{
		Nodes:       []esl.Node{silent, liveNode("fs-b", bAddr)},
		Policy:      esl.RoundRobin,
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer func() { _ = c.Close() }()

	if err := c.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}

	before := channelCount(t, bAddr)

	// 命令超时设短一点，避免测试等太久；ctx 仍在整体 30s 内
	origCtx, cancelOrig := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancelOrig()

	_, node, err := c.Originate(origCtx, esl.OriginateRequest{
		Destination: "user/" + extB, App: "park", AsyncOriginate: true, Timeout: 20,
	})
	if !errors.Is(err, esl.ErrCallUncertain) {
		t.Fatalf("应返回 ErrCallUncertain，得到 err=%v node=%q", err, node)
	}
	if st := c.Stats(); st.UncertainCalls != 1 {
		t.Errorf("UncertainCalls 应为 1，实际 %d", st.UncertainCalls)
	}

	// 关键断言：B 节点没有因为这通电话多出任何通道
	time.Sleep(500 * time.Millisecond)
	if after := channelCount(t, bAddr); after > before {
		t.Fatalf("结果未知后不得重试到 B：通道数 %d -> %d（出现了双呼）", before, after)
	}

	// 假交换机确实收到了 originate 命令（证明不确定态是真实的，不是没发出去）
	var sawOriginate bool
	for _, cmd := range fake.sent() {
		if strings.Contains(cmd, "originate") {
			sawOriginate = true
		}
	}
	if !sawOriginate {
		t.Errorf("假交换机应收到 originate 命令，实际 %v", fake.sent())
	}
}

// TestClusterLive_PriorityPrefersPrimary 验证主备：主节点健康时全部落在主节点。
func TestClusterLive_PriorityPrefersPrimary(t *testing.T) {
	aAddr, bAddr, extA, _ := clusterEnv(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	c, err := esl.NewCluster(ctx, esl.ClusterConfig{
		Nodes:  []esl.Node{liveNode("fs-a", aAddr), liveNode("fs-b", bAddr)},
		Policy: esl.Priority,
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer func() { _ = c.Close() }()
	if err := c.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}

	for i := 0; i < 6; i++ {
		call, node, err := c.NewCall(ctx)
		if err != nil {
			t.Fatalf("NewCall: %v", err)
		}
		if node != "fs-a" {
			t.Fatalf("Priority 下应固定主节点 fs-a，实际 %q", node)
		}
		if err := call.Originate(ctx, esl.OriginateRequest{
			Destination: "user/" + extA, App: "park", AsyncOriginate: true, Timeout: 20,
		}); err != nil {
			_ = call.Close()
			t.Fatalf("Originate: %v", err)
		}
		_ = call.Hangup(ctx, "NORMAL_CLEARING")
		_ = call.Close()
	}
	if st := c.Stats(); st.Placements["fs-b"] != 0 {
		t.Errorf("主节点健康时不应落到备节点，实际 %v", st.Placements)
	}
}

// TestClusterLive_RouteFilterChoosesNode 验证按声明路由选节点（业务不写路由时的底层能力）。
func TestClusterLive_RouteFilterChoosesNode(t *testing.T) {
	aAddr, bAddr, extA, extB := clusterEnv(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	nodeA := liveNode("fs-a", aAddr)
	nodeA.Routes = []string{"trunk-a"}
	nodeB := liveNode("fs-b", bAddr)
	nodeB.Routes = []string{"trunk-b"}

	c, err := esl.NewCluster(ctx, esl.ClusterConfig{
		Nodes:  []esl.Node{nodeA, nodeB},
		Policy: esl.RoundRobin,
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer func() { _ = c.Close() }()
	if err := c.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}

	// trunk-b 只属于 fs-b
	call, node, err := c.Originate(ctx, esl.OriginateRequest{
		Destination: "user/" + extB, App: "park", AsyncOriginate: true, Timeout: 20,
	}, esl.WithRoute("trunk-b"))
	if err != nil {
		t.Fatalf("Originate: %v", err)
	}
	if node != "fs-b" {
		t.Errorf("trunk-b 应落在 fs-b，实际 %q", node)
	}
	_ = call.Hangup(ctx, "NORMAL_CLEARING")
	_ = call.Close()

	// trunk-a 只属于 fs-a
	call, node, err = c.Originate(ctx, esl.OriginateRequest{
		Destination: "user/" + extA, App: "park", AsyncOriginate: true, Timeout: 20,
	}, esl.WithRoute("trunk-a"))
	if err != nil {
		t.Fatalf("Originate: %v", err)
	}
	if node != "fs-a" {
		t.Errorf("trunk-a 应落在 fs-a，实际 %q", node)
	}
	_ = call.Hangup(ctx, "NORMAL_CLEARING")
	_ = call.Close()

	// 无人声明的路由必须直接失败，且不落到任何节点
	if _, _, err := c.Originate(ctx, esl.OriginateRequest{
		Destination: "user/" + extA, App: "park", AsyncOriginate: true,
	}, esl.WithRoute("trunk-z")); !errors.Is(err, esl.ErrRouteUnavailable) {
		t.Errorf("未知路由应返回 ErrRouteUnavailable，得到 %v", err)
	}
}

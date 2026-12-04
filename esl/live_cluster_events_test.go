package esl

import (
	"context"
	"os"
	"testing"
	"time"
)

// TestClusterLive_EventsFromBothNodes 验证 G1：集群级事件流能同时看到两台节点，
// 且每帧带正确的节点名。
//
// 需要两个可达节点：
//
//	CLUSTER_FS_A=127.0.0.1:18040 CLUSTER_FS_B=127.0.0.1:18041 FS_PASSWORD=*** \
//	  go test ./esl/ -run TestClusterLive_EventsFromBothNodes -v
func TestClusterLive_EventsFromBothNodes(t *testing.T) {
	addrA := os.Getenv("CLUSTER_FS_A")
	addrB := os.Getenv("CLUSTER_FS_B")
	if addrA == "" || addrB == "" {
		t.Skip("未设置 CLUSTER_FS_A / CLUSTER_FS_B")
	}
	pwd := os.Getenv("FS_PASSWORD")
	if pwd == "" {
		pwd = "ClueCon"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	cluster, err := NewCluster(ctx, ClusterConfig{
		Policy: RoundRobin,
		Nodes: []Node{
			{Name: "fs-a", Addr: addrA, Password: pwd, Routes: []string{"trunk-a"}},
			{Name: "fs-b", Addr: addrB, Password: pwd, Routes: []string{"trunk-a"}},
		},
		Events: []string{"CHANNEL_CREATE", "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE"},
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer cluster.Close()

	if err := cluster.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}

	// 等两条观察连接都订阅上
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && cluster.ObserversConnected() < 2 {
		time.Sleep(100 * time.Millisecond)
	}
	if got := cluster.ObserversConnected(); got != 2 {
		t.Fatalf("观察连接数 = %d，期望 2", got)
	}
	t.Logf("✅ 观察连接就绪：2/2，节点版本 %s / %s",
		cluster.NodesInfo()[0].FSVersion, cluster.NodesInfo()[1].FSVersion)

	// 每台各起一通，看事件是否带对节点
	for _, node := range []string{"fs-a", "fs-b"} {
		call, placed, err := cluster.NewCall(ctx, WithNode(node))
		if err != nil {
			t.Fatalf("NewCall(%s): %v", node, err)
		}
		if placed != node {
			t.Fatalf("placed = %s，期望 %s", placed, node)
		}
		go func() {
			_ = call.Originate(ctx, OriginateRequest{
				Destination: "null/", App: "park", Timeout: 5, AsyncOriginate: true,
			})
			time.Sleep(500 * time.Millisecond)
			_ = call.Hangup(ctx, "NORMAL_CLEARING")
			_ = call.Close()
		}()

		// 等来自该节点的 CHANNEL_CREATE
		wait := time.Now().Add(10 * time.Second)
		got := false
		for time.Now().Before(wait) && !got {
			select {
			case ev := <-cluster.Events():
				if ev.Node == node && ev.Event.Name() == "CHANNEL_CREATE" {
					got = true
					t.Logf("✅ 收到 %s 的 CHANNEL_CREATE（UUID=%s）", node, ev.Event.Get("Unique-ID"))
				}
			case <-ctx.Done():
				t.Fatalf("等待 %s 事件超时", node)
			}
		}
		if !got {
			t.Fatalf("未收到来自 %s 的 CHANNEL_CREATE", node)
		}
	}
}

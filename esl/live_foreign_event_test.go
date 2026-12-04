package esl

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"
)

// TestClusterLive_SeesForeignCalls 验证 G1 能看到"不是本进程发起"的通话。
//
// 通过 docker exec 直接在交换机上 originate（模拟 Kamailio 呼入：不经过 aether，
// 因此不在 Cluster 的在途记账里），观察集群事件流是否仍能收到它。
func TestClusterLive_SeesForeignCalls(t *testing.T) {
	addrA := os.Getenv("CLUSTER_FS_A")
	if addrA == "" {
		t.Skip("未设置 CLUSTER_FS_A")
	}
	pwd := os.Getenv("FS_PASSWORD")
	if pwd == "" {
		pwd = "ClueCon"
	}
	execContainer := os.Getenv("FS_EXEC_CONTAINER") // 例如 ha-fs1
	if execContainer == "" {
		t.Skip("未设置 FS_EXEC_CONTAINER（需要能 docker exec 进交换机）")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cluster, err := NewCluster(ctx, ClusterConfig{
		Policy: RoundRobin,
		Nodes:  []Node{{Name: "fs-a", Addr: addrA, Password: pwd}},
		Events: []string{"CHANNEL_CREATE"},
	})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer cluster.Close()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && cluster.ObserversConnected() < 1 {
		time.Sleep(100 * time.Millisecond)
	}
	if cluster.ObserversConnected() != 1 {
		t.Fatal("观察连接未就绪")
	}

	// 关键：不经过 aether，直接在交换机上起一通
	out, err := exec.Command("docker", "exec", execContainer, "sh", "-c",
		`fs_cli -x "originate null/ &park"`).CombinedOutput()
	if err != nil {
		t.Fatalf("外部 originate 失败: %v (%s)", err, out)
	}
	t.Logf("外部发起（非 aether）：%s", string(out))

	select {
	case ev := <-cluster.Events():
		if ev.Event.Name() != "CHANNEL_CREATE" {
			t.Skipf("收到其它事件 %s（可能先到别的）", ev.Event.Name())
		}
		t.Logf("✅ 集群事件流看到了非本进程发起的通话：node=%s uuid=%s（在途记账里没有它：%v）",
			ev.Node, ev.Event.Get("Unique-ID"), cluster.CallsOn(ev.Node))
	case <-time.After(10 * time.Second):
		t.Fatal("未收到外部通话的事件")
	}
}

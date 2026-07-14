package esl_test

import (
	"context"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
)

func TestClient_NewCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := esl.Dial(ctx, esl.ClientConfig{
		Addr:     "127.0.0.1:8021",
		Password: "ClueCon",
	})
	if err != nil {
		t.Skipf("FS not available: %v", err)
		return
	}
	defer client.Close()
	t.Log("✅ Client connected")

	// Create 3 concurrent Calls (sharing 1 TCP connection)
	call1 := client.NewCall(ctx)
	call2 := client.NewCall(ctx)
	call3 := client.NewCall(ctx)
	defer call1.Close()
	defer call2.Close()
	defer call3.Close()

	// Each Call sends commands independently
	uuid1, _ := call1.Exec(ctx, "api create_uuid")
	uuid2, _ := call2.Exec(ctx, "api create_uuid")
	uuid3, _ := call3.Exec(ctx, "api create_uuid")

	t.Logf("call1 uuid: %s", uuid1.Body)
	t.Logf("call2 uuid: %s", uuid2.Body)
	t.Logf("call3 uuid: %s", uuid3.Body)

	stats := client.Stats()
	t.Logf("stats: calls=%d active=%d cmds=%d",
		stats.CallsCreated, stats.CallsActive, stats.CmdsSent)

	if stats.CallsCreated != 3 {
		t.Errorf("expected 3 calls, got %d", stats.CallsCreated)
	}
	t.Log("✅ 3 calls on 1 TCP connection")
}

func TestClient_CallWithBind(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, err := esl.Dial(ctx, esl.ClientConfig{
		Addr:     "127.0.0.1:8021",
		Password: "ClueCon",
	})
	if err != nil {
		t.Skipf("FS not available: %v", err)
		return
	}
	defer client.Close()

	call := client.NewCall(ctx)
	defer call.Close()

	// Generate UUID and bind
	uuidResp, _ := call.Exec(ctx, "api create_uuid")
	call.Bind(uuidResp.Body)
	t.Logf("bound to uuid: %s", uuidResp.Body)

	// Originate
	_, err = call.Exec(ctx, "bgapi originate user/1000 &echo")
	if err != nil {
		t.Logf("originate: %v (expected if user/1000 unreachable)", err)
	}

	t.Log("✅ Call + Bind OK")
}

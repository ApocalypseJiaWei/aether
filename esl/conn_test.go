package esl_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
)

// fsAddr returns the FreeSWITCH ESL address.
// Override with FS_ADDR env var (e.g. for Docker bridge networking:
// FS_ADDR=192.168.215.2:8021). Defaults to localhost.
func fsAddr() string {
	if addr := os.Getenv("FS_ADDR"); addr != "" {
		return addr
	}
	return "127.0.0.1:8021"
}

func TestDial_NewCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := esl.Dial(ctx, esl.ConnConfig{
		Addr:     fsAddr(),
		Password: "ClueCon",
	})
	if err != nil {
		t.Skipf("FS not available: %v", err)
		return
	}
	defer conn.Close()
	t.Log("✅ Conn connected")

	// Create 3 concurrent Calls (sharing 1 TCP connection)
	call1 := conn.NewCall(ctx)
	call2 := conn.NewCall(ctx)
	call3 := conn.NewCall(ctx)
	defer call1.Close()
	defer call2.Close()
	defer call3.Close()

	// Each Call sends commands independently
	uuid1, _ := call1.API(ctx, "create_uuid")
	uuid2, _ := call2.API(ctx, "create_uuid")
	uuid3, _ := call3.API(ctx, "create_uuid")

	t.Logf("call1 uuid: %s", uuid1)
	t.Logf("call2 uuid: %s", uuid2)
	t.Logf("call3 uuid: %s", uuid3)

	stats := conn.Stats()
	t.Logf("stats: calls=%d active=%d cmds=%d",
		stats.CallsCreated, stats.CallsActive, stats.CmdsSent)

	if stats.CallsCreated != 3 {
		t.Errorf("expected 3 calls, got %d", stats.CallsCreated)
	}
	t.Log("✅ 3 calls on 1 TCP connection")
}

func TestDial_CallOriginate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	conn, err := esl.Dial(ctx, esl.ConnConfig{
		Addr:     fsAddr(),
		Password: "ClueCon",
	})
	if err != nil {
		t.Skipf("FS not available: %v", err)
		return
	}
	defer conn.Close()

	call := conn.NewCall(ctx)
	defer call.Close()

	err = call.Originate(ctx, esl.OriginateRequest{
		Destination: "user/1000",
		App:         "echo",
		Timeout:     10,
	})
	if err != nil {
		t.Logf("originate: %v (expected if user/1000 unreachable)", err)
	} else {
		t.Logf("✅ originate started, uuid=%s", call.UUID())
	}
}

func TestDial_CallAPI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := esl.Dial(ctx, esl.ConnConfig{
		Addr:     fsAddr(),
		Password: "ClueCon",
	})
	if err != nil {
		t.Skipf("FS not available: %v", err)
		return
	}
	defer conn.Close()

	call := conn.NewCall(ctx)
	defer call.Close()

	status, err := call.API(ctx, "status")
	if err != nil {
		t.Fatalf("API status: %v", err)
	}
	t.Logf("FS status: %s", status[:min(len(status), 80)])

	t.Log("✅ Call.API OK")
}

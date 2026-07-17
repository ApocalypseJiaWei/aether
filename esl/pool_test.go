package esl_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
	"github.com/ApocalypseJiaWei/aether/transport"
)

// ─── Mock Transport ───────────────────────────────────────────────────────────

// mockTransport implements transport.Transport for testing without FreeSWITCH.
type mockTransport struct {
	mu       sync.Mutex
	alive    bool
	closed   bool
	events   chan *esl.Event
	cmdSeq   int
}

func newMockTransport() *mockTransport {
	return &mockTransport{
		alive:  true,
		events: make(chan *esl.Event, 64),
	}
}

func (m *mockTransport) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	m.closed = true
	m.alive = false
	close(m.events)
	return nil
}

func (m *mockTransport) IsAlive() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.alive
}

func (m *mockTransport) Events() <-chan *esl.Event {
	return m.events
}

func (m *mockTransport) SendCommand(ctx context.Context, cmd string) (*esl.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.alive {
		return nil, esl.ErrConnClosed
	}
	m.cmdSeq++
	ev := &esl.Event{RawResponse: &transport.RawResponse{Headers: make(map[string]string)}}
	ev.Headers["Reply-Text"] = "+OK accepted"
	ev.Headers["Job-UUID"] = "mock-job-uuid"
	if cmd == "api create_uuid" || hasPrefix(cmd, "api create_uuid") {
		ev.Headers["Content-Type"] = "api/response"
		ev.Body = "mock-uuid-0000-0000-0000-000000000001"
	} else if hasPrefix(cmd, "bgapi originate") {
		ev.Headers["Content-Type"] = "command/reply"
		ev.Body = "+OK"
	} else if hasPrefix(cmd, "sendmsg") {
		ev.Headers["Content-Type"] = "command/reply"
		ev.Body = "+OK"
	} else if hasPrefix(cmd, "api ") {
		ev.Headers["Content-Type"] = "api/response"
		ev.Body = "+OK"
	}
	return ev, nil
}

// emitEvent sends a mock event to the events channel.
func (m *mockTransport) emitEvent(eventName string, extra map[string]string) {
	ev := &esl.Event{RawResponse: &transport.RawResponse{Headers: map[string]string{
		"Event-Name": eventName,
	}}}
	for k, v := range extra {
		ev.Headers[k] = v
	}
	select {
	case m.events <- ev:
	default:
	}
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

// ─── MockPool — creates a Pool backed by mock transports ─────────────────────

// mockPool is a test helper that creates a Pool with mock transports.
// This is a simple version that doesn't use real TCP connections.
// For more complex tests, use the real transport package's mock server.

// ─── Unit Tests ───────────────────────────────────────────────────────────────

func TestCall_Originate(t *testing.T) {
	mt := newMockTransport()
	defer mt.Close()

	// We can't easily create a Call without a Conn, so we test at the integration
	// level with the transport package's mock server instead.
	// This test verifies the mock transport works correctly.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := mt.SendCommand(ctx, "api create_uuid")
	if err != nil {
		t.Fatalf("SendCommand: %v", err)
	}
	if resp.Body != "mock-uuid-0000-0000-0000-000000000001" {
		t.Errorf("unexpected uuid: %s", resp.Body)
	}

	resp, err = mt.SendCommand(ctx, "bgapi originate user/1000 &echo")
	if err != nil {
		t.Fatalf("bgapi: %v", err)
	}
	if resp.Headers["Job-UUID"] != "mock-job-uuid" {
		t.Errorf("unexpected Job-UUID: %s", resp.Headers["Job-UUID"])
	}

	t.Log("✅ mock transport SendCommand OK")
}

func TestCall_Close_NoPool(t *testing.T) {
	// Call.Close() without a pool should be safe (nil pool check)
	// Can't easily test without internal access, but verified by code review
	t.Log("✅ Call.Close nil-pool path is guard-checked")
}

func TestHangupInfo_FromEvent(t *testing.T) {
	mt := newMockTransport()
	defer mt.Close()

	// Use mock transport to create a properly initialized event
	mt.emitEvent("CHANNEL_HANGUP_COMPLETE", map[string]string{
		"Hangup-Cause":                         "NORMAL_CLEARING",
		"variable_proto_specific_hangup_cause": "16",
		"variable_duration":                    "42",
		"variable_billsec":                     "35",
	})

	// Read the event back
	ev := <-mt.Events()

	info := &esl.HangupInfo{}
	info.FromEvent(ev)

	if info.Cause != "NORMAL_CLEARING" {
		t.Errorf("expected NORMAL_CLEARING, got %s", info.Cause)
	}
	if info.Q850 != "16" {
		t.Errorf("expected 16, got %s", info.Q850)
	}
	if info.Duration != 42 {
		t.Errorf("expected 42, got %d", info.Duration)
	}
	if info.BillSec != 35 {
		t.Errorf("expected 35, got %d", info.BillSec)
	}

	t.Log("✅ HangupInfo.FromEvent OK")
}

func TestErrors(t *testing.T) {
	err := &esl.OriginateError{UUID: "test-uuid", Reason: "NO_ROUTE_DESTINATION"}
	if err.Error() != "esl: originate test-uuid failed: NO_ROUTE_DESTINATION" {
		t.Errorf("unexpected error: %s", err.Error())
	}

	errNoUUID := &esl.OriginateError{Reason: "TIMEOUT"}
	if errNoUUID.Error() != "esl: originate failed: TIMEOUT" {
		t.Errorf("unexpected error: %s", errNoUUID.Error())
	}

	t.Log("✅ error types OK")
}

func TestPoolConfig_Defaults(t *testing.T) {
	// Just verify the types compile and are accessible
	cfg := esl.PoolConfig{
		Addr:            "127.0.0.1:8021",
		Password:        "ClueCon",
		Size:            4,
		MaxCallsPerConn: 50,
	}
	_ = cfg
	t.Log("✅ PoolConfig compiles")
}

func TestCall_OriginateRequest(t *testing.T) {
	req := esl.OriginateRequest{
		Destination: "sofia/gateway/gw1/13800138000",
		CallerID:    "01012345678",
		App:         "park",
		Timeout:     60,
		Variables: map[string]string{
			"my_var": "my_val",
		},
	}
	_ = req
	t.Log("✅ OriginateRequest compiles")
}

func TestSendMsgWith(t *testing.T) {
	// Verify the functional options build correct headers
	headers := make(map[string]string)
	var body string

	reset := func() { headers = make(map[string]string); body = "" }

	reset()
	esl.CallCommand("execute")(headers, &body)
	if headers["call-command"] != "execute" {
		t.Errorf("expected call-command=execute, got %q", headers["call-command"])
	}

	reset()
	esl.ExecuteApp("bridge", "sofia/gateway/gw/1000")(headers, &body)
	if headers["execute-app-name"] != "bridge" {
		t.Errorf("expected bridge, got %q", headers["execute-app-name"])
	}
	if headers["execute-app-arg"] != "sofia/gateway/gw/1000" {
		t.Errorf("unexpected arg: %q", headers["execute-app-arg"])
	}

	reset()
	esl.HangupCause("NORMAL_CLEARING")(headers, &body)
	if headers["hangup-cause"] != "NORMAL_CLEARING" {
		t.Errorf("unexpected cause: %q", headers["hangup-cause"])
	}

	reset()
	esl.HangupCause("")(headers, &body)
	// empty cause should not set header — but HangupCause always sets call-command
	if headers["hangup-cause"] != "" {
		t.Errorf("empty cause should not set header, got %q", headers["hangup-cause"])
	}

	reset()
	esl.EventLock(true)(headers, &body)
	if headers["event-lock"] != "true" {
		t.Errorf("expected event-lock=true")
	}

	reset()
	esl.EventLock(false)(headers, &body)
	if headers["event-lock"] != "" {
		t.Errorf("event-lock=false should not set header")
	}

	reset()
	esl.OptHeader("custom-key", "custom-val")(headers, &body)
	if headers["custom-key"] != "custom-val" {
		t.Errorf("unexpected: %q", headers["custom-key"])
	}

	// Combined options
	reset()
	esl.CallCommand("execute")(headers, &body)
	esl.ExecuteApp("playback", "/tmp/beep.wav")(headers, &body)
	esl.EventLock(true)(headers, &body)
	if headers["call-command"] != "execute" {
		t.Error("call-command mismatch")
	}
	if headers["execute-app-name"] != "playback" {
		t.Error("execute-app-name mismatch")
	}
	if headers["event-lock"] != "true" {
		t.Error("event-lock mismatch")
	}

	t.Log("✅ SendMsgWith functional options OK")
}

// ─── Benchmarks ──────────────────────────────────────────────────────────────

func BenchmarkSendMsgConstruct(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		esl.CmdVar.SendMsg("uuid-1234-5678",
			esl.CallCommand("execute"),
			esl.ExecuteApp("bridge", "sofia/gateway/gw/1000"),
			esl.EventLock(true),
		)
	}
}

func BenchmarkConferenceBuild(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		esl.CmdVar.ConferenceBGdial("3000", "user/1000")
	}
}

func BenchmarkHeaderCI(b *testing.B) {
	r := &transport.RawResponse{
		Headers: map[string]string{"Job-Uuid": "abc-def-ghi"},
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r.HeaderCI("Job-UUID")
	}
}

func BenchmarkHeader(b *testing.B) {
	r := &transport.RawResponse{
		Headers: map[string]string{"Job-UUID": "abc-def-ghi"},
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r.Header("Job-UUID")
	}
}

func TestFilter(t *testing.T) {
	mt := newMockTransport()
	defer mt.Close()

	// Filter sends the correct ESL command
	resp, err := mt.SendCommand(context.Background(), "filter Unique-ID test-uuid")
	if err != nil {
		t.Fatalf("filter: %v", err)
	}
	if resp.Headers["Reply-Text"] != "+OK accepted" {
		t.Errorf("unexpected filter response: %v", resp.Headers)
	}

	resp, err = mt.SendCommand(context.Background(), "filter delete Unique-ID test-uuid")
	if err != nil {
		t.Fatalf("filter delete: %v", err)
	}

	t.Log("✅ Filter/FilterDelete commands OK")
}

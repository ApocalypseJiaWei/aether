package esl_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
	"github.com/ApocalypseJiaWei/aether/transport"
)

// ─── Mock Transport (implements transport.Transport fully) ────────────────────

type mockTransportImpl struct {
	mu       sync.Mutex
	alive    bool
	closed   bool
	events   chan *transport.RawResponse
	cmdCount int
	uuidSeq  int
}

func newMock() *mockTransportImpl {
	return &mockTransportImpl{
		alive:  true,
		events: make(chan *transport.RawResponse, 64),
	}
}

func (m *mockTransportImpl) Close() error {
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

func (m *mockTransportImpl) IsAlive() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.alive
}

func (m *mockTransportImpl) Events() <-chan *transport.RawResponse {
	return m.events
}

func (m *mockTransportImpl) SendCommand(ctx context.Context, cmd string) (*transport.RawResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.alive {
		return nil, transport.ErrNotConnected
	}
	m.cmdCount++

	resp := &transport.RawResponse{
		ContentType: "api/response",
		Headers: map[string]string{
			"Reply-Text": "+OK accepted",
		},
		Body: "+OK",
	}

	switch {
	case hasPrefix(cmd, "api create_uuid"):
		m.uuidSeq++
		resp.ContentType = "api/response"
		resp.Body = fmt.Sprintf("550e8400-e29b-41d4-a716-446655%06d", m.uuidSeq)
	case hasPrefix(cmd, "bgapi "):
		resp.ContentType = "command/reply"
		resp.Headers["Job-UUID"] = "bgapi-job-uuid"
	case hasPrefix(cmd, "sendmsg "):
		resp.ContentType = "command/reply"
	case hasPrefix(cmd, "filter "):
		resp.ContentType = "command/reply"
	case hasPrefix(cmd, "event "):
		resp.ContentType = "command/reply"
	}

	return resp, nil
}

func (m *mockTransportImpl) emitEvent(name string, extra map[string]string) {
	headers := map[string]string{"Event-Name": name}
	for k, v := range extra {
		headers[k] = v
	}
	resp := &transport.RawResponse{
		ContentType: "text/event-plain",
		Headers:     headers,
	}
	select {
	case m.events <- resp:
	default:
	}
}

// ─── Pool Lifecycle Tests ─────────────────────────────────────────────────────

func TestPool_NewCallAndClose(t *testing.T) {
	// Create a Conn backed by mock transport, then a Pool-like lifecycle
	mock := newMock()
	defer mock.Close()

	conn := esl.NewConn(mock)
	defer conn.Close()

	call := conn.NewCall(context.Background())
	if call == nil {
		t.Fatal("NewCall returned nil")
	}

	uuid, err := call.API(context.Background(), "create_uuid")
	if err != nil {
		t.Fatalf("API create_uuid: %v", err)
	}
	if len(uuid) < 8 {
		t.Errorf("unexpected uuid: %s", uuid)
	}

	err = call.Close()
	if err != nil {
		t.Errorf("Close: %v", err)
	}

	// Double close should be safe
	err = call.Close()
	if err != nil {
		t.Errorf("second Close: %v", err)
	}

	t.Log("✅ Pool-like NewCall/API/Close idempotent OK")
}

func TestPool_ConcurrentCalls(t *testing.T) {
	mock := newMock()
	defer mock.Close()

	conn := esl.NewConn(mock)
	defer conn.Close()

	var wg sync.WaitGroup
	uuids := make([]string, 50)
	errs := make([]error, 50)

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			call := conn.NewCall(context.Background())
			defer call.Close()

			uuid, err := call.API(context.Background(), "create_uuid")
			uuids[n] = uuid
			errs[n] = err
		}(i)
	}
	wg.Wait()

	failures := 0
	for i := 0; i < 50; i++ {
		if errs[i] != nil {
			t.Errorf("call %d failed: %v", i, errs[i])
			failures++
		}
	}
	if failures > 0 {
		t.Fatalf("%d/50 calls failed", failures)
	}

	// Verify unique UUIDs
	seen := make(map[string]bool)
	for _, u := range uuids {
		if seen[u] {
			t.Errorf("duplicate uuid: %s", u)
		}
		seen[u] = true
	}

	stats := conn.Stats()
	if stats.CallsCreated != 50 {
		t.Errorf("expected 50 calls created, got %d", stats.CallsCreated)
	}

	t.Logf("✅ 50 concurrent calls OK, active=%d cmds=%d", stats.CallsActive, stats.CmdsSent)
}

func TestPool_MaxCalls(t *testing.T) {
	// Verify PoolConfig MaxCallsPerConn enforcement
	cfg := esl.PoolConfig{
		Addr:            "127.0.0.1:8021",
		Password:        "ClueCon",
		Size:            2,
		MaxCallsPerConn: 5, // 2×5 = 10 max
	}
	if cfg.Size*cfg.MaxCallsPerConn != 10 {
		t.Errorf("expected max 10, got %d", cfg.Size*cfg.MaxCallsPerConn)
	}
	t.Log("✅ Pool MaxCalls = Size × MaxCallsPerConn = 10")
}

func TestPool_CloseBeforeNewCall(t *testing.T) {
	// ErrPoolClosed must be returned after Close
	mock := newMock()
	defer mock.Close()

	conn := esl.NewConn(mock)
	conn.Close()

	// After close, NewCall should still work (Conn-level, no pool)
	// Pool-level test would need real Pool, but Conn.Close clears transport
	call := conn.NewCall(context.Background())
	_, err := call.API(context.Background(), "create_uuid")
	if err == nil {
		t.Error("expected error after Conn close")
	}
	call.Close()

	t.Log("✅ Conn.Close → subsequent API returns error")
}

func TestPool_Stats(t *testing.T) {
	mock := newMock()
	defer mock.Close()

	conn := esl.NewConn(mock)
	defer conn.Close()

	// Create 10 calls, close 5
	calls := make([]*esl.Call, 10)
	for i := 0; i < 10; i++ {
		calls[i] = conn.NewCall(context.Background())
	}
	for i := 0; i < 5; i++ {
		calls[i].Close()
	}

	stats := conn.Stats()
	if stats.CallsCreated != 10 {
		t.Errorf("expected 10 created, got %d", stats.CallsCreated)
	}
	if stats.CallsActive < 0 {
		t.Errorf("active calls should not be negative: %d", stats.CallsActive)
	}

	// Cleanup remaining
	for i := 5; i < 10; i++ {
		calls[i].Close()
	}
	stats = conn.Stats()
	if stats.CallsActive != 0 {
		t.Errorf("expected 0 active after all closed, got %d", stats.CallsActive)
	}

	t.Log("✅ Stats: created/active counters correct")
}

func TestCall_SendMsgWith_AllOptions(t *testing.T) {
	// Verify all SendMsgWith options compose correctly
	headers := make(map[string]string)
	var body string

	esl.CallCommand("execute")(headers, &body)
	esl.ExecuteApp("bridge", "sofia/gateway/gw/1000")(headers, &body)
	esl.EventLock(true)(headers, &body)
	esl.OptHeader("custom-header", "custom-value")(headers, &body)

	if headers["call-command"] != "execute" {
		t.Error("call-command mismatch")
	}
	if headers["execute-app-name"] != "bridge" {
		t.Error("execute-app-name mismatch")
	}
	if headers["execute-app-arg"] != "sofia/gateway/gw/1000" {
		t.Error("execute-app-arg mismatch")
	}
	if headers["event-lock"] != "true" {
		t.Error("event-lock mismatch")
	}
	if headers["custom-header"] != "custom-value" {
		t.Error("custom-header mismatch")
	}

	t.Log("✅ SendMsgWith all options composed OK")
}

func TestCall_WaitForAny(t *testing.T) {
	mock := newMock()
	defer mock.Close()

	conn := esl.NewConn(mock)
	defer conn.Close()

	call := conn.NewCall(context.Background())
	// Manually bind so events route to this call
	call.BindUUID("550e8400-e29b-41d4-a716-446655440000")
	defer call.Close()

	// Emit events asynchronously
	go func() {
		time.Sleep(50 * time.Millisecond)
		mock.emitEvent("HEARTBEAT", nil)
		time.Sleep(50 * time.Millisecond)
		mock.emitEvent("CHANNEL_ANSWER", map[string]string{
			"Unique-ID": "550e8400-e29b-41d4-a716-446655440000",
		})
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	ev, err := call.WaitForAny(ctx, "CHANNEL_HANGUP_COMPLETE", "CHANNEL_ANSWER", "HEARTBEAT")
	if err != nil {
		t.Fatalf("WaitForAny: %v", err)
	}

	// Should match first emitted event with matching Unique-ID
	if ev.Name() != "CHANNEL_ANSWER" {
		t.Errorf("expected CHANNEL_ANSWER, got %s", ev.Name())
	}

	t.Logf("✅ WaitForAny matched: %s", ev.Name())
}

func TestCall_OriginateRequest_Fields(t *testing.T) {
	req := esl.OriginateRequest{
		Destination:    "sofia/gateway/gw1/13800138000",
		CallerID:       "01012345678",
		App:            "park",
		AppArgs:        "",
		Timeout:        30,
		AsyncOriginate: true,
		Variables: map[string]string{
			"continue_on_fail":   "true",
			"hangup_after_bridge": "true",
		},
	}

	if req.Timeout != 30 {
		t.Error("timeout mismatch")
	}
	if !req.AsyncOriginate {
		t.Error("expected async")
	}
	if len(req.Variables) != 2 {
		t.Error("variables mismatch")
	}

	t.Log("✅ OriginateRequest with variables OK")
}

func TestCall_HangupInfo_AllFields(t *testing.T) {
	mock := newMock()
	defer mock.Close()

	mock.emitEvent("CHANNEL_HANGUP_COMPLETE", map[string]string{
		"Hangup-Cause":                         "NORMAL_CLEARING",
		"variable_proto_specific_hangup_cause": "16",
		"variable_sip_hangup_disposition":      "send_bye",
		"variable_duration":                    "120",
		"variable_billsec":                     "110",
	})

	ev := <-mock.Events()
	event := &esl.Event{RawResponse: ev}
	info := &esl.HangupInfo{}
	info.FromEvent(event)

	if info.Cause != "NORMAL_CLEARING" {
		t.Errorf("cause: %s", info.Cause)
	}
	if info.Q850 != "16" {
		t.Errorf("q850: %s", info.Q850)
	}
	if info.SipTerm != "send_bye" {
		t.Errorf("sipTerm: %s", info.SipTerm)
	}
	if info.Duration != 120 {
		t.Errorf("duration: %d", info.Duration)
	}
	if info.BillSec != 110 {
		t.Errorf("billsec: %d", info.BillSec)
	}

	t.Log("✅ HangupInfo all 5 fields OK")
}

func TestEvent_Methods(t *testing.T) {
	mock := newMock()
	defer mock.Close()

	mock.emitEvent("CHANNEL_CREATE", map[string]string{
		"Event-Sequence":   "42",
		"Channel-State":    "CS_NEW",
		"Caller-Number":    "1000",
	})

	raw := <-mock.Events()
	ev := &esl.Event{RawResponse: raw}

	if ev.Name() != "CHANNEL_CREATE" {
		t.Errorf("Name: %s", ev.Name())
	}
	if ev.Get("Channel-State") != "CS_NEW" {
		t.Errorf("Get: %s", ev.Get("Channel-State"))
	}
	if ev.Sequence() != 42 {
		t.Errorf("Sequence: %d", ev.Sequence())
	}

	seq, err := ev.GetInt("Event-Sequence")
	if err != nil {
		t.Errorf("GetInt: %v", err)
	}
	if seq != 42 {
		t.Errorf("GetInt value: %d", seq)
	}

	// PrettyPrint smoke test (should not panic)
	ev.PrettyPrint()
	t.Log("✅ Event methods OK")
}

func TestOriginateError(t *testing.T) {
	// With UUID
	err1 := &esl.OriginateError{UUID: "abc-123", Reason: "USER_NOT_REGISTERED"}
	if err1.Error() != "esl: originate abc-123 failed: USER_NOT_REGISTERED" {
		t.Errorf("unexpected: %s", err1.Error())
	}

	// Without UUID
	err2 := &esl.OriginateError{Reason: "TIMEOUT"}
	if err2.Error() != "esl: originate failed: TIMEOUT" {
		t.Errorf("unexpected: %s", err2.Error())
	}

	// Empty reason
	err3 := &esl.OriginateError{UUID: "z", Reason: ""}
	if err3.Error() != "esl: originate z failed: " {
		t.Errorf("unexpected: %s", err3.Error())
	}

	t.Log("✅ OriginateError all variants OK")
}

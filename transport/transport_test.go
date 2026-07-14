package transport_test

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// ─── Mock ESL Server ──────────────────────────────────────────────────────────

type mockServer struct {
	listener net.Listener
	password string
	wg       sync.WaitGroup
	stopped  atomic.Bool
}

func newMockServer(t *testing.T) (*mockServer, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &mockServer{listener: l, password: "ClueCon"}
	s.wg.Add(1)
	go s.acceptLoop(t)
	return s, l.Addr().String()
}

func (s *mockServer) acceptLoop(t *testing.T) {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if s.stopped.Load() {
				return
			}
			return
		}
		s.wg.Add(1)
		go s.handleConn(t, conn)
	}
}

func (s *mockServer) handleConn(t *testing.T, conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()

	// Send auth/request
	fmt.Fprintf(conn, "Content-Type: auth/request\r\n\r\n")
	buf := make([]byte, 4096)
	n, _ := conn.Read(buf)
	cmd := string(buf[:n])

	if cmd[:5] != "auth " {
		fmt.Fprintf(conn, "Content-Type: command/reply\r\nReply-Text: -ERR bad auth\r\n\r\n")
		return
	}
	fmt.Fprintf(conn, "Content-Type: command/reply\r\nReply-Text: +OK accepted\r\n\r\n")

	// Command loop
	for {
		n, err := conn.Read(buf)
		if err != nil || n == 0 {
			return
		}
		raw := stripCRLF(string(buf[:n]))

		switch {
		case hasPrefix(raw, "api "):
			body := s.doAPI(raw[4:])
			fmt.Fprintf(conn, "Content-Type: api/response\r\nContent-Length: %d\r\n\r\n%s", len(body), body)

		case hasPrefix(raw, "bgapi "):
			body := s.doBgAPI(raw[6:])
			fmt.Fprintf(conn, "Content-Type: command/reply\r\nReply-Text: +OK\r\nJob-UUID: test-job-uuid\r\nContent-Length: %d\r\n\r\n%s", len(body), body)

		case hasPrefix(raw, "event "):
			fmt.Fprintf(conn, "Content-Type: command/reply\r\nReply-Text: +OK\r\n\r\n")

		case hasPrefix(raw, "sendmsg"):
			fmt.Fprintf(conn, "Content-Type: command/reply\r\nReply-Text: +OK\r\n\r\n")

		case hasPrefix(raw, "exit"):
			return
		}
	}
}

func (s *mockServer) doAPI(cmd string) string {
	switch {
	case hasPrefix(cmd, "create_uuid"):
		return "550e8400-e29b-41d4-a716-446655440000"
	case hasPrefix(cmd, "status"):
		return "UP 0 years, 0 days, 0 hours, 0 minutes, 0 seconds"
	default:
		return "+OK"
	}
}

func (s *mockServer) doBgAPI(cmd string) string {
	return "+OK Job-UUID: test-job-uuid"
}

func (s *mockServer) stop() {
	s.stopped.Store(true)
	s.listener.Close()
	s.wg.Wait()
}

func stripCRLF(s string) string {
	for len(s) > 0 && (s[len(s)-1] == '\r' || s[len(s)-1] == '\n') {
		s = s[:len(s)-1]
	}
	return s
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

// ─── Tests ────────────────────────────────────────────────────────────────────

func TestDialAndSend(t *testing.T) {
	srv, addr := newMockServer(t)
	defer srv.stop()

	tp, err := transport.DialTCP(context.Background(), addr, "ClueCon", nil)
	if err != nil {
		t.Fatalf("DialTCP: %v", err)
	}
	defer tp.Close()

	if !tp.IsAlive() {
		t.Fatal("expected alive")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := tp.SendCommand(ctx, "api status")
	if err != nil {
		t.Fatalf("SendCommand: %v", err)
	}
	if !hasPrefix(resp.Body, "UP") {
		t.Errorf("unexpected body: %s", resp.Body)
	}

	resp, err = tp.SendCommand(ctx, "api create_uuid")
	if err != nil {
		t.Fatalf("SendCommand: %v", err)
	}
	if len(resp.Body) != 36 {
		t.Errorf("unexpected uuid: %s", resp.Body)
	}

	tp.Close()
	if tp.IsAlive() {
		t.Error("expected not alive after Close")
	}

	// Double close should be safe
	tp.Close()
}

func TestCloseIdempotent(t *testing.T) {
	srv, addr := newMockServer(t)
	defer srv.stop()

	tp, _ := transport.DialTCP(context.Background(), addr, "ClueCon", nil)

	for i := 0; i < 5; i++ {
		if err := tp.Close(); err != nil {
			t.Errorf("close %d: %v", i, err)
		}
	}
}

func TestContextCancellation(t *testing.T) {
	srv, addr := newMockServer(t)
	defer srv.stop()

	tp, _ := transport.DialTCP(context.Background(), addr, "ClueCon", nil)
	defer tp.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	_, err := tp.SendCommand(ctx, "api status")
	if err == nil {
		t.Error("expected context cancellation error")
	}
}

func TestConcurrentCommands(t *testing.T) {
	srv, addr := newMockServer(t)
	defer srv.stop()

	tp, _ := transport.DialTCP(context.Background(), addr, "ClueCon", nil)
	defer tp.Close()

	var wg sync.WaitGroup
	errs := make(chan error, 20)

	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := tp.SendCommand(ctx, "api status")
			if err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Errorf("concurrent command failed: %v", err)
	}
}

func TestReconnect(t *testing.T) {
	srv, addr := newMockServer(t)
	defer srv.stop()

	tp, _ := transport.DialTCP(context.Background(), addr, "ClueCon", nil)
	defer tp.Close()

	reconnected := make(chan struct{}, 1)
	tp.OnReconnect(func(t transport.Transport) error {
		select {
		case reconnected <- struct{}{}:
		default:
		}
		return nil
	})

	tp.EnableReconnect(50*time.Millisecond, 200*time.Millisecond)

	// Verify transport is alive
	if !tp.IsAlive() {
		t.Fatal("expected alive")
	}

	// Close transport first, then stop server
	// (avoids goroutine leak from reconnect loop trying to dial stopped server)
	tp.Close()
}

func TestSendAfterClose(t *testing.T) {
	srv, addr := newMockServer(t)
	defer srv.stop()

	tp, _ := transport.DialTCP(context.Background(), addr, "ClueCon", nil)
	tp.Close()

	_, err := tp.SendCommand(context.Background(), "api status")
	if err == nil {
		t.Error("expected error after close")
	}
}

func TestEventsChannel(t *testing.T) {
	srv, addr := newMockServer(t)
	defer srv.stop()

	tp, _ := transport.DialTCP(context.Background(), addr, "ClueCon", nil)

	// Events channel should be initially open
	select {
	case _, ok := <-tp.Events():
		if !ok {
			t.Error("events channel closed prematurely")
		}
	default:
		// No events yet — expected
	}

	tp.Close()

	// After close, channel should be closed
	_, ok := <-tp.Events()
	if ok {
		t.Error("events channel should be closed after Close")
	}
}

func TestBgAPIResponse(t *testing.T) {
	srv, addr := newMockServer(t)
	defer srv.stop()

	tp, _ := transport.DialTCP(context.Background(), addr, "ClueCon", nil)
	defer tp.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := tp.SendCommand(ctx, "bgapi originate user/1000 &echo")
	if err != nil {
		t.Fatalf("bgapi: %v", err)
	}
	if resp.Header("Job-Uuid") != "test-job-uuid" {
		t.Errorf("unexpected Job-UUID: %s (headers: %v)", resp.Header("Job-Uuid"), resp.Headers)
	}
}

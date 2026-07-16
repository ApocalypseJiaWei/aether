// Package transport provides compatibility with the existing eventsocket.go API.
//
// This file maps the new Transport types to the legacy Connection/Event types
// used by existing code (nmg_crm/service.go, session.go, etc.).
//
// Usage:
//
//	// New code:
//	t, _ := transport.DialTCP(ctx, "127.0.0.1:8021", "ClueCon", nil)
//	resp, _ := t.SendCommand(ctx, "api status")
//
//	// Legacy code continues to work unchanged:
//	conn, _ := freeswitch.Dial("127.0.0.1:8021", "ClueCon")
//	ev, _ := conn.Send("api status")
package transport

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// ─── Legacy compatibility types ───────────────────────────────────────────────

// Event wraps RawResponse for backward compatibility with eventsocket.go's Event type.
type Event struct {
	*RawResponse
}

// Name returns the Event-Name header value.
func (e *Event) Name() string { return e.Header("Event-Name") }

// Sequence returns the Event-Sequence header as int.
func (e *Event) Sequence() int {
	if s := e.Header("Event-Sequence"); s != "" {
		var n int
		fmt.Sscanf(s, "%d", &n)
		return n
	}
	return 0
}

// Get returns the header value for key (case-insensitive).
func (e *Event) Get(key string) string { return e.HeaderCI(key) }

// GetInt returns the header value for key as int.
func (e *Event) GetInt(key string) (int, error) {
	var n int
	_, err := fmt.Sscanf(e.Header(key), "%d", &n)
	return n, err
}

// PrettyPrint formats the event for human reading.
func (e *Event) PrettyPrint() {
	fmt.Printf("Event: %s\n", e.Name())
	for k, v := range e.Headers {
		if k != "Event-Name" {
			fmt.Printf("  %s: %s\n", k, v)
		}
	}
	if e.Body != "" {
		fmt.Printf("  [Body]: %s\n", e.Body)
	}
}

// MarshalJSON implements json.Marshaler.
func (e *Event) MarshalJSON() ([]byte, error) {
	m := make(map[string]interface{}, len(e.Headers)+1)
	for k, v := range e.Headers {
		m[k] = v
	}
	if e.Body != "" {
		m["body"] = e.Body
	}
	return json.Marshal(m)
}

// ─── Legacy adapter for eventsocket.go API ────────────────────────────────────

// hasRemoteAddr is an optional interface that transports can implement
// to expose their remote address.
type hasRemoteAddr interface {
	RemoteAddr() string
}

// LegacyConn wraps a Transport to provide the eventsocket.go Connection API.
//
// This allows existing code using Connection.Send(), Connection.SendMsg(),
// Connection.ReadEvent(), etc. to work with the new Transport.
type LegacyConn struct {
	Transport
	remoteAddr   string
	legacyCmdCh chan *Event
	legacyAPICh chan *Event
}

// NewLegacyConn wraps a Transport for legacy compatibility.
func NewLegacyConn(t Transport) *LegacyConn {
	addr := ""
	if ra, ok := t.(hasRemoteAddr); ok {
		addr = ra.RemoteAddr()
	}
	return &LegacyConn{
		Transport:    t,
		remoteAddr:   addr,
		legacyCmdCh:  make(chan *Event),
		legacyAPICh:  make(chan *Event),
	}
}

// RemoteAddr returns the remote address of the underlying connection.
func (c *LegacyConn) RemoteAddr() string {
	return c.remoteAddr
}

// Send sends a command and returns the response as a legacy Event.
//
// Panics: this is a compatibility shim; prefer SendCommand() in new code.
func (c *LegacyConn) Send(command string) (*Event, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	resp, err := c.SendCommand(ctx, command)
	if err != nil {
		return nil, err
	}
	return &Event{RawResponse: resp}, nil
}

// SendMsg sends a sendmsg command. Legacy compatibility.
func (c *LegacyConn) SendMsg(uuid string, headers map[string]string, body string) (*Event, error) {
	cmd := buildSendMsg(uuid, headers, body)
	return c.Send("sendmsg " + cmd)
}

// ReadEvent reads the next event. Legacy compatibility.
func (c *LegacyConn) ReadEvent() (*Event, error) {
	evt, ok := <-c.Events()
	if !ok {
		return nil, ErrClosed
	}
	return &Event{RawResponse: evt}, nil
}

// Execute sends an execute command. Legacy compatibility.
func (c *LegacyConn) Execute(app, arg string, lock bool) (*Event, error) {
	cmd := fmt.Sprintf("sendmsg\ncall-command: execute\nexecute-app-name: %s\nexecute-app-arg: %s", app, arg)
	if lock {
		cmd += "\nevent-lock: true"
	}
	return c.Send(cmd)
}

// ExecuteUUID sends execute to a specific UUID. Legacy compatibility.
func (c *LegacyConn) ExecuteUUID(uuid, app, arg string) (*Event, error) {
	return c.SendMsg(uuid, map[string]string{
		"call-command":     "execute",
		"execute-app-name": app,
		"execute-app-arg":  arg,
	}, "")
}

// Close closes the transport. Legacy compatibility.
func (c *LegacyConn) Close() {
	c.Transport.Close()
}

func buildSendMsg(uuid string, headers map[string]string, body string) string {
	s := uuid
	for k, v := range headers {
		s += fmt.Sprintf("\n%s: %s", k, v)
	}
	if body != "" {
		s += "\n\n" + body
	}
	return s
}

// ─── Context helpers ──────────────────────────────────────────────────────────

// Background is a convenience context with a reasonable timeout.
func Background() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 30*time.Second)
}

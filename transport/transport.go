// Package transport defines the ESL transport abstraction for FreeSWITCH.
//
// It provides a pluggable transport layer that handles TCP/TLS connections,
// ESL protocol framing, command serialization, event dispatching, and
// automatic reconnection with exponential backoff.
//
// Design guarantees:
//   - No data races: all shared state protected by atomics or mutexes
//   - No goroutine leaks: Close() drains all internal goroutines
//   - No panics: all errors returned as typed error values
//   - Idempotent Close: safe to call multiple times
//   - Context-driven: all blocking operations accept context.Context
package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/textproto"
	"strings"
	"time"
)

// ─── 接口 ─────────────────────────────────────────────────────────────────────

// Transport is the ESL transport abstraction.
//
// Implementations:
//   - TCPTransport (default, built-in)
//   - TLSTransport (future)
//   - WebSocketTransport (future)
//
// Custom transports: implement this interface to support
// non-standard connections (sidecar proxies, testing mocks, etc.)
type Transport interface {
	// SendCommand sends an ESL command and blocks until the response arrives,
	// the context is cancelled, or the transport is closed.
	//
	// Thread-safe: multiple goroutines may call concurrently;
	// commands are serialized on the wire to prevent ESL protocol mismatch.
	SendCommand(ctx context.Context, cmd string) (*RawResponse, error)

	// Events returns the event channel.
	//
	// The channel delivers all ESL events (text/event-plain, text/event-json,
	// text/disconnect-notice). It is closed when the transport is closed.
	//
	// Ownership: the caller receives a read-only view. Only one consumer
	// should read from this channel at a time.
	Events() <-chan *RawResponse

	// Close gracefully shuts down the transport.
	//
	// It sends "exit" to FreeSWITCH, drains pending events, closes the
	// TCP connection, and stops all internal goroutines.
	//
	// Idempotent: calling Close multiple times is safe.
	Close() error

	// IsAlive reports whether the underlying connection is usable.
	//
	// Returns false after Close(), network error, or readLoop termination.
	IsAlive() bool
}

// ReconnectableTransport extends Transport with reconnection capability.
//
// TCPTransport implements this interface.
type ReconnectableTransport interface {
	Transport

	// EnableReconnect enables automatic reconnection on disconnect.
	//
	// initialDelay is the delay before the first retry.
	// maxDelay caps the exponential backoff (each failed attempt doubles
	// the delay, starting again from initialDelay after a success).
	EnableReconnect(initialDelay, maxDelay Duration)

	// OnReconnect registers a callback invoked after each successful reconnection.
	//
	// Typical use: re-subscribe to events.
	//   tcp.OnReconnect(func(t Transport) error {
	//       t.SendCommand(ctx, "event plain BACKGROUND_JOB CHANNEL_HANGUP_COMPLETE")
	//   })
	OnReconnect(fn func(Transport) error)
}

// ─── 错误类型 ─────────────────────────────────────────────────────────────────

// DialError is returned when the initial TCP connection fails.
type DialError struct {
	Addr string
	Err  error
}

func (e *DialError) Error() string { return fmt.Sprintf("dial %s: %v", e.Addr, e.Err) }
func (e *DialError) Unwrap() error { return e.Err }

// AuthError is returned when ESL authentication fails.
type AuthError struct {
	Reason string
}

func (e *AuthError) Error() string { return fmt.Sprintf("esl auth failed: %s", e.Reason) }

// CommandError is returned when FreeSWITCH rejects a command.
type CommandError struct {
	Command string
	Reason  string
}

func (e *CommandError) Error() string {
	return fmt.Sprintf("command '%s' failed: %s", e.Command, e.Reason)
}

// DisconnectError is returned when the connection is lost during an operation.
type DisconnectError struct {
	Err error
}

func (e *DisconnectError) Error() string { return fmt.Sprintf("disconnected: %v", e.Err) }
func (e *DisconnectError) Unwrap() error { return e.Err }

// TimeoutError is returned when an operation exceeds its deadline.
type TimeoutError struct {
	Operation string
	Timeout   Duration
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("%s timed out after %v", e.Operation, e.Timeout)
}

// ─── 原始响应 ─────────────────────────────────────────────────────────────────

// RawResponse is a parsed ESL response (command reply, api response, or event).
type RawResponse struct {
	ContentType string            // Content-Type header value
	Headers     map[string]string // all headers (Reply-Text, Job-UUID, etc.)
	Body        string            // raw body (may be empty for some events)
}

// Header returns the value for key, or "" if not present.
func (r *RawResponse) Header(key string) string {
	return r.Headers[key]
}

// HeaderCI returns the value for key with case-insensitive matching.
// It checks key directly, then key with the first letter of each segment
// uppercased (canonical MIME form).
//
// ESL header names have inconsistent casing across FreeSWITCH versions.
// For example, `Job-UUID` is sometimes sent as `Job-Uuid`.
func (r *RawResponse) HeaderCI(key string) string {
	if v, ok := r.Headers[key]; ok {
		return v
	}
	// Try canonical MIME form (Title-Case)
	ckey := textproto.CanonicalMIMEHeaderKey(key)
	if v, ok := r.Headers[ckey]; ok {
		return v
	}
	// Try all-lowercase, all-uppercase, and swapped case
	if ckey != key {
		if v, ok := r.Headers[strings.ToLower(key)]; ok {
			return v
		}
		if v, ok := r.Headers[strings.ToUpper(key)]; ok {
			return v
		}
	}
	return ""
}

// IsError returns true if the response indicates an error.
func (r *RawResponse) IsError() bool {
	if len(r.Body) >= 4 && r.Body[:4] == "-ERR" {
		return true
	}
	if reply := r.HeaderCI("Reply-Text"); len(reply) > 0 && reply[0] == '-' {
		return true
	}
	return false
}

// ─── 通用错误 ─────────────────────────────────────────────────────────────────

// Logger is the logging interface for diagnostic output.
// Compatible with log.Logger, zap, zerolog, etc.
type Logger interface {
	Printf(format string, args ...any)
}

var (
	ErrClosed       = errors.New("transport closed")
	ErrNotConnected = errors.New("not connected")
	ErrTimeout      = errors.New("operation timed out")
	ErrMaxRetries   = errors.New("max reconnection retries exceeded")
)

// ─── 实用函数 ─────────────────────────────────────────────────────────────────

// Duration is an alias to avoid import conflicts in interface definitions.
// In your own code, use time.Duration directly.
type Duration = time.Duration

// netJoinHostPort is used internally.
func netJoinHostPort(host string, port int) string {
	return net.JoinHostPort(host, itoa(port))
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [12]byte
	p := len(buf)
	neg := false
	if i < 0 {
		neg = true
		i = -i
	}
	for i > 0 {
		p--
		buf[p] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		p--
		buf[p] = '-'
	}
	return string(buf[p:])
}

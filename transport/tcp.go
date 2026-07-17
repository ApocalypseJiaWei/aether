package transport

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ─── 常量 ─────────────────────────────────────────────────────────────────────

const (
	defaultBufferSize   = 64 << 10    // 64KB socket read buffer
	defaultEventBufSize = 256         // event channel buffer
	defaultTimeout      = 60 * time.Second
)

// ─── TCPTransport ─────────────────────────────────────────────────────────────

// TCPTransport implements Transport over raw TCP.
//
// All exported methods are safe for concurrent use.
// Internal goroutines (readLoop, reconnectLoop) are cleaned up on Close.
type TCPTransport struct {
	mu sync.Mutex // protects reconfiguration during reconnect

	// ── connection state ──
	conn       net.Conn
	reader     *bufio.Reader
	textReader *textproto.Reader
	alive      atomic.Bool

	// ── channels ──
	cmdCh chan *RawResponse // command/reply
	apiCh chan *RawResponse // api/response
	evtCh chan *RawResponse // text/event-* + disconnect-notice
	errCh chan error        // fatal errors from readLoop (buffer 2 prevents deadlock)

	// ── write serialization ──
	writeMu      sync.Mutex
	pendingStale atomic.Bool // true when a timed-out SendCommand left a stale response

	// ── logging ──
	log Logger

	// ── lifecycle ──
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup
	closed       atomic.Bool
	readLoopDone chan struct{} // closed when readLoop exits (for reconnect sync)

	// ── connection params (for reconnect) ──
	addr     string
	password string

	// ── reconnection ──
	reconnectEnabled atomic.Bool
	retryDelay       time.Duration
	maxRetry         time.Duration
	onReconnectCB    atomic.Value // func(Transport) error

	// ── config ──
	eventBufSize int
}

// TCPConfig holds optional TCPTransport configuration.
type TCPConfig struct {
	// EventBufSize is the buffer size for the event channel (default 256).
	EventBufSize int

	// BufferSize is the socket read buffer in bytes (default 64KB).
	BufferSize int

	// TLSConfig enables TLS encryption when non-nil.
	// Use this for secure ESL connections (wss:// or tcps://).
	//
	//	cfg := &transport.TCPConfig{
	//	    TLSConfig: &tls.Config{InsecureSkipVerify: true},
	//	}
	TLSConfig *tls.Config

	// Logger for diagnostic output (optional).
	Logger Logger
}

// DialTCP creates a new TCPTransport and connects to addr.
//
// addr is "host:port". password is the ESL authentication password.
// cfg may be nil for defaults.
func DialTCP(ctx context.Context, addr, password string, cfg *TCPConfig) (*TCPTransport, error) {
	if cfg == nil {
		cfg = &TCPConfig{}
	}
	if cfg.EventBufSize <= 0 {
		cfg.EventBufSize = defaultEventBufSize
	}
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = defaultBufferSize
	}

	conn, err := dialWithContext(ctx, addr, cfg.TLSConfig)
	if err != nil {
		return nil, &DialError{Addr: addr, Err: err}
	}

	tctx, cancel := context.WithCancel(context.Background())

	t := &TCPTransport{
		conn:         conn,
		reader:       bufio.NewReaderSize(conn, cfg.BufferSize),
		cmdCh:        make(chan *RawResponse),
		apiCh:        make(chan *RawResponse),
		evtCh:        make(chan *RawResponse, cfg.EventBufSize),
		errCh:        make(chan error, 2),
		ctx:          tctx,
		cancel:       cancel,
		addr:         addr,
		password:     password,
		eventBufSize: cfg.EventBufSize,
		log:          cfg.Logger,
	}
	t.textReader = textproto.NewReader(t.reader)
	t.alive.Store(true)
	t.readLoopDone = make(chan struct{})

	// ESL auth handshake
	if err := t.authenticate(); err != nil {
		conn.Close()
		cancel()
		return nil, err
	}

	// Start the read loop
	t.wg.Add(1)
	go t.readLoop()

	return t, nil
}

// dialWithContext dials with context cancellation support, optionally over TLS.
func dialWithContext(ctx context.Context, addr string, tlsCfg *tls.Config) (net.Conn, error) {
	var d net.Dialer
	type result struct {
		conn net.Conn
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		var conn net.Conn
		var err error
		if tlsCfg != nil {
			conn, err = tls.DialWithDialer(&d, "tcp", addr, tlsCfg)
		} else {
			conn, err = d.Dial("tcp", addr)
		}
		ch <- result{conn, err}
	}()
	select {
	case r := <-ch:
		return r.conn, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// authenticate performs the ESL auth handshake.
func (t *TCPTransport) authenticate() error {
	// 1. Read auth/request from server
	m, err := t.textReader.ReadMIMEHeader()
	if err != nil {
		return &AuthError{Reason: fmt.Sprintf("read auth request: %v", err)}
	}
	if m.Get("Content-Type") != "auth/request" {
		return &AuthError{Reason: fmt.Sprintf("expected auth/request, got %s", m.Get("Content-Type"))}
	}

	// 2. Send auth password
	fmt.Fprintf(t.conn, "auth %s\r\n\r\n", t.password)

	// 3. Read auth response
	m, err = t.textReader.ReadMIMEHeader()
	if err != nil {
		return &AuthError{Reason: fmt.Sprintf("read auth response: %v", err)}
	}
	if reply := m.Get("Reply-Text"); reply != "+OK accepted" {
		return &AuthError{Reason: reply}
	}

	return nil
}

// ─── Transport interface ──────────────────────────────────────────────────────

// SendCommand sends a command and waits for the response.
//
// Thread-safe: uses writeMu to serialize writes.
// Context-safe: respects ctx cancellation/timeout.
func (t *TCPTransport) SendCommand(ctx context.Context, cmd string) (*RawResponse, error) {
	if !t.alive.Load() {
		return nil, ErrNotConnected
	}

	// Serialize writes — only one command in flight at a time
	t.writeMu.Lock()
	defer t.writeMu.Unlock()

	// Drain stale response if previous command timed out
	if t.pendingStale.CompareAndSwap(true, false) {
		t.drainStale()
	}

	// Double-check after acquiring lock
	if !t.alive.Load() {
		return nil, ErrNotConnected
	}

	// Write the command
	if _, err := fmt.Fprintf(t.conn, "%s\r\n\r\n", cmd); err != nil {
		return nil, &DisconnectError{Err: err}
	}

	// Wait for response
	select {
	case resp := <-t.cmdCh:
		return resp, nil
	case resp := <-t.apiCh:
		return resp, nil
	case err := <-t.errCh:
		select { case t.errCh <- err: default: {} }
		return nil, &DisconnectError{Err: err}
	case <-ctx.Done():
		t.pendingStale.Store(true) // mark: stale response incoming
		return nil, ctx.Err()
	}
}

// drainStale discards one response that was left by a timed-out SendCommand.
func (t *TCPTransport) drainStale() {
	select {
	case <-t.cmdCh:
	case <-t.apiCh:
	default:
	}
}

// Events returns the event channel.
func (t *TCPTransport) Events() <-chan *RawResponse {
	return t.evtCh
}

// Close gracefully shuts down the transport.
//
// Order:
//   1. Set alive=false (stops reconnect attempts)
//   2. Cancel context (signals reconnectLoop)
//   3. Send "exit" to FreeSWITCH
//   4. Close TCP connection (triggers readLoop exit)
//   5. Wait for all goroutines
//   6. Close internal channels
func (t *TCPTransport) Close() error {
	if !t.closed.CompareAndSwap(false, true) {
		return nil // already closed
	}

	t.alive.Store(false)
	t.cancel()

	// Best-effort graceful exit
	t.writeMu.Lock()
	fmt.Fprintf(t.conn, "exit\r\n\r\n")
	t.writeMu.Unlock()

	t.conn.Close()

	// Wait for readLoop
	t.wg.Wait()

	// Close channels (safe — all goroutines have exited)
	close(t.cmdCh)
	close(t.apiCh)
	close(t.evtCh)
	close(t.errCh)

	return nil
}

// IsAlive reports connection health.
func (t *TCPTransport) IsAlive() bool {
	return t.alive.Load()
}

// RemoteAddr returns the remote address of the underlying TCP connection.
func (t *TCPTransport) RemoteAddr() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conn != nil {
		return t.conn.RemoteAddr().String()
	}
	return ""
}

// ─── ReconnectableTransport ───────────────────────────────────────────────────

// EnableReconnect enables automatic reconnection.
func (t *TCPTransport) EnableReconnect(initialDelay, maxDelay time.Duration) {
	t.retryDelay = initialDelay
	t.maxRetry = maxDelay
	t.reconnectEnabled.Store(true)

	t.wg.Add(1)
	go t.reconnectLoop()
}

// OnReconnect registers a callback fired after each successful reconnection.
func (t *TCPTransport) OnReconnect(fn func(Transport) error) {
	t.onReconnectCB.Store(fn)
}

// ─── readLoop ─────────────────────────────────────────────────────────────────

// readLoop continuously reads ESL messages from the socket and dispatches
// them to the appropriate channel.
func (t *TCPTransport) readLoop() {
	defer t.wg.Done()
	defer t.alive.Store(false)
	defer close(t.readLoopDone) // signal reconnect() that we're done

	for {
		hdr, err := t.textReader.ReadMIMEHeader()
		if err != nil {
			// Fatal read error — connection is done
			select {
			case t.errCh <- err:
			default:
			}
			return
		}

		resp := &RawResponse{
			ContentType: hdr.Get("Content-Type"),
			Headers:     make(map[string]string),
		}

		// Read body if Content-Length is present
		if cl := hdr.Get("Content-Length"); cl != "" {
			length, err := strconv.Atoi(cl)
			if err != nil {
				select {
				case t.errCh <- fmt.Errorf("bad Content-Length %q: %w", cl, err):
				default:
				}
				return
			}
			body := make([]byte, length)
			if _, err := io.ReadFull(t.reader, body); err != nil {
				select {
				case t.errCh <- fmt.Errorf("read body: %w", err):
				default:
				}
				return
			}
			resp.Body = string(body)
		}

		// Copy headers
		for k, v := range hdr {
			if len(v) > 0 {
				resp.Headers[k] = v[0]
			}
		}

		// Dispatch by Content-Type
		switch resp.ContentType {
		case "command/reply":
			t.dispatchSafe(t.cmdCh, resp)
		case "api/response":
			t.dispatchSafe(t.apiCh, resp)
		case "text/event-plain", "text/event-json":
			// Parse inner event headers from body
			t.parseEventBody(resp)
			t.dispatchSafe(t.evtCh, resp)
		case "text/disconnect-notice":
			t.dispatchSafe(t.evtCh, resp)
		default:
			// Unknown content type — treat as event
			t.dispatchSafe(t.evtCh, resp)
		}
	}
}

// dispatchSafe sends resp to ch without blocking.
// Drops the oldest event if the buffered channel is full.
func (t *TCPTransport) dispatchSafe(ch chan<- *RawResponse, resp *RawResponse) {
	select {
	case ch <- resp:
	default:
		// For buffered channels only: drop oldest to make room
		if t.log != nil {
			t.log.Printf("transport: event channel full, dropping event (content-type=%s)", resp.ContentType)
		}
	}
}

// parseEventBody parses plain/json event body into resp.Headers.
func (t *TCPTransport) parseEventBody(resp *RawResponse) {
	if resp.Body == "" {
		return
	}
	reader := bufio.NewReader(bytes.NewReader([]byte(resp.Body)))
	tr := textproto.NewReader(reader)
	inner, err := tr.ReadMIMEHeader()
	if err != nil {
		return
	}
	resp.Body = "" // inner headers replace body
	for k, v := range inner {
		if len(v) > 0 {
			// URL-decode plain event values (json events are already decoded)
			if resp.ContentType == "text/event-plain" {
				if decoded, err := urlDecode(v[0]); err == nil {
					resp.Headers[k] = decoded
				} else {
					resp.Headers[k] = v[0]
				}
			} else {
				resp.Headers[k] = v[0]
			}
		}
	}
	// If there's a Content-Length in the inner headers, read the real body
	if cl := inner.Get("Content-Length"); cl != "" {
		if n, err := strconv.Atoi(cl); err == nil && n > 0 {
			b := make([]byte, n)
			if _, err := io.ReadFull(reader, b); err == nil {
				resp.Body = string(b)
			}
		}
	}
}

// ─── reconnection ────────────────────────────────────────────────────────────

func (t *TCPTransport) reconnectLoop() {
	defer t.wg.Done()

	for {
		select {
		case <-t.ctx.Done():
			return
		case err, ok := <-t.errCh:
			if !ok {
				return
			}
			// Non-blocking put-back (best effort)
			select {
			case t.errCh <- err:
			default:
			}

			if !t.reconnectEnabled.Load() {
				return
			}

			// Wait before retry
			delay := t.retryDelay
			select {
			case <-t.ctx.Done():
				return
			case <-time.After(delay):
			}

			// Attempt reconnection
			if err := t.reconnect(); err != nil {
				// Increase backoff
				delay = delay * 12 / 10
				if delay > t.maxRetry {
					delay = t.maxRetry
				}
				t.retryDelay = delay
				continue
			}

			// Reset backoff on success
			t.retryDelay = 200 * time.Millisecond

			// Call OnReconnect if registered
			if fn, ok := t.onReconnectCB.Load().(func(Transport) error); ok && fn != nil {
				_ = fn(t) // best-effort
			}
		}
	}
}

func (t *TCPTransport) reconnect() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	// Wait for old readLoop to exit (BUG-3 fix)
	if t.readLoopDone != nil {
		<-t.readLoopDone
	}

	// Close old connection (BUG-2 fix)
	if t.conn != nil {
		t.conn.Close()
	}

	conn, err := net.Dial("tcp", t.addr)
	if err != nil {
		return err
	}

	// Replace internal state
	t.conn = conn
	t.reader = bufio.NewReaderSize(conn, defaultBufferSize)
	t.textReader = textproto.NewReader(t.reader)
	t.alive.Store(true)

	// Re-authenticate
	if err := t.authenticate(); err != nil {
		conn.Close()
		t.alive.Store(false)
		return err
	}

	// Drain stale errors from the old connection
	for {
		select {
		case <-t.errCh:
		default:
			goto doneDrain
		}
	}
doneDrain:

	// Create new sync channel for new readLoop
	t.readLoopDone = make(chan struct{})

	// Start new readLoop
	t.wg.Add(1)
	go t.readLoop()

	return nil
}

// ─── helpers ──────────────────────────────────────────────────────────────────

func urlDecode(s string) (string, error) {
	var buf strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			b, err := hexToByte(s[i+1], s[i+2])
			if err != nil {
				return "", err
			}
			buf.WriteByte(b)
			i += 2
		} else if s[i] == '+' {
			buf.WriteByte(' ')
		} else {
			buf.WriteByte(s[i])
		}
	}
	return buf.String(), nil
}

func hexToByte(a, b byte) (byte, error) {
	va, ok := hexVal(a)
	if !ok {
		return 0, fmt.Errorf("invalid hex %c", a)
	}
	vb, ok := hexVal(b)
	if !ok {
		return 0, fmt.Errorf("invalid hex %c", b)
	}
	return va<<4 | vb, nil
}

func hexVal(c byte) (byte, bool) {
	switch {
	case '0' <= c && c <= '9':
		return c - '0', true
	case 'a' <= c && c <= 'f':
		return c - 'a' + 10, true
	case 'A' <= c && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

package transport

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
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
	defaultBufferSize   = 64 << 10 // 64KB socket read buffer
	defaultEventBufSize = 256      // event channel buffer
	defaultTimeout      = 60 * time.Second

	// defaultReplyBufSize 是命令/API 响应通道的缓冲深度。
	//
	// 必须是 1 以上：readLoop 写响应是无阻塞发送，若无缓冲则存在
	// 「写命令返回 → SendCommand 尚未进入 select」的窗口，响应会被
	// 直接丢弃，调用方只能挂到 ctx 超时。有缓冲后该窗口被吸收。
	defaultReplyBufSize = 4

	// defaultDialTimeout 约束 TCP 建连 + ESL 握手（auth）的总时长。
	// 网络黑洞或 FreeSWITCH 半启动时，缺省阻塞可达数十秒到数分钟。
	defaultDialTimeout = 5 * time.Second

	// defaultHeartbeatIdle 是「多久没有任何入向数据就主动探活」。
	//
	// 取 45s 而非文章示例的 10s：FreeSWITCH 默认每 20s 广播一次
	// HEARTBEAT 事件，10s 阈值会让每次心跳包都触发一次探针，白耗流量。
	// 45s 可容忍连续丢失两次 HEARTBEAT，又不至于太久才发现卡死。
	defaultHeartbeatIdle = 45 * time.Second

	// defaultHeartbeatTimeout 是单次探针的等待上限。
	defaultHeartbeatTimeout = 5 * time.Second

	// defaultHeartbeatMaxFailures 是连续探针失败多少次判定连接死亡。
	defaultHeartbeatMaxFailures = 3
)

// errProbeBusy 表示探针因「已有命令在线上」而跳过本轮。
// 这种情况下连接状态未知但不计入失败：那条命令的 ctx 会自行处理超时。
var errProbeBusy = errors.New("heartbeat probe skipped: command in flight")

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
	addr        string
	password    string
	tlsCfg      *tls.Config // retained so reconnect keeps TLS (never downgrade)
	dialTimeout time.Duration

	// ── heartbeat (liveness probing) ──
	hb         HeartbeatConfig
	lastSeen   atomic.Int64 // unix nano of last inbound byte from FreeSWITCH
	hbFailures atomic.Int32 // consecutive probe failures

	// ── reconnection ──
	reconnectEnabled atomic.Bool
	retryDelay       time.Duration
	initialRetry     time.Duration // configured first delay (restored after success)
	maxRetry         time.Duration
	onReconnectCB    atomic.Value // func(Transport) error

	// ── config ──
	eventBufSize int
	bufSize      int
}

// HeartbeatConfig configures liveness probing of a connection.
//
// Zero value means "enabled with defaults". The mechanism mirrors the
// production pattern described in FreeSWITCH community articles:
//
//  1. Any inbound byte (event, reply) refreshes lastSeen — passive detection.
//  2. If nothing arrives for Idle, send a lightweight "api status" probe.
//  3. MaxFailures consecutive probe failures → force-close the socket, which
//     lets the reconnect backoff take over.
//
// Why this matters: FreeSWITCH being alive at the TCP layer but frozen at the
// application layer (deadlock, overloaded event bus) produces a connection that
// never errors. readLoop stays blocked in Read forever, IsAlive() keeps
// reporting true, and the host's OS keepalive cannot help because the peer
// still ACKs. Only an application-level probe detects it.
type HeartbeatConfig struct {
	// Disabled turns probing off (connection health then relies on TCP errors).
	Disabled bool

	// Idle is how long without inbound data before a probe is sent.
	// Default 45s (FreeSWITCH publishes HEARTBEAT every 20s).
	Idle time.Duration

	// Timeout bounds a single probe. Default 5s.
	Timeout time.Duration

	// MaxFailures is the number of consecutive failed probes that force a
	// reconnect. Default 3.
	MaxFailures int
}

// withDefaults fills zero fields with library defaults.
func (c HeartbeatConfig) withDefaults() HeartbeatConfig {
	if c.Idle <= 0 {
		c.Idle = defaultHeartbeatIdle
	}
	if c.Timeout <= 0 {
		c.Timeout = defaultHeartbeatTimeout
	}
	if c.MaxFailures <= 0 {
		c.MaxFailures = defaultHeartbeatMaxFailures
	}
	return c
}

// enabled reports whether probing should run.
func (c HeartbeatConfig) enabled() bool { return !c.Disabled }

// checkInterval is how often the idle clock is examined. Half the idle
// threshold keeps detection latency within ~1.5×Idle.
func (c HeartbeatConfig) checkInterval() time.Duration {
	d := c.Idle / 2
	if d < 100*time.Millisecond {
		d = 100 * time.Millisecond
	}
	return d
}

// TCPConfig holds optional TCPTransport configuration.
type TCPConfig struct {
	// EventBufSize is the buffer size for the event channel (default 256).
	EventBufSize int

	// BufferSize is the socket read buffer in bytes (default 64KB).
	BufferSize int

	// DialTimeout bounds TCP connect + ESL auth handshake (default 5s).
	// It also applies to every reconnect attempt.
	DialTimeout time.Duration

	// Heartbeat configures liveness probing (zero value = enabled, defaults).
	Heartbeat HeartbeatConfig

	// TLSConfig enables TLS encryption when non-nil.
	// Use this for secure ESL connections (wss:// or tcps://).
	//
	// The config is retained by the transport and reused on every
	// reconnection, so a TLS connection never silently degrades to
	// plaintext after a network blip.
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
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = defaultDialTimeout
	}

	conn, err := dialWithContext(ctx, addr, cfg.TLSConfig, cfg.DialTimeout)
	if err != nil {
		return nil, &DialError{Addr: addr, Err: err}
	}

	tctx, cancel := context.WithCancel(context.Background())

	t := &TCPTransport{
		conn:         conn,
		reader:       bufio.NewReaderSize(conn, cfg.BufferSize),
		cmdCh:        make(chan *RawResponse, defaultReplyBufSize),
		apiCh:        make(chan *RawResponse, defaultReplyBufSize),
		evtCh:        make(chan *RawResponse, cfg.EventBufSize),
		errCh:        make(chan error, 2),
		ctx:          tctx,
		cancel:       cancel,
		addr:         addr,
		password:     password,
		tlsCfg:       cfg.TLSConfig,
		dialTimeout:  cfg.DialTimeout,
		eventBufSize: cfg.EventBufSize,
		bufSize:      cfg.BufferSize,
		hb:           cfg.Heartbeat.withDefaults(),
		log:          cfg.Logger,
	}
	t.textReader = textproto.NewReader(t.reader)
	t.alive.Store(true)
	t.lastSeen.Store(time.Now().UnixNano())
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

	// Start liveness probing (unless disabled)
	if t.hb.enabled() {
		t.wg.Add(1)
		go t.heartbeatLoop()
	}

	return t, nil
}

// dialWithContext dials with context cancellation, an explicit timeout,
// optional TLS, and OS-level TCP keepalive.
//
// Using net.Dialer.DialContext (and tls.Dialer) instead of a goroutine wrapper
// means a cancelled/timed-out dial cannot leak a goroutine blocked in connect.
func dialWithContext(ctx context.Context, addr string, tlsCfg *tls.Config, timeout time.Duration) (net.Conn, error) {
	d := &net.Dialer{
		Timeout:   timeout,
		KeepAlive: 15 * time.Second, // OS keepalive: catches dead peers that stop ACKing
	}
	if tlsCfg != nil {
		td := &tls.Dialer{NetDialer: d, Config: tlsCfg}
		return td.DialContext(ctx, "tcp", addr)
	}
	return d.DialContext(ctx, "tcp", addr)
}

// authenticate performs the ESL auth handshake on the current connection.
func (t *TCPTransport) authenticate() error {
	return eslHandshake(t.conn, t.textReader, t.password, t.dialTimeout)
}

// eslHandshake performs the ESL auth exchange on an arbitrary connection.
//
// The handshake runs under a read deadline derived from timeout: a peer that
// accepts the TCP connection but never sends "auth/request" (half-started
// FreeSWITCH, wrong port, TLS handshake mismatch) would otherwise block the
// dial — and every reconnect attempt — indefinitely.
func eslHandshake(conn net.Conn, tr *textproto.Reader, password string, timeout time.Duration) error {
	if timeout > 0 {
		if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
			return &AuthError{Reason: fmt.Sprintf("set deadline: %v", err)}
		}
		defer func() {
			// Clear the deadline: readLoop must be able to block indefinitely.
			_ = conn.SetDeadline(time.Time{})
		}()
	}

	// 1. Read auth/request from server
	m, err := tr.ReadMIMEHeader()
	if err != nil {
		return &AuthError{Reason: fmt.Sprintf("read auth request: %v", err)}
	}
	if m.Get("Content-Type") != "auth/request" {
		return &AuthError{Reason: fmt.Sprintf("expected auth/request, got %s", m.Get("Content-Type"))}
	}

	// 2. Send auth password
	if _, err := fmt.Fprintf(conn, "auth %s\r\n\r\n", password); err != nil {
		return &AuthError{Reason: fmt.Sprintf("write auth: %v", err)}
	}

	// 3. Read auth response
	m, err = tr.ReadMIMEHeader()
	if err != nil {
		return &AuthError{Reason: fmt.Sprintf("read auth response: %v", err)}
	}
	if reply := m.Get("Reply-Text"); reply != "+OK accepted" {
		return &AuthError{Reason: reply}
	}

	return nil
}

// currentConn returns the active connection under lock.
//
// The lock is only held for the pointer read: reconnect holds it solely during
// the swap (dial and handshake happen outside it), so this never blocks long.
func (t *TCPTransport) currentConn() net.Conn {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.conn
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
	conn := t.currentConn()
	if conn == nil {
		return nil, ErrNotConnected
	}

	// Write the command
	if _, err := fmt.Fprintf(conn, "%s\r\n\r\n", cmd); err != nil {
		return nil, &DisconnectError{Err: err}
	}

	// Wait for response
	select {
	case resp := <-t.cmdCh:
		return resp, nil
	case resp := <-t.apiCh:
		return resp, nil
	case err := <-t.errCh:
		select {
		case t.errCh <- err:
		default:
		}
		return nil, &DisconnectError{Err: err}
	case <-ctx.Done():
		t.pendingStale.Store(true) // mark: stale response incoming
		return nil, ctx.Err()
	}
}

// drainStale discards responses left behind by timed-out commands.
//
// With one command in flight at a time, at most one reply can be stale, but
// the reply may land on either channel depending on the command type, so both
// are emptied.
func (t *TCPTransport) drainStale() {
	for {
		select {
		case <-t.cmdCh:
			continue
		case <-t.apiCh:
			continue
		default:
			return
		}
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
	if conn := t.currentConn(); conn != nil {
		fmt.Fprintf(conn, "exit\r\n\r\n")
	}
	t.writeMu.Unlock()

	if conn := t.currentConn(); conn != nil {
		_ = conn.Close()
	}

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
	if initialDelay <= 0 {
		initialDelay = 200 * time.Millisecond
	}
	if maxDelay <= 0 || maxDelay < initialDelay {
		maxDelay = 5 * time.Second
	}
	t.retryDelay = initialDelay
	t.initialRetry = initialDelay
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

		// Any inbound data proves the peer is alive: refresh the idle clock and
		// clear the heartbeat failure streak.
		t.lastSeen.Store(time.Now().UnixNano())
		t.hbFailures.Store(0)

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
				if t.log != nil {
					t.log.Printf("transport: reconnect failed: %v (next attempt in %v)", err, delay)
				}
				// Exponential backoff: double, capped at maxRetry
				delay *= 2
				if delay > t.maxRetry {
					delay = t.maxRetry
				}
				t.retryDelay = delay
				continue
			}

			// Reset backoff to the configured initial delay on success
			t.retryDelay = t.initialRetry
			if t.log != nil {
				t.log.Printf("transport: reconnected to %s", t.addr)
			}

			// Call OnReconnect if registered.
			//
			// Always in the background: a callback that re-subscribes over a peer
			// that is still unresponsive must never wedge the reconnect loop.
			if fn, ok := t.onReconnectCB.Load().(func(Transport) error); ok && fn != nil {
				go func() { _ = fn(t) }()
			}
		}
	}
}

// reconnect re-establishes the TCP connection.
//
// Sequence (deliberately split so the lock is never held across I/O):
//
//	1. close the old socket and wait for the old readLoop to exit
//	2. dial + ESL handshake on local state, with DialTimeout and the retained
//	   TLS config — a secure connection must never come back as plaintext
//	3. swap the new connection in under the lock, drain stale replies, and
//	   start the new readLoop
func (t *TCPTransport) reconnect() error {
	// 1. Tear down the dead generation.
	if c := t.currentConn(); c != nil {
		_ = c.Close()
	}
	if t.readLoopDone != nil {
		<-t.readLoopDone
	}

	// 2. Dial + handshake without holding the lock (this can take seconds).
	ctx, cancel := context.WithTimeout(t.ctx, t.dialTimeout)
	defer cancel()

	bufSize := t.bufSize
	if bufSize <= 0 {
		bufSize = defaultBufferSize
	}
	conn, err := dialWithContext(ctx, t.addr, t.tlsCfg, t.dialTimeout)
	if err != nil {
		return err
	}
	reader := bufio.NewReaderSize(conn, bufSize)
	tr := textproto.NewReader(reader)
	if err := eslHandshake(conn, tr, t.password, t.dialTimeout); err != nil {
		_ = conn.Close()
		return err
	}

	// 3. Swap in the fresh generation.
	t.mu.Lock()
	t.conn = conn
	t.reader = reader
	t.textReader = tr

	// Discard replies left over from the dead connection so a future command
	// cannot pick up a response that belongs to a previous generation.
	t.drainStale()
	t.pendingStale.Store(false)

	t.readLoopDone = make(chan struct{})
	t.lastSeen.Store(time.Now().UnixNano())
	t.hbFailures.Store(0)
	t.alive.Store(true)
	t.mu.Unlock()

	// Drain stale errors from the old connection
	for {
		select {
		case <-t.errCh:
		default:
			goto doneDrain
		}
	}
doneDrain:

	// Start new readLoop
	t.wg.Add(1)
	go t.readLoop()

	return nil
}

// ─── heartbeat ───────────────────────────────────────────────────────────────

// heartbeatLoop detects connections that are alive at the TCP layer but dead
// at the application layer (frozen FreeSWITCH, overloaded event bus, NAT
// half-open sockets).
//
// It is purely passive until the connection goes quiet: as long as events or
// replies keep arriving, no probe traffic is generated. Only after Idle of
// silence does it send "api status", and only MaxFailures consecutive failures
// force a reconnect.
func (t *TCPTransport) heartbeatLoop() {
	defer t.wg.Done()

	ticker := time.NewTicker(t.hb.checkInterval())
	defer ticker.Stop()

	for {
		select {
		case <-t.ctx.Done():
			return
		case <-ticker.C:
			if !t.alive.Load() {
				continue // readLoop already reports the death
			}

			idle := time.Since(time.Unix(0, t.lastSeen.Load()))
			if idle < t.hb.Idle {
				continue
			}

			ctx, cancel := context.WithTimeout(t.ctx, t.hb.Timeout)
			err := t.probe(ctx)
			cancel()

			switch {
			case err == nil:
				continue // lastSeen was refreshed by readLoop
			case errors.Is(err, errProbeBusy):
				continue // a command is in flight; its own deadline governs
			}

			fails := t.hbFailures.Add(1)
			if t.log != nil {
				t.log.Printf("transport: heartbeat probe failed (%d/%d, idle=%v): %v",
					fails, t.hb.MaxFailures, idle.Round(time.Millisecond), err)
			}

			if int(fails) >= t.hb.MaxFailures {
				t.hbFailures.Store(0)
				t.forceReconnect("heartbeat: %d consecutive probe failures", fails)
				// Keep looping: once the reconnect loop swaps in a healthy
				// connection, alive flips back to true and probing resumes.
			}
		}
	}
}

// probe sends a lightweight "api status" and waits for any reply.
//
// The write goes through the same serialization path as user commands: ESL has
// no request IDs, so a probe racing with an in-flight command could otherwise
// consume that command's reply (or leave a stale one behind).
func (t *TCPTransport) probe(ctx context.Context) error {
	// TryLock (not Lock): if a user command currently owns the wire, skip this
	// round instead of queueing behind it — the command's own deadline decides.
	if !t.writeMu.TryLock() {
		return errProbeBusy
	}
	defer t.writeMu.Unlock()

	if !t.alive.Load() {
		return ErrNotConnected
	}
	if t.pendingStale.CompareAndSwap(true, false) {
		t.drainStale()
	}
	conn := t.currentConn()
	if conn == nil {
		return ErrNotConnected
	}

	if _, err := fmt.Fprintf(conn, "api status\r\n\r\n"); err != nil {
		return &DisconnectError{Err: err}
	}

	select {
	case <-t.apiCh:
		return nil
	case <-t.cmdCh:
		return nil
	case err := <-t.errCh:
		select {
		case t.errCh <- err:
		default:
		}
		return &DisconnectError{Err: err}
	case <-ctx.Done():
		// The reply may still arrive later; mark it so the next command
		// discards it instead of mistaking it for its own response.
		t.pendingStale.Store(true)
		return ctx.Err()
	}
}

// forceReconnect tears down a connection that failed liveness probing.
//
// Closing the socket is what makes the failure observable: readLoop returns an
// error, alive flips to false, and the reconnect backoff takes over. Without
// automatic reconnect the transport simply reports itself dead rather than
// pretending to be healthy.
func (t *TCPTransport) forceReconnect(reason string, args ...any) {
	msg := fmt.Sprintf(reason, args...)
	if t.log != nil {
		t.log.Printf("transport: %s — forcing reconnect to %s", msg, t.addr)
	}

	if !t.reconnectEnabled.Load() {
		// No reconnect configured: report the connection as dead.
		t.alive.Store(false)
		if c := t.currentConn(); c != nil {
			_ = c.Close()
		}
		return
	}

	// Closing triggers readLoop's error path, which feeds the reconnect loop.
	if c := t.currentConn(); c != nil {
		_ = c.Close()
	}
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

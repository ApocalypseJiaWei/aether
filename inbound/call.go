package inbound

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Errors returned by inbound calls and the server.
var (
	// ErrCallClosed means the call's socket is gone (hangup or disconnect).
	ErrCallClosed = errors.New("inbound: call closed")
	// ErrNoReply means FreeSWITCH answered the socket but not the command.
	ErrNoReply = errors.New("inbound: no reply from FreeSWITCH")
)

const (
	defaultSessionTimeout = 10 * time.Minute
	defaultReplyTimeout   = 15 * time.Second
	// eventBuffer is deliberately small: events are advisory. A handler that
	// stops reading must not grow memory or block the reader goroutine.
	eventBuffer = 64
)

// Call is one FreeSWITCH channel, controlled over its own socket.
type Call struct {
	data *ChannelData
	sess *session

	queue   *eventQueue
	events  chan *Frame
	dropped atomic.Int64

	closed    atomic.Bool
	closeOnce sync.Once
}

// session owns the wire: one reader goroutine, serialized commands.
type session struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer

	cmdMu   sync.Mutex    // one command in flight at a time
	replies chan *Frame   // reply for the in-flight command
	closed  chan struct{} // closed when the session ends
	once    sync.Once
	onClose func()
}

func newSession(conn net.Conn) *session {
	return &session{
		conn:    conn,
		r:       bufio.NewReaderSize(conn, 64*1024),
		w:       bufio.NewWriterSize(conn, 8192),
		replies: make(chan *Frame, 1),
		closed:  make(chan struct{}),
	}
}

// close terminates the session exactly once.
func (s *session) close() {
	s.once.Do(func() {
		close(s.closed)
		_ = s.conn.Close()
	})
}

// handshake sends "connect" and returns the CHANNEL_DATA snapshot.
//
// This is the one place the server speaks first; the reply is the whole frame
// captured in testdata/connect-reply.txt.
func (s *session) handshake(ctx context.Context) (*ChannelData, error) {
	// 注意：不能用 s.send —— 它等的是 replies 通道，而 replies 由 readLoop 投递，
	// readLoop 此时还没启动。connect 的回复就是这一帧本身，直接同步读。
	s.cmdMu.Lock()
	err := writeCommand(s.w, "connect")
	if err == nil {
		err = s.w.Flush()
	}
	s.cmdMu.Unlock()
	if err != nil {
		return nil, fmt.Errorf("inbound: write connect: %w", err)
	}

	f, err := readFrame(s.r)
	if err != nil {
		return nil, err
	}
	return parseChannelData(f)
}

// send writes one command block and waits for its command/reply.
func (s *session) send(ctx context.Context, cmd string) error {
	s.cmdMu.Lock()
	defer s.cmdMu.Unlock()

	if err := writeCommand(s.w, cmd); err != nil {
		return fmt.Errorf("inbound: write: %w", err)
	}
	if err := s.w.Flush(); err != nil {
		return fmt.Errorf("inbound: flush: %w", err)
	}
	return s.awaitReply(ctx)
}

// execute runs a dialplan application on this channel via sendmsg.
func (s *session) execute(ctx context.Context, uuid, app, args string) error {
	s.cmdMu.Lock()
	defer s.cmdMu.Unlock()

	if err := writeSendmsg(s.w, uuid, app, args); err != nil {
		return fmt.Errorf("inbound: write: %w", err)
	}
	if err := s.w.Flush(); err != nil {
		return fmt.Errorf("inbound: flush: %w", err)
	}
	return s.awaitReply(ctx)
}

// awaitReply waits for the reader goroutine to hand over a command/reply.
func (s *session) awaitReply(ctx context.Context) error {
	select {
	case f := <-s.replies:
		if body := f.Get("Reply-Text"); body != "" && strings.HasPrefix(strings.TrimSpace(body), "-") {
			return fmt.Errorf("inbound: command rejected: %s", strings.TrimSpace(body))
		}
		return nil
	case <-s.closed:
		return ErrCallClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// readLoop is the single consumer of the socket: replies go to senders, events
// go to the handler, and a disconnect notice ends the session.
func (s *session) readLoop(queue *eventQueue) {
	for {
		f, err := readFrame(s.r)
		if err != nil {
			s.close()
			return
		}
		switch f.ContentType() {
		case "command/reply", "api/response":
			select {
			case s.replies <- f:
			default:
				// 没有等待者：无人认领的回复，丢弃而不是阻塞读循环
				queue.dropped.Add(1)
			}
		case "text/disconnect-notice":
			s.close()
			return
		default:
			// queue.push 不阻塞：读循环必须一直消费 socket，否则整通电话卡住
			queue.push(f)
		}
	}
}

// UUID is the channel's Unique-ID; every control command uses it.
func (c *Call) UUID() string { return c.data.UUID }

// CallerID is the caller's number (ANI).
func (c *Call) CallerID() string { return c.data.CallerID }

// Destination is the dialed number.
func (c *Call) Destination() string { return c.data.CalleeID }

// Context is the dialplan context the call arrived in.
func (c *Call) Context() string { return c.data.Context }

// ChannelName is FreeSWITCH's channel name (sofia/internal/...).
//
// Falls back to the raw header so a hand-built ChannelData still works.
func (c *Call) ChannelName() string {
	if c.data.ChannelName != "" {
		return c.data.ChannelName
	}
	return c.Header("Channel-Name")
}

// SocketMode reports "async" or "static" as chosen in the dialplan.
func (c *Call) SocketMode() string { return c.data.SocketMode }

// Control reports "full" or "single-channel".
func (c *Call) Control() string { return c.data.Control }

// Header returns any header from the initial snapshot, case-insensitively.
func (c *Call) Header(name string) string {
	if c.data.Headers == nil {
		return ""
	}
	if v, ok := c.data.Headers[name]; ok {
		return v
	}
	for k, v := range c.data.Headers {
		if strings.EqualFold(k, name) {
			return v
		}
	}
	return ""
}

// Var returns a channel variable from the initial snapshot.
func (c *Call) Var(name string) string { return c.Header("variable_" + name) }

// Headers exposes the whole snapshot (read-only copy).
func (c *Call) Headers() map[string]string {
	out := make(map[string]string, len(c.data.Headers))
	for k, v := range c.data.Headers {
		out[k] = v
	}
	return out
}

// Events delivers this channel's events once the handler subscribes with
// Subscribe.
//
// The queue is two-class: DTMF, answer, bridge and hangup events have their own
// budget, so a burst of CHANNEL_STATE / execute chatter cannot push a digit or
// a hangup out of the queue. Ordinary events are dropped oldest-first when the
// handler falls behind; Dropped / DroppedCritical report both.
func (c *Call) Events() <-chan *Frame { return c.events }

// Dropped counts ordinary events discarded because the handler did not keep up.
func (c *Call) Dropped() int64 { return c.queue.dropped.Load() }

// DroppedCritical counts discarded critical events (DTMF, answer, bridge,
// hangup). It should stay zero: a non-zero value means the handler stopped
// reading for a long time.
func (c *Call) DroppedCritical() int64 { return c.queue.droppedCritical.Load() }

// Subscribe asks FreeSWITCH to stream this channel's events over the socket.
func (c *Call) Subscribe(ctx context.Context) error {
	if c.closed.Load() {
		return fmt.Errorf("inbound: subscribe %s: %w", c.UUID(), ErrCallClosed)
	}
	if err := c.sess.send(ctx, "myevents"); err != nil {
		return fmt.Errorf("inbound: subscribe %s: %w", c.UUID(), err)
	}
	return nil
}

// Execute runs a dialplan application on the channel.
//
// Failures are wrapped with the application name and channel UUID: in a busy
// server "command rejected" alone does not tell you which call or which step.
func (c *Call) Execute(ctx context.Context, app, args string) error {
	if c.closed.Load() {
		return fmt.Errorf("inbound: %s %s: %w", app, c.UUID(), ErrCallClosed)
	}
	if err := c.sess.execute(ctx, c.UUID(), app, args); err != nil {
		return fmt.Errorf("inbound: %s %s: %w", app, c.UUID(), err)
	}
	return nil
}

// Answer answers the call.
func (c *Call) Answer(ctx context.Context) error { return c.Execute(ctx, "answer", "") }

// Playback plays a file, blocking until it finishes (sync socket mode).
func (c *Call) Playback(ctx context.Context, file string) error {
	return c.Execute(ctx, "playback", file)
}

// Bridge bridges the call to another dial string.
func (c *Call) Bridge(ctx context.Context, destination string) error {
	return c.Execute(ctx, "bridge", destination)
}

// Hangup hangs up with the given cause (empty = NORMAL_CLEARING).
//
// It deliberately does not close the socket: FreeSWITCH keeps sending trailing
// events (CHANNEL_HANGUP_COMPLETE and friends) and closes the socket itself.
// Handlers that want to drain them should keep ranging over Events until Done
// fires; handlers that are finished can simply return.
func (c *Call) Hangup(ctx context.Context, cause string) error {
	if cause == "" {
		cause = "NORMAL_CLEARING"
	}
	return c.Execute(ctx, "hangup", cause)
}

// Linger asks FreeSWITCH to keep the socket open for a while after the call
// ends, so trailing events can still be read. Zero means "until disconnect".
func (c *Call) Linger(ctx context.Context, seconds int) error {
	if seconds <= 0 {
		return c.sess.send(ctx, "linger")
	}
	return c.sess.send(ctx, fmt.Sprintf("linger %d", seconds))
}

// NoLinger cancels a previous Linger.
func (c *Call) NoLinger(ctx context.Context) error { return c.sess.send(ctx, "nolinger") }

// Record records the call to path (stereo, both legs).
func (c *Call) Record(ctx context.Context, path string) error {
	return c.Execute(ctx, "record", path)
}

// GetVar reads a channel variable live from FreeSWITCH.
//
// The reply body is the variable value; an unknown variable yields "".
func (c *Call) GetVar(ctx context.Context, name string) (string, error) {
	if c.closed.Load() {
		return "", ErrCallClosed
	}
	c.sess.cmdMu.Lock()
	defer c.sess.cmdMu.Unlock()

	if err := writeCommand(c.sess.w, "getvar "+name); err != nil {
		return "", fmt.Errorf("inbound: getvar %s: %w", name, err)
	}
	if err := c.sess.w.Flush(); err != nil {
		return "", fmt.Errorf("inbound: getvar %s: %w", name, err)
	}
	select {
	case f := <-c.sess.replies:
		return strings.TrimSpace(f.Get("Reply-Text")), nil
	case <-c.sess.closed:
		return "", fmt.Errorf("inbound: getvar %s: %w", name, ErrCallClosed)
	case <-ctx.Done():
		return "", fmt.Errorf("inbound: getvar %s: %w", name, ctx.Err())
	}
}

// Close releases the socket. Safe to call multiple times.
func (c *Call) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.sess.close()
		c.queue.close() // runner 负责关闭 c.events
	})
	return nil
}

// Done is closed when the call's socket goes away.
func (c *Call) Done() <-chan struct{} { return c.sess.closed }

// String renders the call for logs.
func (c *Call) String() string {
	return fmt.Sprintf("inbound call uuid=%s from=%s to=%s ctx=%s",
		c.UUID(), c.CallerID(), c.Destination(), c.Context())
}

// serveSession drives one accepted connection to completion.
func (srv *Server) serveSession(ctx context.Context, conn net.Conn) {
	cfg := srv.cfg
	s := newSession(conn)
	defer s.close()

	// tls.Listener 的握手是惰性的（首次读写才发生），这里显式握手以便
	// 统计失败并设超时：否则一个不说话的客户端能一直占着一个会话额度。
	if tc, ok := conn.(*tls.Conn); ok {
		_ = conn.SetDeadline(time.Now().Add(cfg.TLSHandshakeTimeout))
		if err := tc.HandshakeContext(ctx); err != nil {
			srv.tlsFailures.Add(1)
			cfg.logf("inbound: TLS handshake failed from %s: %v", conn.RemoteAddr(), err)
			return
		}
		_ = conn.SetDeadline(time.Time{})
	}

	if cfg.ReadTimeout > 0 {
		_ = conn.SetReadDeadline(time.Now().Add(cfg.ReadTimeout))
	}
	hctx, cancel := context.WithTimeout(ctx, cfg.sessionTimeout())
	defer cancel()

	data, err := s.handshake(hctx)
	if err != nil {
		srv.handshake.Add(1)
		cfg.logf("inbound: handshake failed from %s: %v", conn.RemoteAddr(), err)
		return
	}
	// 握手完成后取消读超时：通话期间空闲是正常的，靠 SessionTimeout 兜底
	_ = conn.SetReadDeadline(time.Time{})

	queue := newEventQueue(cfg.CriticalEvents)
	call := &Call{data: data, sess: s, queue: queue, events: make(chan *Frame)}
	go queue.run(call.events)
	go s.readLoop(queue)

	// 对端断开或会话超时都要关闭 Call，让处理器及时感知：
	// 否则一个卡住的处理器会一直占着 MaxSessions 的名额。
	go func() {
		select {
		case <-s.closed:
		case <-hctx.Done():
		}
		call.Close()
	}()

	if cfg.Handler != nil {
		cfg.Handler(hctx, call)
	}
	call.Close()
}

// sessionTimeout applies the configured default.
func (c Config) sessionTimeout() time.Duration {
	if c.SessionTimeout > 0 {
		return c.SessionTimeout
	}
	return defaultSessionTimeout
}

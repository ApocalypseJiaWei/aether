package inbound

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Config configures the inbound server.
type Config struct {
	// Addr is the listen address, e.g. ":8084". The dialplan points at it with
	// <action application="socket" data="10.0.0.9:8084 async full"/>.
	Addr string

	// MaxSessions caps concurrent calls. When the cap is reached new
	// connections are accepted and immediately closed: FreeSWITCH then fails
	// the call, which is better than unbounded growth.
	MaxSessions int

	// SessionTimeout bounds one call's handler; when it fires the socket is
	// closed so a stuck handler cannot pin capacity forever.
	SessionTimeout time.Duration

	// ReadTimeout bounds the "connect" handshake. Default 10s.
	ReadTimeout time.Duration

	// TLS, when non-nil, makes the server listen with TLS. Certificates must be
	// supplied here (Certificates or GetCertificate): the library never touches
	// disk. A nil value keeps the plaintext listener.
	//
	// Note the encryption boundary: FreeSWITCH's `socket` application is plain
	// TCP only, so a TLS-terminating proxy (stunnel) usually sits in front, and
	// turning this on requires that proxy to speak TLS to us.
	TLS *tls.Config

	// TLSHandshakeTimeout bounds one TLS handshake. Default 10s.
	TLSHandshakeTimeout time.Duration

	// CriticalEvents adds event names to the critical set that is protected from
	// being evicted by ordinary chatter. DTMF, CHANNEL_ANSWER, CHANNEL_BRIDGE,
	// CHANNEL_HANGUP and CHANNEL_HANGUP_COMPLETE are always critical.
	CriticalEvents []string

	// Handler is called once per call, on its own goroutine. Returning from it
	// closes the call.
	Handler func(ctx context.Context, call *Call)

	// Logger receives warnings (handshake failures, rejects).
	Logger Logger
}

// Logger is the logging interface. Compatible with log.Logger, zap, zerolog.
type Logger interface {
	Printf(format string, args ...any)
}

// Stats is a server snapshot.
type Stats struct {
	Accepted    int64 // TCP connections accepted
	Active      int64 // calls being handled right now
	Rejected    int64 // refused because MaxSessions was reached
	Handshake   int64 // "connect" handshake failures
	Completed   int64 // sessions that finished normally
	DroppedEvt  int64 // events dropped because handlers did not read them
	TLSFailures int64 // TLS handshakes that failed (bad client, wrong port, attack)
}

// Metrics is the metric surface: a stable name for collectors. It currently
// equals Stats, so a field added to Stats shows up here too.
type Metrics = Stats

const defaultReadTimeout = 10 * time.Second

// Server accepts FreeSWITCH outbound-socket connections.
type Server struct {
	cfg Config

	ln     net.Listener
	active atomic.Int64

	accepted    atomic.Int64
	rejected    atomic.Int64
	handshake   atomic.Int64
	completed   atomic.Int64
	dropped     atomic.Int64
	tlsFailures atomic.Int64

	closing  atomic.Bool
	mu       sync.Mutex
	sessions map[*Call]struct{}
	wg       sync.WaitGroup
}

// NewServer validates cfg and prepares a listener. Call Serve to accept.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Addr == "" {
		return nil, errors.New("inbound: Config.Addr is required")
	}
	if cfg.Handler == nil {
		return nil, errors.New("inbound: Config.Handler is required")
	}
	if cfg.MaxSessions <= 0 {
		cfg.MaxSessions = 1000
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = defaultReadTimeout
	}
	if cfg.TLS != nil && cfg.TLSHandshakeTimeout <= 0 {
		cfg.TLSHandshakeTimeout = defaultReadTimeout
	}
	return &Server{cfg: cfg, sessions: make(map[*Call]struct{})}, nil
}

// Listen binds the configured address so the port can be known before Serve.
func (s *Server) Listen() error {
	if s.ln != nil {
		return nil
	}
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("inbound: listen %s: %w", s.cfg.Addr, err)
	}
	if s.cfg.TLS != nil {
		// Clone 避免调用方后续修改配置时产生数据竞争
		ln = tls.NewListener(ln, s.cfg.TLS.Clone())
	}
	s.ln = ln
	return nil
}

// Addr reports the bound address (useful when Config.Addr used port 0).
func (s *Server) Addr() string {
	if s.ln == nil {
		return s.cfg.Addr
	}
	return s.ln.Addr().String()
}

// Serve accepts connections until ctx is cancelled or Shutdown is called.
func (s *Server) Serve(ctx context.Context) error {
	if err := s.Listen(); err != nil {
		return err
	}
	// 关闭监听以打断 Accept
	go func() {
		<-ctx.Done()
		_ = s.Shutdown(context.Background())
	}()

	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if s.closing.Load() || ctx.Err() != nil {
				return nil
			}
			// 单个 accept 失败（例如瞬时 fd 耗尽）不应终止服务
			s.cfg.logf("inbound: accept: %v", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}
		s.accepted.Add(1)
		s.handle(ctx, conn)
	}
}

// handle runs one connection, enforcing the session cap.
func (s *Server) handle(ctx context.Context, conn net.Conn) {
	n := s.active.Add(1)
	if n > int64(s.cfg.MaxSessions) {
		s.active.Add(-1)
		s.rejected.Add(1)
		s.cfg.logf("inbound: rejecting %s: max sessions (%d) reached", conn.RemoteAddr(), s.cfg.MaxSessions)
		_ = conn.Close()
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.active.Add(-1)
		s.serveSession(ctx, conn)
		s.completed.Add(1)
	}()
}

// Stats returns a snapshot.
func (s *Server) Stats() Stats {
	return Stats{
		Accepted:    s.accepted.Load(),
		Active:      s.active.Load(),
		Rejected:    s.rejected.Load(),
		Handshake:   s.handshake.Load(),
		Completed:   s.completed.Load(),
		DroppedEvt:  s.dropped.Load(),
		TLSFailures: s.tlsFailures.Load(),
	}
}

// Metrics is Stats under the name collectors can depend on.
func (s *Server) Metrics() Metrics { return s.Stats() }

// TLSEnabled reports whether the server listens with TLS.
func (s *Server) TLSEnabled() bool { return s.cfg.TLS != nil }

// Shutdown stops accepting and closes every live session, waiting for handlers
// to return or ctx to expire.
func (s *Server) Shutdown(ctx context.Context) error {
	if !s.closing.CompareAndSwap(false, true) {
		return nil
	}
	if s.ln != nil {
		_ = s.ln.Close()
	}

	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c Config) logf(format string, args ...any) {
	if c.Logger != nil {
		c.Logger.Printf(format, args...)
	}
}

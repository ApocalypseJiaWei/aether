package esl

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// Pool is a connection pool for FreeSWITCH ESL.
//
// It manages multiple TCP connections, distributing Calls across them with
// round-robin. Each connection can host multiple concurrent calls.
//
// Usage:
//
//	pool, _ := esl.NewPool(ctx, esl.PoolConfig{
//	    Addr:     "127.0.0.1:8021",
//	    Password: "ClueCon",
//	    Size:     4,
//	})
//	defer pool.Close()
//
//	call := pool.NewCall(ctx)
//	call.Originate(ctx, esl.OriginateRequest{...})
type Pool struct {
	config PoolConfig

	mu    sync.Mutex
	conns []*Conn // active connections
	idx   int     // current index for acquire

	closed atomic.Bool

	// Semaphore for global call limit
	sem chan struct{}

	// connAvailable is signalled when a call is released, waking up
	// acquire() when all connections are at capacity.
	connAvailable chan struct{}
}

// PoolConfig configures a Pool.
type PoolConfig struct {
	// Addr is the FreeSWITCH ESL address (host:port).
	Addr string

	// Password is the ESL authentication password.
	Password string

	// Size is the number of TCP connections (default 4).
	// For 200 concurrent calls, 4 connections is sufficient.
	Size int

	// MaxCallsPerConn is the max calls per connection (default 50).
	// Total pool capacity = Size × MaxCallsPerConn.
	MaxCallsPerConn int

	// AcquireTimeout bounds how long NewCall waits for a free slot.
	// 0 (default) blocks until a slot frees or ctx is cancelled.
	// When exceeded, NewCall returns ErrPoolFull.
	AcquireTimeout time.Duration

	// Reconnect config (nil uses defaults).
	Reconnect *ReconnectConfig

	// TCP config (nil uses defaults).
	TCP *TCPConfig

	// Logger for diagnostic output (optional).
	Logger Logger
}

// TCPConfig is an alias for transport.TCPConfig defined here so users
// don't need to import the transport package directly.
// Use it as: PoolConfig{TCP: &esl.TCPConfig{EventBufSize: 512}}
type TCPConfig = transport.TCPConfig

// HeartbeatConfig is an alias for transport.HeartbeatConfig.
//
// Liveness probing is on by default (zero value). To tune it:
//
//	pool, _ := esl.NewPool(ctx, esl.PoolConfig{
//	    Addr: "127.0.0.1:8021", Password: "ClueCon", Size: 4,
//	    TCP: &esl.TCPConfig{
//	        Heartbeat: esl.HeartbeatConfig{Idle: 30 * time.Second},
//	    },
//	})
type HeartbeatConfig = transport.HeartbeatConfig

// Logger is the logging interface. Compatible with log.Logger, zap, zerolog, etc.
type Logger interface {
	Printf(format string, args ...any)
}

// NewPool creates a new Pool and connects all TCP connections.
func NewPool(ctx context.Context, cfg PoolConfig) (*Pool, error) {
	if cfg.Size <= 0 {
		cfg.Size = 4
	}
	if cfg.MaxCallsPerConn <= 0 {
		cfg.MaxCallsPerConn = 50
	}

	pool := &Pool{
		config:        cfg,
		conns:         make([]*Conn, 0, cfg.Size),
		sem:           make(chan struct{}, cfg.Size*cfg.MaxCallsPerConn),
		connAvailable: make(chan struct{}, 1),
	}

	// Connect all TCP connections
	for i := 0; i < cfg.Size; i++ {
		conn, err := Dial(ctx, ConnConfig{
			Addr:      cfg.Addr,
			Password:  cfg.Password,
			Reconnect: cfg.Reconnect,
			TCP:       cfg.TCP,
		})
		if err != nil {
			// Close already-opened connections on partial failure
			pool.Close()
			return nil, err
		}
		pool.conns = append(pool.conns, conn)
	}

	return pool, nil
}

// acquire picks a connection using round-robin.
// When all connections are at capacity, it blocks until one becomes available,
// AcquireTimeout elapses, or ctx is cancelled.
//
// Returns ErrPoolClosed if the pool is closed, ErrPoolFull if
// AcquireTimeout elapses while waiting for a slot.
func (p *Pool) acquire(ctx context.Context) (*Conn, error) {
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}

	var timeoutCh <-chan time.Time
	if p.config.AcquireTimeout > 0 {
		timer := time.NewTimer(p.config.AcquireTimeout)
		defer timer.Stop()
		timeoutCh = timer.C
	}

	for {
		p.mu.Lock()
		if len(p.conns) == 0 {
			p.mu.Unlock()
			return nil, ErrPoolClosed
		}

		// Try each connection once
		for i := 0; i < len(p.conns); i++ {
			idx := (p.idx + i) % len(p.conns)
			conn := p.conns[idx]
			if conn.callsActive.Load() < int64(p.config.MaxCallsPerConn) {
				p.idx = (idx + 1) % len(p.conns)
				p.mu.Unlock()
				return conn, nil
			}
		}
		p.mu.Unlock()

		// All connections at capacity — wait for a release
		select {
		case <-p.connAvailable:
			continue
		case <-timeoutCh:
			return nil, ErrPoolFull
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// release returns a connection slot to the pool. Called by Call.Close().
func (p *Pool) release(conn *Conn) {
	<-p.sem
	// Signal that a slot is available on this connection
	select {
	case p.connAvailable <- struct{}{}:
	default:
	}
}

// NewCall creates a new Call from the pool.
//
// Returns ErrPoolClosed if the pool has been shut down, or ErrPoolFull if
// AcquireTimeout elapses while waiting for a free slot.
// Blocks until a connection slot is available or ctx is cancelled.
func (p *Pool) NewCall(ctx context.Context) (*Call, error) {
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}

	// Acquire global semaphore slot
	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	// Round-robin pick a connection (waits if all at capacity)
	conn, err := p.acquire(ctx)
	if err != nil {
		<-p.sem // release on failure
		return nil, err
	}

	callCtx, callCancel := context.WithCancel(ctx)
	call := &Call{
		conn:   conn,
		events: make(chan *Event, 64),
		ctx:    callCtx,
		cancel: callCancel,
		pool:   p,
	}
	conn.callsCreated.Add(1)
	conn.callsActive.Add(1)
	return call, nil
}

// Close shuts down all connections and the pool.
//
// Close is immediate: it does not wait for active calls to complete.
// Use Shutdown for graceful draining.
func (p *Pool) Close() error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}

	p.mu.Lock()
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()

	for _, conn := range conns {
		conn.Close()
	}

	return nil
}

// Shutdown gracefully shuts down the pool: it prevents new calls and waits
// for all active calls to complete before closing connections.
//
// If ctx is cancelled before draining completes, remaining connections are
// closed immediately (same as Close).
func (p *Pool) Shutdown(ctx context.Context) error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}

	// Wait for all active calls to complete (poll with 50ms interval)
	for {
		allDone := true
		p.mu.Lock()
		for _, conn := range p.conns {
			if conn.callsActive.Load() > 0 {
				allDone = false
				break
			}
		}
		p.mu.Unlock()

		if allDone {
			break
		}

		select {
		case <-ctx.Done():
			goto closeConns
		case <-time.After(50 * time.Millisecond):
		}
	}

closeConns:
	p.mu.Lock()
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()

	for _, conn := range conns {
		conn.Close()
	}

	return nil
}

// Stats returns pool-wide statistics.
func (p *Pool) Stats() PoolStats {
	p.mu.Lock()
	defer p.mu.Unlock()

	var totalCreated, totalActive, totalCmds, totalReconn, totalResubFail int64
	for _, conn := range p.conns {
		s := conn.Stats()
		totalCreated += s.CallsCreated
		totalActive += s.CallsActive
		totalCmds += s.CmdsSent
		totalReconn += s.Reconnects
		totalResubFail += s.ResubscribeFailures
	}

	return PoolStats{
		ConnCount:           len(p.conns),
		CallsCreated:        totalCreated,
		CallsActive:         totalActive,
		CmdsSent:            totalCmds,
		Reconnects:          totalReconn,
		ResubscribeFailures: totalResubFail,
		MaxCalls:            p.config.Size * p.config.MaxCallsPerConn,
	}
}

// PoolStats holds pool-level statistics.
type PoolStats struct {
	ConnCount    int   // number of active TCP connections
	CallsCreated int64 // total calls created
	CallsActive  int64 // currently active calls
	CmdsSent     int64 // total commands sent
	Reconnects   int64 // total reconnections
	// ResubscribeFailures counts reconnects where event subscription could not
	// be restored: the connection is up but receiving no events until the next
	// successful reconnect. Alert on any increase.
	ResubscribeFailures int64
	MaxCalls            int // maximum concurrent calls
}

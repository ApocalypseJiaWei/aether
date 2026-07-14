package esl

import (
	"context"
	"sync"
	"sync/atomic"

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
	conns []*Conn    // active connections
	rr    uint64     // round-robin counter
	idx   int        // current index for acquire

	closed atomic.Bool

	// Semaphore for global call limit
	sem chan struct{}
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
		config: cfg,
		conns:  make([]*Conn, 0, cfg.Size),
		sem:    make(chan struct{}, cfg.Size*cfg.MaxCallsPerConn),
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

// NewCall creates a new Call from the pool.
//
// Returns ErrPoolClosed if the pool has been shut down.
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

	// Round-robin pick a connection
	conn := p.acquire(ctx)
	if conn == nil {
		<-p.sem // release on failure
		return nil, ErrPoolClosed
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

// acquire picks a connection using round-robin.
func (p *Pool) acquire(ctx context.Context) *Conn {
	p.mu.Lock()
	defer p.mu.Unlock()

	if len(p.conns) == 0 {
		return nil
	}

	// Try each connection once
	for i := 0; i < len(p.conns); i++ {
		idx := (p.idx + i) % len(p.conns)
		conn := p.conns[idx]
		if conn.callsActive.Load() < int64(p.config.MaxCallsPerConn) {
			p.idx = (idx + 1) % len(p.conns) // advance for next call
			return conn
		}
	}

	// All connections at capacity — fall back to first (it'll accept via semaphore)
	idx := p.idx
	p.idx = (p.idx + 1) % len(p.conns)
	return p.conns[idx]
}

// release returns a connection slot to the pool. Called by Call.Close().
func (p *Pool) release(conn *Conn) {
	<-p.sem
}

// Close shuts down all connections and the pool.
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

// Stats returns pool-wide statistics.
func (p *Pool) Stats() PoolStats {
	p.mu.Lock()
	defer p.mu.Unlock()

	var totalCreated, totalActive, totalCmds, totalReconn int64
	for _, conn := range p.conns {
		s := conn.Stats()
		totalCreated += s.CallsCreated
		totalActive += s.CallsActive
		totalCmds += s.CmdsSent
		totalReconn += s.Reconnects
	}

	return PoolStats{
		ConnCount:    len(p.conns),
		CallsCreated: totalCreated,
		CallsActive:  totalActive,
		CmdsSent:     totalCmds,
		Reconnects:   totalReconn,
		MaxCalls:     p.config.Size * p.config.MaxCallsPerConn,
	}
}

// PoolStats holds pool-level statistics.
type PoolStats struct {
	ConnCount    int   // number of active TCP connections
	CallsCreated int64 // total calls created
	CallsActive  int64 // currently active calls
	CmdsSent     int64 // total commands sent
	Reconnects   int64 // total reconnections
	MaxCalls     int   // maximum concurrent calls
}

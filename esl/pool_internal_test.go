package esl

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestPoolAcquireTimeout verifies ErrPoolFull fires when AcquireTimeout elapses.
func TestPoolAcquireTimeout(t *testing.T) {
	// Pool with 1 fake conn at capacity, and a 100ms acquire timeout.
	mockConn := &Conn{}
	mockConn.callsActive.Store(1) // == MaxCallsPerConn, so connection is "full"

	p := &Pool{
		config: PoolConfig{
			MaxCallsPerConn: 1,
			AcquireTimeout:  100 * time.Millisecond,
		},
		conns:         []*Conn{mockConn},
		connAvailable: make(chan struct{}, 1),
	}

	ctx := context.Background()
	conn, err := p.acquire(ctx)
	if conn != nil {
		t.Fatalf("expected nil conn, got %v", conn)
	}
	if !errors.Is(err, ErrPoolFull) {
		t.Fatalf("expected ErrPoolFull, got %v", err)
	}
	t.Log("✅ ErrPoolFull fired on AcquireTimeout")
}

// TestPoolAcquireClosed verifies ErrPoolClosed when pool is closed.
func TestPoolAcquireClosed(t *testing.T) {
	p := &Pool{
		config: PoolConfig{},
		conns:  nil, // empty — like after Close
	}
	p.closed.Store(true)

	conn, err := p.acquire(context.Background())
	if conn != nil {
		t.Fatalf("expected nil conn")
	}
	if !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("expected ErrPoolClosed, got %v", err)
	}
	t.Log("✅ ErrPoolClosed fired on closed pool")
}

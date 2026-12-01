package esl

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// alwaysAlive is a minimal transport used to construct Conn values in tests
// that only exercise pool bookkeeping.
type alwaysAlive struct{}

func (alwaysAlive) SendCommand(context.Context, string) (*transport.RawResponse, error) {
	return &transport.RawResponse{}, nil
}
func (alwaysAlive) Events() <-chan *transport.RawResponse { return make(chan *transport.RawResponse) }
func (alwaysAlive) Close() error                          { return nil }
func (alwaysAlive) IsAlive() bool                         { return true }

// TestPoolAcquireTimeout verifies ErrPoolFull fires when a healthy connection
// stays at capacity past AcquireTimeout.
func TestPoolAcquireTimeout(t *testing.T) {
	mockConn := &Conn{tr: alwaysAlive{}}
	mockConn.callsActive.Store(1) // == MaxCallsPerConn, so the connection is "full"

	p := &Pool{
		config: PoolConfig{
			MaxCallsPerConn: 1,
			AcquireTimeout:  100 * time.Millisecond,
			Size:            1,
		},
		slots:         []*poolSlot{{conn: mockConn}},
		connAvailable: make(chan struct{}, 1),
		stateCh:       make(chan struct{}, 1),
		ctx:           context.Background(),
	}

	conn, err := p.acquire(context.Background())
	if conn != nil {
		t.Fatalf("expected nil conn, got %v", conn)
	}
	if !errors.Is(err, ErrPoolFull) {
		t.Fatalf("expected ErrPoolFull, got %v", err)
	}
	t.Log("✅ 连接健康但满载 → ErrPoolFull")
}

// TestPoolAcquireUnavailable verifies ErrUnavailable fires when no connection
// is healthy at all (FreeSWITCH unreachable / still reconnecting).
func TestPoolAcquireUnavailable(t *testing.T) {
	p := &Pool{
		config: PoolConfig{
			AcquireTimeout: 100 * time.Millisecond,
			Size:           1,
		},
		slots:         []*poolSlot{{}}, // no connection yet
		connAvailable: make(chan struct{}, 1),
		stateCh:       make(chan struct{}, 1),
		ctx:           context.Background(),
	}

	conn, err := p.acquire(context.Background())
	if conn != nil {
		t.Fatalf("expected nil conn")
	}
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable, got %v", err)
	}
	t.Log("✅ 无健康连接 → ErrUnavailable（可重试）")
}

// TestPoolAcquireClosed verifies ErrPoolClosed when pool is closed.
func TestPoolAcquireClosed(t *testing.T) {
	p := &Pool{
		config:  PoolConfig{},
		slots:   nil,
		stateCh: make(chan struct{}, 1),
		ctx:     context.Background(),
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

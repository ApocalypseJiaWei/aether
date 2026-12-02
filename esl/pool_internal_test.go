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
type alwaysAlive struct {
	ev chan *transport.RawResponse
}

func newAlwaysAlive() *alwaysAlive {
	return &alwaysAlive{ev: make(chan *transport.RawResponse)}
}

func (*alwaysAlive) SendCommand(context.Context, string) (*transport.RawResponse, error) {
	return &transport.RawResponse{}, nil
}
func (a *alwaysAlive) Events() <-chan *transport.RawResponse { return a.ev }
func (a *alwaysAlive) Close() error                          { close(a.ev); return nil }
func (a *alwaysAlive) IsAlive() bool                         { return true }

// TestPoolAcquireTimeout verifies ErrPoolFull fires when a healthy connection
// stays at capacity past AcquireTimeout.
func TestPoolAcquireTimeout(t *testing.T) {
	mockConn := &Conn{tr: newAlwaysAlive()}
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

// deadTransport 永远报告不可用，用于验证看门狗替换逻辑。
type deadTransport struct {
	ev chan *transport.RawResponse
}

func newDeadTransport() *deadTransport {
	return &deadTransport{ev: make(chan *transport.RawResponse)}
}

func (d *deadTransport) SendCommand(context.Context, string) (*transport.RawResponse, error) {
	return nil, transport.ErrNotConnected
}
func (d *deadTransport) Events() <-chan *transport.RawResponse { return d.ev }
func (d *deadTransport) Close() error                          { close(d.ev); return nil }
func (d *deadTransport) IsAlive() bool                         { return false }

// TestPoolWatchdogReplacesWedgedConnection 验证：连接长时间不可用时，
// 看门狗会把它整条换掉（关闭旧的、让巡检重新拨号），而不是无限等待自愈。
func TestPoolWatchdogReplacesWedgedConnection(t *testing.T) {
	conn := NewConn(newDeadTransport())
	slot := &poolSlot{
		conn:           conn,
		unhealthySince: time.Now().Add(-3 * time.Minute), // 已经"坏"了 3 分钟
	}
	p := &Pool{
		config: PoolConfig{
			Size:              1,
			MaxCallsPerConn:   10,
			WatchdogUnhealthy: time.Minute,
		},
		slots:   []*poolSlot{slot},
		stateCh: make(chan struct{}, 1),
		ctx:     context.Background(),
	}

	p.watchdog()

	if slot.conn != nil {
		t.Fatal("看门狗未替换不健康连接")
	}
	if got := p.replacements.Load(); got != 1 {
		t.Fatalf("替换计数 = %d，期望 1", got)
	}
	if got := p.Stats().WatchdogReplacements; got != 1 {
		t.Fatalf("Stats 未反映替换次数: %d", got)
	}
	t.Log("✅ 看门狗替换了长时间不可用的连接")
}

// TestPoolWatchdogKeepsHealthyAndIgnoresShortOutage 验证不会误杀：
// 健康连接、以及"刚坏不久"的连接都不应被替换。
func TestPoolWatchdogKeepsHealthyAndIgnoresShortOutage(t *testing.T) {
	healthy := NewConn(newAlwaysAlive())
	recent := NewConn(newDeadTransport())
	defer healthy.Close()
	defer recent.Close()
	p := &Pool{
		config: PoolConfig{Size: 2, WatchdogUnhealthy: time.Minute},
		slots: []*poolSlot{
			{conn: healthy},
			{conn: recent, unhealthySince: time.Now().Add(-10 * time.Second)}, // 只坏了 10s
		},
		stateCh: make(chan struct{}, 1),
		ctx:     context.Background(),
	}

	p.watchdog()

	if p.slots[0].conn == nil {
		t.Fatal("健康连接被误杀")
	}
	if p.slots[1].conn == nil {
		t.Fatal("短暂中断的连接被过早替换")
	}
	if p.replacements.Load() != 0 {
		t.Fatal("不应发生替换")
	}
	t.Log("✅ 看门狗不误杀健康连接与短暂中断")
}

// TestPoolStatsSplitsPlanes 是 issue #2 的回归测试：
// 拆分事件面后，ConnCount/ReadyConns 必须只算命令面，
// EventConns/ReadyEventConns 必须反映事件面，且事件面不可用时 Ready=false。
func TestPoolStatsSplitsPlanes(t *testing.T) {
	cmd := NewConn(newAlwaysAlive())
	ev := NewConn(newAlwaysAlive())
	defer cmd.Close()
	defer ev.Close()

	p := &Pool{
		config:  PoolConfig{Size: 1, EventSize: 1, MaxCallsPerConn: 10},
		slots:   []*poolSlot{{conn: cmd}, {conn: ev, eventPlane: true}},
		stateCh: make(chan struct{}, 1),
		ctx:     context.Background(),
	}

	st := p.Stats()
	if st.ConnCount != 1 {
		t.Errorf("ConnCount = %d，期望 1（只算命令面）", st.ConnCount)
	}
	if st.ReadyConns != 1 {
		t.Errorf("ReadyConns = %d，期望 1", st.ReadyConns)
	}
	if st.EventConns != 1 {
		t.Errorf("EventConns = %d，期望 1", st.EventConns)
	}
	if st.ReadyEventConns != 1 {
		t.Errorf("ReadyEventConns = %d，期望 1", st.ReadyEventConns)
	}
	if !st.Ready {
		t.Error("两个平面都健康时 Ready 应为 true")
	}

	// 事件面掉线：命令面仍健康，但业务收不到事件 → Ready 必须为 false
	p.slots[1].conn = nil
	st = p.Stats()
	if st.ReadyEventConns != 0 {
		t.Errorf("ReadyEventConns = %d，期望 0", st.ReadyEventConns)
	}
	if st.Ready {
		t.Error("事件面不可用时 Ready 必须为 false（否则会交付收不到事件的 Call）")
	}
	t.Log("✅ 双平面统计正确：事件面掉线时 Ready=false")
}

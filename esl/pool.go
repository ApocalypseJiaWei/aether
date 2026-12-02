package esl

import (
	"context"
	"errors"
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
// # Connection transparency
//
// A Pool is designed so that application code never has to reason about the
// FreeSWITCH connection:
//
//   - NewPool never fails because the switch is unreachable; it returns a pool
//     and keeps (re)connecting in the background. Use WaitReady if the process
//     must not accept traffic before the first connection is up.
//   - NewCall blocks until a healthy connection is available (bounded by
//     AcquireTimeout), so a call is never handed a dead connection.
//   - Connections reconnect themselves (see TCPConfig.Heartbeat and
//     ReconnectConfig); the pool only tracks readiness.
//   - Event subscriptions and server-side filters are restored automatically
//     after a reconnect.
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
//	call, err := pool.NewCall(ctx) // waits for a healthy connection
type Pool struct {
	config PoolConfig

	mu    sync.Mutex
	slots []*poolSlot // fixed size, each slot owns at most one Conn
	idx   int         // round-robin cursor

	closed atomic.Bool

	// Semaphore for global call limit
	sem chan struct{}

	// connAvailable is signalled when a call is released, waking up
	// acquire() when all connections are at capacity.
	connAvailable chan struct{}

	// stateCh is signalled whenever a slot changes state (connect /
	// disconnect), waking up WaitReady / acquire.
	stateCh chan struct{}

	// replacements counts connections replaced by the watchdog.
	replacements atomic.Int64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// poolSlot owns one connection slot of the pool.
type poolSlot struct {
	conn       *Conn     // nil until a connection has been established
	eventPlane bool      // dedicated event connection (never hosts calls)
	connecting bool      // a dial is in flight
	lastErr    error     // last dial error (diagnostics)
	since      time.Time // when the current connection was established
	// unhealthySince marks when the slot's connection stopped being usable;
	// the watchdog replaces connections that stay unusable for too long.
	unhealthySince time.Time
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

	// AcquireTimeout bounds how long NewCall waits for a usable slot
	// (a healthy connection with capacity).
	// 0 (default) blocks until a slot frees or ctx is cancelled.
	// When exceeded, NewCall returns ErrPoolFull (capacity) or
	// ErrUnavailable (no healthy connection).
	AcquireTimeout time.Duration

	// CommandTimeout is the default deadline applied to every ESL command
	// whose context has no deadline (default 15s). It keeps a single slow or
	// lost command from blocking a call forever.
	CommandTimeout time.Duration

	// ConnectTimeout bounds one dial attempt (default 5s) and also how long
	// NewPool waits for the first connection before returning anyway.
	ConnectTimeout time.Duration

	// WatchdogUnhealthy is how long a slot may stay unusable before the pool
	// replaces the whole connection (default 2m, 0 disables the watchdog).
	//
	// The transport reconnects on its own; the watchdog is the last line of
	// defence for the pathological case where a Conn is wedged (e.g. its
	// reconnect loop stopped making progress). Replacement is safe: the old
	// Conn is closed first, so it cannot keep reconnecting in parallel.
	WatchdogUnhealthy time.Duration

	// WatchdogInterval is how often the watchdog inspects slots (default 5s).
	WatchdogInterval time.Duration

	// Events limits the server-side event subscription. Empty means
	// "event plain ALL", which delivers every event of the whole switch to
	// every connection — fine for small deployments, expensive at high CPS
	// (events are delivered once per connection). At scale set the exact list
	// you need, e.g. []string{"CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE"}.
	Events []string

	// EventSize splits the event plane out of the command plane.
	//
	// FreeSWITCH delivers events per connection: with N command connections
	// subscribed, every event is sent N times. Setting EventSize > 0 creates
	// that many dedicated event connections (subscribed, no calls) and leaves
	// the Size command connections unsubscribed, so each event is delivered
	// EventSize times instead of Size+EventSize times.
	//
	//	 0 (default) → 保持原行为：每条连接既发命令又收事件
	//	 N > 0       → 拆分为 Size 条命令连接 + N 条事件连接
	//
	// EventSize 1 is the recommended setting for high CPS; use more only if a
	// single event connection becomes the bottleneck.
	EventSize int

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

const (
	defaultPoolSize          = 4
	defaultMaxCallsPerConn   = 50
	defaultCommandTimeout    = 15 * time.Second
	defaultConnectTimeout    = 5 * time.Second
	slotRetryInitial         = 100 * time.Millisecond
	slotRetryMax             = 5 * time.Second
	defaultWatchdogUnhealthy = 2 * time.Minute
	defaultWatchdogInterval  = 5 * time.Second
)

// NewPool creates a Pool and starts connecting in the background.
//
// It does not fail when FreeSWITCH is unreachable: the pool keeps retrying and
// NewCall waits for a healthy connection. It waits up to ConnectTimeout for the
// first connection so that the common case (switch is up) returns a usable pool,
// then returns regardless.
//
// Only a cancelled ctx or an unusable configuration produces an error.
func NewPool(ctx context.Context, cfg PoolConfig) (*Pool, error) {
	if cfg.Addr == "" {
		return nil, errors.New("esl: PoolConfig.Addr is required")
	}
	if cfg.Size <= 0 {
		cfg.Size = defaultPoolSize
	}
	if cfg.MaxCallsPerConn <= 0 {
		cfg.MaxCallsPerConn = defaultMaxCallsPerConn
	}
	if cfg.CommandTimeout <= 0 {
		cfg.CommandTimeout = defaultCommandTimeout
	}
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = defaultConnectTimeout
	}
	if cfg.WatchdogInterval <= 0 {
		cfg.WatchdogInterval = defaultWatchdogInterval
	}
	if cfg.WatchdogUnhealthy < 0 {
		cfg.WatchdogUnhealthy = 0
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	pctx, cancel := context.WithCancel(context.Background())
	pool := &Pool{
		config:        cfg,
		slots:         make([]*poolSlot, 0, cfg.Size+cfg.EventSize),
		sem:           make(chan struct{}, cfg.Size*cfg.MaxCallsPerConn),
		connAvailable: make(chan struct{}, 1),
		stateCh:       make(chan struct{}, 1),
		ctx:           pctx,
		cancel:        cancel,
	}
	for i := 0; i < cfg.Size; i++ {
		pool.slots = append(pool.slots, &poolSlot{})
	}
	for i := 0; i < cfg.EventSize; i++ {
		pool.slots = append(pool.slots, &poolSlot{eventPlane: true})
	}

	// Supervisor keeps every slot connected for the lifetime of the pool.
	pool.wg.Add(1)
	go pool.supervise()

	// Give the first connection a bounded head start, but never require it.
	waitCtx, waitCancel := context.WithTimeout(ctx, cfg.ConnectTimeout)
	defer waitCancel()
	_ = pool.WaitReady(waitCtx)

	return pool, nil
}

// supervise keeps every slot connected: it dials empty slots and forgets dead
// ones, with exponential backoff. It is the only writer of slot.conn.
func (p *Pool) supervise() {
	defer p.wg.Done()

	delay := slotRetryInitial
	for {
		select {
		case <-p.ctx.Done():
			return
		default:
		}

		p.watchdog()
		connected := p.dialMissingSlots()

		// Reset backoff once at least one connection is up (partial health is
		// normal while the switch restarts).
		if connected > 0 {
			delay = slotRetryInitial
		}

		select {
		case <-p.ctx.Done():
			return
		case <-time.After(delay):
		}

		if connected == 0 && delay < slotRetryMax {
			delay *= 2
			if delay > slotRetryMax {
				delay = slotRetryMax
			}
		}
	}
}

// dialMissingSlots dials every slot that has no live connection.
// It returns how many slots are connected after the attempt.
func (p *Pool) dialMissingSlots() int {
	p.mu.Lock()
	type job struct{ slot *poolSlot }
	var jobs []job
	for _, s := range p.slots {
		if s.conn != nil && s.conn.Alive() {
			continue
		}
		// A dead Conn keeps its transport reconnect loop running; only dial a
		// fresh Conn when the slot has none at all.
		if s.conn == nil && !s.connecting {
			s.connecting = true
			jobs = append(jobs, job{s})
		}
	}
	p.mu.Unlock()

	for _, j := range jobs {
		p.wg.Add(1)
		go p.dialSlot(j.slot)
	}

	// Count live slots (including ones the transport reconnected on its own).
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, s := range p.slots {
		if s.conn != nil && s.conn.Alive() {
			n++
		}
	}
	return n
}

// dialSlot establishes one connection for a slot and records the result.
func (p *Pool) dialSlot(slot *poolSlot) {
	defer p.wg.Done()

	ctx, cancel := context.WithTimeout(p.ctx, p.config.ConnectTimeout)
	defer cancel()

	// 拆分模式下：命令面连接不订阅事件（事件只由事件面连接收一份）
	noEvents := !slot.eventPlane && p.config.EventSize > 0
	conn, err := Dial(ctx, ConnConfig{
		Addr:                p.config.Addr,
		Password:            p.config.Password,
		Reconnect:           p.config.Reconnect,
		TCP:                 p.config.TCP,
		CommandTimeout:      p.config.CommandTimeout,
		Events:              p.config.Events,
		NoEventSubscription: noEvents,
	})

	p.mu.Lock()
	slot.connecting = false

	// 拨号是异步的：如果期间池已被关闭，这条新连接必须当场关掉，
	// 否则它会带着 readLoop/eventLoop/心跳 goroutine 永久泄漏。
	if p.closed.Load() {
		p.mu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		return
	}

	if err != nil {
		slot.lastErr = err
		p.mu.Unlock()
		if p.config.Logger != nil {
			p.config.Logger.Printf("esl: pool dial %s failed: %v", p.config.Addr, err)
		}
		p.signalState()
		return
	}
	slot.conn = conn
	slot.lastErr = nil
	slot.since = time.Now()
	p.mu.Unlock()

	p.signalState()
}

// watchdog replaces connections that have been unusable for too long.
//
// The transport normally recovers by itself; this exists for the pathological
// case where it does not (wedged reconnect loop, half-dead socket that the
// heartbeat keeps probing forever). Replacement is: close the old Conn (which
// stops its goroutines and its reconnect loop) and let the supervisor dial a
// fresh one into the slot — never two live Conn objects for one slot.
func (p *Pool) watchdog() {
	limit := p.config.WatchdogUnhealthy
	if limit <= 0 {
		return
	}
	now := time.Now()

	var victims []*Conn
	p.mu.Lock()
	for _, s := range p.slots {
		if s.conn == nil {
			s.unhealthySince = time.Time{}
			continue
		}
		if s.conn.Alive() {
			s.unhealthySince = time.Time{}
			continue
		}
		// 用有界重连看得见的状态判断：连接不可用就开始计时
		if s.unhealthySince.IsZero() {
			s.unhealthySince = now
			continue
		}
		if now.Sub(s.unhealthySince) < limit {
			continue
		}
		victims = append(victims, s.conn)
		s.conn = nil
		s.unhealthySince = time.Time{}
	}
	p.mu.Unlock()

	for _, old := range victims {
		if p.config.Logger != nil {
			p.config.Logger.Printf("esl: watchdog replacing unhealthy connection (unusable for %v)", limit)
		}
		_ = old.Close() // 停掉旧 Conn 的所有 goroutine 与重连循环
		p.replacements.Add(1)
	}
	if len(victims) > 0 {
		p.signalState()
	}
}

// signalState wakes up anything waiting on pool readiness.
func (p *Pool) signalState() {
	select {
	case p.stateCh <- struct{}{}:
	default:
	}
}

// WaitReady blocks until at least one connection is ready.
//
// Applications that must not accept traffic before FreeSWITCH is reachable can
// use it instead of failing on a connection error:
//
//	if err := pool.WaitReady(ctx); err != nil { ... }
func (p *Pool) WaitReady(ctx context.Context) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if p.Ready() {
			return nil
		}
		if p.closed.Load() {
			return ErrPoolClosed
		}
		select {
		case <-p.ctx.Done():
			return ErrPoolClosed
		case <-p.stateCh:
		case <-ticker.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Ready reports whether the pool can carry calls: at least one healthy command
// connection, and — when the event plane is split — at least one healthy event
// connection (otherwise calls would never receive events).
func (p *Pool) Ready() bool {
	return p.readyCount() > 0 && p.eventReady()
}

// readyCount returns the number of healthy command-plane connections.
func (p *Pool) readyCount() int { return p.readyPlaneCount(false) }

// readyPlaneCount counts healthy slots of one plane.
func (p *Pool) readyPlaneCount(eventPlane bool) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, s := range p.slots {
		if s.eventPlane != eventPlane {
			continue
		}
		if s.conn != nil && s.conn.Alive() {
			n++
		}
	}
	return n
}

// eventReady reports whether the event plane can deliver events.
// When the pool is not split, the command connections carry the events.
func (p *Pool) eventReady() bool {
	if p.config.EventSize == 0 {
		return p.readyCount() > 0
	}
	return p.readyPlaneCount(true) > 0
}

// acquire picks a healthy connection using round-robin.
//
// It blocks while no connection is healthy (bounded by AcquireTimeout) so that
// callers are never handed a dead connection, and blocks while all healthy
// connections are at capacity.
//
// Returns ErrPoolClosed if the pool is closed, ErrUnavailable if no healthy
// connection appeared in time, ErrPoolFull if every healthy connection stayed
// at capacity.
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
		if p.closed.Load() {
			return nil, ErrPoolClosed
		}

		p.mu.Lock()
		healthy := 0
		for i := 0; i < len(p.slots); i++ {
			idx := (p.idx + i) % len(p.slots)
			slot := p.slots[idx]
			if slot.eventPlane || slot.conn == nil || !slot.conn.Alive() {
				continue
			}
			healthy++
			if slot.conn.callsActive.Load() < int64(p.config.MaxCallsPerConn) {
				p.idx = (idx + 1) % len(p.slots)
				conn := slot.conn
				p.mu.Unlock()
				return conn, nil
			}
		}
		p.mu.Unlock()

		select {
		case <-p.stateCh:
		case <-p.connAvailable:
		case <-time.After(20 * time.Millisecond):
		case <-timeoutCh:
			if healthy == 0 {
				return nil, ErrUnavailable
			}
			return nil, ErrPoolFull
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// eventConn returns a healthy event-plane connection, or nil when the pool is
// not split (events then travel on the command connection itself).
func (p *Pool) eventConn(ctx context.Context) (*Conn, error) {
	if p.config.EventSize == 0 {
		return nil, nil
	}
	for {
		p.mu.Lock()
		for _, s := range p.slots {
			if s.eventPlane && s.conn != nil && s.conn.Alive() {
				c := s.conn
				p.mu.Unlock()
				return c, nil
			}
		}
		p.mu.Unlock()

		if p.closed.Load() {
			return nil, ErrPoolClosed
		}
		select {
		case <-p.stateCh:
		case <-time.After(20 * time.Millisecond):
		case <-ctx.Done():
			return nil, ErrUnavailable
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
// It waits until a healthy connection has capacity (bounded by
// AcquireTimeout), so callers never see a connection-level failure: a
// temporarily unreachable FreeSWITCH shows up as a bounded wait, then as
// ErrUnavailable.
func (p *Pool) NewCall(ctx context.Context) (*Call, error) {
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}

	// Acquire the global capacity slot. This must honour AcquireTimeout too,
	// otherwise "pool is full" would surface as a generic ctx timeout instead
	// of the retryable ErrPoolFull the caller can act on.
	var fullTimeout <-chan time.Time
	if p.config.AcquireTimeout > 0 {
		timer := time.NewTimer(p.config.AcquireTimeout)
		defer timer.Stop()
		fullTimeout = timer.C
	}
	select {
	case p.sem <- struct{}{}:
	case <-fullTimeout:
		return nil, ErrPoolFull
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	conn, err := p.acquire(ctx)
	if err != nil {
		<-p.sem // release on failure
		return nil, err
	}

	// 拆分模式下先拿到一条可用的事件连接；拿不到就不能交付 Call
	// （否则业务会收到一个永远没有事件的 Call）。
	evsrc, err := p.eventConn(ctx)
	if err != nil {
		<-p.sem
		return nil, err
	}

	callCtx, callCancel := context.WithCancel(ctx)
	call := &Call{
		conn:   conn,
		evsrc:  evsrc,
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
	p.cancel() // stops the supervisor and every slot dial

	p.mu.Lock()
	conns := make([]*Conn, 0, len(p.slots))
	for _, s := range p.slots {
		if s.conn != nil {
			conns = append(conns, s.conn)
			s.conn = nil
		}
	}
	p.mu.Unlock()

	for _, conn := range conns {
		conn.Close()
	}
	p.wg.Wait()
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
	p.cancel()

	// Wait for all active calls to complete (poll with 50ms interval)
	for {
		busy := 0
		p.mu.Lock()
		for _, s := range p.slots {
			if s.conn != nil {
				busy += int(s.conn.callsActive.Load())
			}
		}
		p.mu.Unlock()

		if busy == 0 {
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
	conns := make([]*Conn, 0, len(p.slots))
	for _, s := range p.slots {
		if s.conn != nil {
			conns = append(conns, s.conn)
			s.conn = nil
		}
	}
	p.mu.Unlock()

	for _, conn := range conns {
		conn.Close()
	}
	p.wg.Wait()
	return nil
}

// Stats returns pool-wide statistics.
func (p *Pool) Stats() PoolStats {
	p.mu.Lock()
	defer p.mu.Unlock()

	var (
		totalCreated, totalActive, totalCmds, totalReconn, totalResubFail, totalEvents int64
		ready, readyEvent, connCount                                                   int
		cached                                                                         int64
		fsVersion                                                                      string
		lastErr                                                                        error
	)
	for _, s := range p.slots {
		if s.eventPlane {
			// 事件面连接不占呼叫容量，只统计就绪情况与事件量
			if s.conn == nil {
				continue
			}
			if s.conn.Alive() {
				readyEvent++
			}
			st := s.conn.Stats()
			totalEvents += st.EventsReceived
			cached += int64(st.CachedEvents)
			if fsVersion == "" {
				fsVersion = st.FSVersion
			}
			continue
		}

		connCount++
		if s.conn == nil {
			if s.lastErr != nil {
				lastErr = s.lastErr
			}
			continue
		}
		st := s.conn.Stats()
		totalCreated += st.CallsCreated
		totalActive += st.CallsActive
		totalCmds += st.CmdsSent
		totalReconn += st.Reconnects
		totalResubFail += st.ResubscribeFailures
		totalEvents += st.EventsReceived
		cached += int64(st.CachedEvents)
		if fsVersion == "" {
			fsVersion = st.FSVersion
		}
		// 复用 Alive() 判断，避免把正在重连的连接算成就绪
		if s.conn.Alive() {
			ready++
		}
	}

	// 拆分模式下，事件面不可用等于"能打电话但收不到事件"，不能算 Ready
	planeReady := ready > 0 && (p.config.EventSize == 0 || readyEvent > 0)

	ps := PoolStats{
		ConnCount:            connCount,
		ReadyConns:           ready,
		EventConns:           p.config.EventSize,
		ReadyEventConns:      readyEvent,
		Ready:                planeReady,
		FSVersion:            fsVersion,
		CallsCreated:         totalCreated,
		CallsActive:          totalActive,
		CmdsSent:             totalCmds,
		Reconnects:           totalReconn,
		ResubscribeFailures:  totalResubFail,
		WatchdogReplacements: p.replacements.Load(),
		CachedEvents:         cached,
		EventsReceived:       totalEvents,
		MaxCalls:             p.config.Size * p.config.MaxCallsPerConn,
	}
	if lastErr != nil {
		ps.LastError = lastErr.Error()
	}
	return ps
}

// PoolStats holds pool-level statistics.
type PoolStats struct {
	ConnCount  int // command-plane connection slots
	ReadyConns int // command-plane connections currently usable
	// EventConns / ReadyEventConns describe the dedicated event plane
	// (both 0 when the pool is not split).
	EventConns      int
	ReadyEventConns int
	Ready           bool // command plane (and event plane when split) usable
	// LastError is the most recent dial error, for diagnostics when no
	// connection is ready.
	LastError string
	// WatchdogReplacements counts connections force-replaced after staying
	// unusable past WatchdogUnhealthy. A steadily growing value means the
	// transport cannot recover on its own; investigate before raising limits.
	WatchdogReplacements int64

	CallsCreated int64 // total calls created
	CallsActive  int64 // currently active calls
	CmdsSent     int64 // total commands sent
	Reconnects   int64 // total reconnections
	// ResubscribeFailures counts reconnects where event subscription could not
	// be restored: the connection is up but receiving no events until the next
	// successful reconnect. Alert on any increase.
	ResubscribeFailures int64
	// EventsReceived is the total number of events read across all connections.
	// With "event plain ALL" every connection receives every switch event, so
	// this grows with connection count — watch it when sizing the pool.
	EventsReceived int64
	// FSVersion is the FreeSWITCH version of the first connected node.
	// Confirm it against docs/COMPATIBILITY.md before upgrading FreeSWITCH.
	FSVersion string
	// CachedEvents is the total size of the "arrived before subscribe" caches.
	// It is bounded by connection count × EventCacheSize, so a monotonically
	// growing value indicates a bug, not load.
	CachedEvents int64
	MaxCalls     int // maximum concurrent calls
}

// Package esl — Conn: a single TCP connection to FreeSWITCH with event routing.
//
// A Conn can host multiple Calls. Events are dispatched to the correct Call
// by Unique-ID, Caller-Unique-ID, or Job-UUID.
//
// Design, inspired by:
//   - shimaore/esl (TS): single-connection multi-call + emit_later race handling
//   - percipia/eslgo (Go): callEventListener three-level dispatch
//   - greenswitch (Python): event handler registration + context manager
package esl

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// resubscribeTimeout bounds the post-reconnect "event plain ALL" attempt.
//
// Event subscriptions are per-connection server state: a reconnected connection
// receives no events until this succeeds. It must therefore be bounded — a peer
// that is still unresponsive would otherwise block the reconnect pipeline.
const resubscribeTimeout = 5 * time.Second

// Conn is an ESL connection to FreeSWITCH that can host multiple Calls.
//
// Conn internals:
//   - 1 Transport (TCP connection)
//   - 1 eventLoop (event routing goroutine)
//   - N Calls (logical calls sharing the same Transport)
//
// Concurrency-safe: all methods are safe for concurrent goroutine use.
type Conn struct {
	tr transport.Transport

	// Event routing
	mu          sync.RWMutex
	subscribers map[string]*subscription // Unique-ID → channel

	// later 是「订阅前到达的事件」竞态缓存。它是长稳最容易出问题的地方：
	// 连接订阅了 event plain ALL，会看到整台交换机的所有事件，如果不加限
	// 制，每个历史 UUID 都会永久驻留一份完整事件（长期运行 = 内存持续增长）。
	// 因此这里同时限制容量与存活时间。
	later    map[string]*cachedEvent
	laterSeq []string // 插入顺序，用于 O(1) 淘汰
	laterTTL time.Duration
	laterCap int

	// Server-side filters ("header value"). They live on the connection and
	// are therefore lost when the TCP connection is replaced; keep them so the
	// reconnect path can replay them and callers never notice.
	filtersMu sync.Mutex
	filters   []string

	// cmdTimeout is applied to commands whose ctx carries no deadline, so a
	// lost reply can never block a call forever.
	cmdTimeout time.Duration

	// fsVersion is the FreeSWITCH version string reported by the switch at
	// connect time ("FreeSWITCH Version 1.11.1-release+git~..."), captured so
	// operators can confirm the compatibility matrix at runtime.
	fsVersion atomic.Value // string

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Stats
	callsCreated        atomic.Int64
	callsActive         atomic.Int64
	cmdsSent            atomic.Int64
	reconnects          atomic.Int64
	resubscribeFailures atomic.Int64
	eventsRecv          atomic.Int64
}

// cachedEvent 是竞态缓存里的一条事件：带上写入时间以便按 TTL 淘汰。
type cachedEvent struct {
	ev *Event
	at time.Time
}

// ConnConfig configures a connection.
type ConnConfig struct {
	Addr     string
	Password string
	// Reconnect auto-reconnect config (nil uses defaults).
	Reconnect *ReconnectConfig
	// TCP connection config (nil uses defaults).
	TCP *transport.TCPConfig
	// EventBufSize for internal event channel (default 256).
	EventBufSize int

	// CommandTimeout is the default deadline for commands whose context has
	// none (default 15s). Keeps a lost reply from blocking a call forever.
	CommandTimeout time.Duration

	// EventCacheTTL bounds how long an event is kept for the
	// "arrived before subscribe" race (default 5s). 0 disables the cache
	// timestamping (entries only bounded by EventCacheSize).
	EventCacheTTL time.Duration

	// EventCacheSize caps the number of cached events (default 1024).
	EventCacheSize int

	// NoEventSubscription disables the server-side event subscription
	// entirely. Used for control-plane-only connections when the pool splits
	// the event plane out (PoolConfig.EventSize > 0): only the dedicated event
	// connections subscribe, so each event is delivered once instead of once
	// per connection.
	NoEventSubscription bool

	// Events limits the server-side subscription. Empty = "event plain ALL".
	//
	// 重要：连接订阅的事件是「整台交换机」的，而且每条连接都会各收一份。
	// 高并发场景下 ALL 会让同一条事件被复制 N 份（N = 连接数），这是吞吐
	// 与 CPU 的主要放大器。按需指定事件名可把事件量降到 1/N。
	Events []string
}

// ReconnectConfig holds reconnection parameters.
type ReconnectConfig struct {
	InitialDelay Duration // first retry delay (default 200ms)
	MaxDelay     Duration // max retry delay (default 5s)
}

// NewConn creates a Conn backed by an arbitrary Transport.
//
// This is primarily for testing with mock transports. For production,
// use Dial or Pool.
func NewConn(tr transport.Transport) *Conn {
	tctx, cancel := context.WithCancel(context.Background())
	c := &Conn{
		tr:          tr,
		subscribers: make(map[string]*subscription),
		later:       make(map[string]*cachedEvent, 64),
		laterTTL:    5 * time.Second,
		laterCap:    1024,
		ctx:         tctx,
		cancel:      cancel,
		cmdTimeout:  15 * time.Second,
	}
	c.wg.Add(1)
	go c.eventLoop()
	c.wg.Add(1)
	go c.sweepLater()
	return c
}

// Dial connects to FreeSWITCH and returns a Conn.
//
// This is the low-level entry point. Most users should use Pool instead.
func Dial(ctx context.Context, cfg ConnConfig) (*Conn, error) {
	if cfg.Reconnect == nil {
		cfg.Reconnect = &ReconnectConfig{
			InitialDelay: 200 * Millisecond,
			MaxDelay:     5 * Second,
		}
	}

	tcpCfg := cfg.TCP
	if tcpCfg == nil {
		tcpCfg = &transport.TCPConfig{}
	}
	if cfg.EventBufSize > 0 {
		tcpCfg.EventBufSize = cfg.EventBufSize
	}

	t, err := transport.DialTCP(ctx, cfg.Addr, cfg.Password, tcpCfg)
	if err != nil {
		return nil, err
	}

	tctx, cancel := context.WithCancel(context.Background())
	cmdTimeout := cfg.CommandTimeout
	if cmdTimeout <= 0 {
		cmdTimeout = 15 * time.Second
	}
	eventTTL := cfg.EventCacheTTL
	if eventTTL <= 0 {
		eventTTL = 5 * time.Second
	}
	eventCap := cfg.EventCacheSize
	if eventCap <= 0 {
		eventCap = 1024
	}

	c := &Conn{
		tr:          t,
		subscribers: make(map[string]*subscription),
		later:       make(map[string]*cachedEvent, 64),
		laterTTL:    eventTTL,
		laterCap:    eventCap,
		ctx:         tctx,
		cancel:      cancel,
		cmdTimeout:  cmdTimeout,
	}

	// Enable reconnect
	if rt, ok := c.tr.(transport.ReconnectableTransport); ok {
		rt.EnableReconnect(cfg.Reconnect.InitialDelay, cfg.Reconnect.MaxDelay)
		rt.OnReconnect(func(tr transport.Transport) error {
			c.reconnects.Add(1)
			// Re-subscribe with its own deadline. Event subscriptions are
			// per-connection server state, so a reconnected connection receives
			// nothing until this succeeds. If the peer is still unresponsive the
			// attempt must fail fast: the heartbeat will force another reconnect.
			if cfg.NoEventSubscription {
				return nil // 控制面连接：无需恢复订阅
			}
			ctx, cancel := context.WithTimeout(tctx, resubscribeTimeout)
			defer cancel()
			if _, err := tr.SendCommand(ctx, eventSubscription(cfg.Events)); err != nil {
				c.resubscribeFailures.Add(1)
				return nil
			}
			// Replay server-side filters: also per-connection state, and losing
			// them silently would change which events reach the application.
			for _, f := range c.filterSnapshot() {
				if _, err := tr.SendCommand(ctx, f); err != nil {
					c.resubscribeFailures.Add(1)
					return nil
				}
			}
			return nil
		})
	}

	// Subscribe to events (ALL by default; a list is strongly recommended at scale).
	// Control-plane-only connections skip this entirely.
	if !cfg.NoEventSubscription {
		t.SendCommand(tctx, eventSubscription(cfg.Events))
	}

	// Best-effort FreeSWITCH version capture (used by stats and the
	// compatibility checker). Failure never prevents the connection.
	c.detectFSVersion(tctx)

	// Start event router
	c.wg.Add(1)
	go c.eventLoop()

	// 周期性淘汰竞态缓存，避免长期运行时无界增长
	c.wg.Add(1)
	go c.sweepLater()

	return c, nil
}

// NewCall creates a Call on this Conn directly (without Pool).
//
// For most use cases, prefer Pool.NewCall(). Use this only when you
// need a single, unpooled connection.
func (c *Conn) NewCall(ctx context.Context) *Call {
	return c.newCall(ctx)
}

// Filter adds a server-side event filter on this connection.
//
// Only events matching the header=value pair will be received.
// Call FilterDelete to remove it.
//
// Example:
//
//	conn.Filter(ctx, "Unique-ID", "d29a070f-40ff-43d8-8b9d-d369b2389dfe")
func (c *Conn) Filter(ctx context.Context, header, value string) error {
	if _, err := c.sendCommand(ctx, "filter "+header+" "+value); err != nil {
		return err
	}
	cmd := "filter " + header + " " + value
	c.filtersMu.Lock()
	c.filters = append(c.filters, cmd)
	c.filtersMu.Unlock()
	return nil
}

// filterSnapshot returns a copy of the active server-side filters.
func (c *Conn) filterSnapshot() []string {
	c.filtersMu.Lock()
	defer c.filtersMu.Unlock()
	out := make([]string, len(c.filters))
	copy(out, c.filters)
	return out
}

// FilterDelete removes a previously set event filter.
func (c *Conn) FilterDelete(ctx context.Context, header, value string) error {
	if _, err := c.sendCommand(ctx, "filter delete "+header+" "+value); err != nil {
		return err
	}
	cmd := "filter " + header + " " + value
	c.filtersMu.Lock()
	for i, f := range c.filters {
		if f == cmd {
			c.filters = append(c.filters[:i], c.filters[i+1:]...)
			break
		}
	}
	c.filtersMu.Unlock()
	return nil
}

// newCall creates a Call on this Conn without any pool tracking.
// Internal use only.
func (c *Conn) newCall(ctx context.Context) *Call {
	c.callsCreated.Add(1)
	c.callsActive.Add(1)

	callCtx, callCancel := context.WithCancel(ctx)

	call := &Call{
		conn:   c,
		evsrc:  c, // 直连模式：命令与事件同一条连接
		events: make(chan *Event, 64),
		ctx:    callCtx,
		cancel: callCancel,
	}
	return call
}

// removeCall decrements the active call count. Called by Call.Close().
func (c *Conn) removeCall() {
	c.callsActive.Add(-1)
}

// sendCommand sends an ESL command and returns the response.
//
// If ctx has no deadline, cmdTimeout is applied: a lost reply must surface as a
// timeout instead of blocking the calling business logic indefinitely.
func (c *Conn) sendCommand(ctx context.Context, cmd string) (*transport.RawResponse, error) {
	if c.cmdTimeout > 0 {
		if _, ok := ctx.Deadline(); !ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, c.cmdTimeout)
			defer cancel()
		}
	}
	c.cmdsSent.Add(1)
	return c.tr.SendCommand(ctx, cmd)
}

// Close shuts down the connection and all active Calls.
func (c *Conn) Close() error {
	c.cancel()
	c.tr.Close() // closes Events() channel → eventLoop exits
	c.wg.Wait()
	return nil
}

// Stats returns connection statistics.
func (c *Conn) Stats() ConnStats {
	return ConnStats{
		CallsCreated:        c.callsCreated.Load(),
		CallsActive:         c.callsActive.Load(),
		CmdsSent:            c.cmdsSent.Load(),
		Reconnects:          c.reconnects.Load(),
		ResubscribeFailures: c.resubscribeFailures.Load(),
		CachedEvents:        int64(c.CachedEvents()),
		EventsReceived:      c.eventsRecv.Load(),
		FSVersion:           c.FSVersion(),
	}
}

// Transport returns the underlying transport (for advanced use).
func (c *Conn) Transport() transport.Transport { return c.tr }

// detectFSVersion queries "api version" and stores the raw version string.
func (c *Conn) detectFSVersion(ctx context.Context) {
	vctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	resp, err := c.sendCommand(vctx, "api version")
	if err != nil || resp == nil {
		return
	}
	if v := parseFSVersion(resp.Body); v != "" {
		c.fsVersion.Store(v)
	}
}

// FSVersion returns the FreeSWITCH version reported at connect time, e.g.
// "1.11.1-release+git~20260526T204126Z~c2c59645f6~64bit". Empty when unknown.
func (c *Conn) FSVersion() string {
	if v, ok := c.fsVersion.Load().(string); ok {
		return v
	}
	return ""
}

// FSVersionShort returns the leading numeric version ("1.11.1") or "".
func (c *Conn) FSVersionShort() string {
	return shortFSVersion(c.FSVersion())
}

// parseFSVersion extracts the version token from an "api version" reply.
func parseFSVersion(body string) string {
	body = strings.TrimSpace(body)
	const prefix = "FreeSWITCH Version "
	if i := strings.Index(body, prefix); i >= 0 {
		rest := strings.TrimSpace(body[i+len(prefix):])
		if f := strings.Fields(rest); len(f) > 0 {
			return f[0]
		}
	}
	return ""
}

// shortFSVersion keeps only the leading x.y.z of a version token.
func shortFSVersion(v string) string {
	if v == "" {
		return ""
	}
	for i := 0; i < len(v); i++ {
		ch := v[i]
		if ch >= '0' && ch <= '9' || ch == '.' {
			continue
		}
		return v[:i]
	}
	return v
}

// Alive reports whether the underlying connection is currently usable.
//
// While the transport is reconnecting this returns false; calls waiting on the
// pool are held until it recovers, so application code rarely needs this.
func (c *Conn) Alive() bool { return c.tr.IsAlive() }

// eventSubscription builds the "event" command for the requested event list.
// Empty list means subscribe to everything (FreeSWITCH's "event plain ALL").
func eventSubscription(events []string) string {
	if len(events) == 0 {
		return "event plain ALL"
	}
	return "event plain " + strings.Join(events, " ")
}

// ConnStats holds connection-level counters.
type ConnStats struct {
	CallsCreated int64
	CallsActive  int64
	CmdsSent     int64
	Reconnects   int64
	// ResubscribeFailures counts reconnects where "event plain ALL" could not be
	// restored — while non-zero, this connection is connected but receives no
	// events, and the heartbeat will force another reconnect.
	ResubscribeFailures int64
	// CachedEvents is the current size of the race cache (bounded, see
	// EventCacheSize/EventCacheTTL).
	CachedEvents int64
	// FSVersion is the FreeSWITCH version reported at connect time.
	FSVersion string
	// EventsReceived counts every event this connection read from the wire.
	// It scales with (connections × switch event rate), which is why high-CPS
	// deployments should narrow PoolConfig.Events instead of using ALL.
	EventsReceived int64
}

// ─── subscription ─────────────────────────────────────────────────────────────

type subscription struct {
	ch      chan *Event
	unsubFn func()
}

// ─── eventLoop ────────────────────────────────────────────────────────────────

func (c *Conn) eventLoop() {
	defer c.wg.Done()

	for raw := range c.tr.Events() {
		c.eventsRecv.Add(1)
		ev := &Event{RawResponse: raw}

		// Dispatch keys: Unique-ID → Caller-Unique-ID → Job-UUID
		// Use HeaderCI for case-insensitive matching (FreeSWITCH versions
		// send Job-UUID sometimes as "Job-Uuid" with lowercase 'u').
		keys := []string{
			raw.HeaderCI("Unique-ID"),
			raw.HeaderCI("Caller-Unique-ID"),
			raw.HeaderCI("Job-UUID"),
		}

		// 一次读锁内完成三级查找：高并发下每个事件都要走这里，减少锁往返
		var sub *subscription
		c.mu.RLock()
		for _, key := range keys {
			if key == "" {
				continue
			}
			if s, ok := c.subscribers[key]; ok {
				sub = s
				break
			}
		}
		c.mu.RUnlock()

		dispatched := false
		if sub != nil {
			select {
			case sub.ch <- ev:
			default: // Call too slow, drop event
			}
			dispatched = true
		}

		// Race handling (emit_later): cache events that arrived before subscription.
		// 缓存必须有限：连接能看到整台交换机的事件，无限缓存会让长期运行的
		// 服务内存持续增长。
		if !dispatched {
			for _, key := range keys {
				if key == "" {
					continue
				}
				c.mu.Lock()
				if _, exists := c.subscribers[key]; !exists {
					c.putLaterLocked(key, ev)
				}
				c.mu.Unlock()
				break
			}
		}
	}
}

// putLaterLocked stores a race-cache entry, enforcing size and TTL bounds.
// Caller must hold c.mu.
func (c *Conn) putLaterLocked(key string, ev *Event) {
	now := time.Now()

	// 尺寸到顶：先按 TTL 清理，再按插入顺序淘汰最旧的（O(1)，不做排序）。
	// 高并发下这里每秒会被调用上千次，不能有 O(n log n)。
	if c.laterCap > 0 && len(c.later) >= c.laterCap {
		c.evictExpiredLocked(now)
		for c.laterCap > 0 && len(c.later) >= c.laterCap && len(c.laterSeq) > 0 {
			oldest := c.laterSeq[0]
			c.laterSeq = c.laterSeq[1:]
			delete(c.later, oldest)
		}
	}
	if _, exists := c.later[key]; !exists {
		c.laterSeq = append(c.laterSeq, key)
	}
	c.later[key] = &cachedEvent{ev: ev, at: now}
}

// evictExpiredLocked drops entries older than the TTL. Caller must hold c.mu.
func (c *Conn) evictExpiredLocked(now time.Time) {
	if c.laterTTL <= 0 {
		return
	}
	deadline := now.Add(-c.laterTTL)
	for k, e := range c.later {
		if e.at.Before(deadline) {
			delete(c.later, k)
		}
	}
	// 队列里可能残留已删除的键，压缩一次，避免无限增长
	if len(c.laterSeq) > 2*len(c.later)+64 {
		kept := c.laterSeq[:0]
		for _, k := range c.laterSeq {
			if _, ok := c.later[k]; ok {
				kept = append(kept, k)
			}
		}
		c.laterSeq = kept
	}
}

// sweepLater periodically drops expired race-cache entries so a long-idle
// connection does not keep memory for events nobody will ever subscribe to.
func (c *Conn) sweepLater() {
	defer c.wg.Done()
	interval := c.laterTTL
	if interval <= 0 || interval > 30*time.Second {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case now := <-ticker.C:
			c.mu.Lock()
			c.evictExpiredLocked(now)
			c.mu.Unlock()
		}
	}
}

// CachedEvents returns the number of events currently held by the
// "arrived before subscribe" race cache. Healthy long-running processes keep
// this bounded; use it to prove there is no unbounded growth.
func (c *Conn) CachedEvents() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.later)
}

// subscribe registers an event channel for a UUID.
func (c *Conn) subscribe(uuid string) (<-chan *Event, func()) {
	ch := make(chan *Event, 64)
	unsub := func() {
		c.mu.Lock()
		delete(c.subscribers, uuid)
		delete(c.later, uuid)
		c.mu.Unlock()
	}

	c.mu.Lock()
	// Check later cache first (race: event arrived before subscription)
	if cached, ok := c.later[uuid]; ok {
		delete(c.later, uuid)
		c.mu.Unlock()
		go func() {
			select {
			case ch <- cached.ev:
			default:
			}
		}()
	} else {
		c.mu.Unlock()
	}

	c.mu.Lock()
	c.subscribers[uuid] = &subscription{ch: ch, unsubFn: unsub}
	c.mu.Unlock()

	return ch, unsub
}

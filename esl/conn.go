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
	later       map[string]*Event        // race cache (event arrived before Subscribe)

	// Server-side filters ("header value"). They live on the connection and
	// are therefore lost when the TCP connection is replaced; keep them so the
	// reconnect path can replay them and callers never notice.
	filtersMu sync.Mutex
	filters   []string

	// cmdTimeout is applied to commands whose ctx carries no deadline, so a
	// lost reply can never block a call forever.
	cmdTimeout time.Duration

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
		later:       make(map[string]*Event, 64),
		ctx:         tctx,
		cancel:      cancel,
	}
	c.wg.Add(1)
	go c.eventLoop()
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

	c := &Conn{
		tr:          t,
		subscribers: make(map[string]*subscription),
		later:       make(map[string]*Event, 64),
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
			ctx, cancel := context.WithTimeout(tctx, resubscribeTimeout)
			defer cancel()
			if _, err := tr.SendCommand(ctx, "event plain ALL"); err != nil {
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

	// Subscribe to all events
	t.SendCommand(tctx, "event plain ALL")

	// Start event router
	c.wg.Add(1)
	go c.eventLoop()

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
	}
}

// Transport returns the underlying transport (for advanced use).
func (c *Conn) Transport() transport.Transport { return c.tr }

// Alive reports whether the underlying connection is currently usable.
//
// While the transport is reconnecting this returns false; calls waiting on the
// pool are held until it recovers, so application code rarely needs this.
func (c *Conn) Alive() bool { return c.tr.IsAlive() }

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
		ev := &Event{RawResponse: raw}

		// Dispatch keys: Unique-ID → Caller-Unique-ID → Job-UUID
		// Use HeaderCI for case-insensitive matching (FreeSWITCH versions
		// send Job-UUID sometimes as "Job-Uuid" with lowercase 'u').
		keys := []string{
			raw.HeaderCI("Unique-ID"),
			raw.HeaderCI("Caller-Unique-ID"),
			raw.HeaderCI("Job-UUID"),
		}

		dispatched := false
		for _, key := range keys {
			if key == "" {
				continue
			}
			c.mu.RLock()
			sub, ok := c.subscribers[key]
			c.mu.RUnlock()
			if ok {
				select {
				case sub.ch <- ev:
				default: // Call too slow, drop event
				}
				dispatched = true
				break
			}
		}

		// Race handling (emit_later): cache events that arrived before subscription
		if !dispatched {
			for _, key := range keys {
				if key == "" {
					continue
				}
				c.mu.Lock()
				if _, exists := c.subscribers[key]; !exists {
					c.later[key] = ev
				}
				c.mu.Unlock()
				break
			}
		}
	}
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
			case ch <- cached:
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

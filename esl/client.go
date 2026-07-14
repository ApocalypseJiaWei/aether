// Package esl defines the core ESL (Event Socket Library) connection layer.
//
// Design, inspired by:
//   - shimaore/esl (TS): single-connection multi-call + emit_later race handling
//   - percipia/eslgo (Go): callEventListener three-level dispatch
//   - greenswitch (Python): event handler registration + context manager
//   - our own: SessionManager semaphore + SafeGo + transport
//
// Core idea:
//   Client = 1 TCP connection + event router
//   Call   = 1 logical call (shares Client's connection, events isolated by UUID)
package esl

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

var (
	ErrCallClosed = errors.New("call closed")
)

// ─── Client ───────────────────────────────────────────────────────────────────

// Client is an ESL connection to FreeSWITCH that can host multiple Calls.
//
// Client internals:
//   - 1 Transport (TCP connection)
//   - 1 eventLoop (event routing goroutine)
//   - N Calls (logical calls sharing the same Transport)
//
// Concurrency-safe: all methods are safe for concurrent goroutine use.
type Client struct {
	transport transport.Transport

	// Event routing (inspired by eslgo callEventListener + esl emit_later)
	mu          sync.RWMutex
	subscribers map[string]*subscription // Unique-ID → channel
	later       map[string]*RawEvent     // race cache (event arrived before Subscribe)

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Stats
	callsCreated atomic.Int64
	callsActive  atomic.Int64
	cmdsSent     atomic.Int64
	reconnects   atomic.Int64
}

// ClientConfig configures a client connection.
type ClientConfig struct {
	Addr     string
	Password string
	// MaxCalls maximum concurrent calls (0 = unlimited)
	MaxCalls int
	// Reconnect auto-reconnect config (nil = disabled)
	Reconnect *ReconnectConfig
	// TCP connection config
	TCP *transport.TCPConfig
}

// ReconnectConfig holds reconnection parameters.
type ReconnectConfig struct {
	InitialDelay time.Duration // first retry delay (default 200ms)
	MaxDelay     time.Duration // max retry delay (default 5s)
}

// Dial connects to FreeSWITCH.
func Dial(ctx context.Context, cfg ClientConfig) (*Client, error) {
	if cfg.Reconnect == nil {
		cfg.Reconnect = &ReconnectConfig{
			InitialDelay: 200 * time.Millisecond,
			MaxDelay:     5 * time.Second,
		}
	}

	t, err := transport.DialTCP(ctx, cfg.Addr, cfg.Password, cfg.TCP)
	if err != nil {
		return nil, err
	}

	tctx, cancel := context.WithCancel(context.Background())

	c := &Client{
		transport:   t,
		subscribers: make(map[string]*subscription),
		later:       make(map[string]*RawEvent, 64),
		ctx:         tctx,
		cancel:      cancel,
	}

	// Enable reconnect
	if rt, ok := c.transport.(transport.ReconnectableTransport); ok {
		rt.EnableReconnect(cfg.Reconnect.InitialDelay, cfg.Reconnect.MaxDelay)
		rt.OnReconnect(func(tr transport.Transport) error {
			c.reconnects.Add(1)
			tr.SendCommand(tctx, "event plain ALL") // re-subscribe after reconnect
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

// NewCall creates a new logical call.
//
// Does NOT create a TCP connection. All Calls share the Client's Transport.
// The returned Call has its own isolated event channel.
func (c *Client) NewCall(ctx context.Context) *Call {
	c.callsCreated.Add(1)
	c.callsActive.Add(1)

	callCtx, callCancel := context.WithCancel(ctx)

	call := &Call{
		client:     c,
		events:     make(chan *RawEvent, 64),
		ctx:        callCtx,
		cancel:     callCancel,
	}
	return call
}

// Close shuts down the client and all active Calls.
func (c *Client) Close() error {
	c.cancel()
	// Close transport FIRST — this closes Events() channel,
	// which causes eventLoop's range loop to exit
	c.transport.Close()
	// Now wait for eventLoop to finish
	c.wg.Wait()
	return nil
}

// Stats returns connection statistics.
func (c *Client) Stats() ClientStats {
	return ClientStats{
		CallsCreated: c.callsCreated.Load(),
		CallsActive:  c.callsActive.Load(),
		CmdsSent:     c.cmdsSent.Load(),
		Reconnects:   c.reconnects.Load(),
	}
}

// ClientStats holds client-level counters.
type ClientStats struct {
	CallsCreated int64
	CallsActive  int64
	CmdsSent     int64
	Reconnects   int64
}

// ─── subscription ─────────────────────────────────────────────────────────────

type subscription struct {
	ch      chan *RawEvent
	unsubFn func() // cleanup later cache on unsubscribe
}

// ─── eventLoop ────────────────────────────────────────────────────────────────

// eventLoop reads events from Transport and dispatches them to the
// matching Call by Unique-ID.
//
// Inspired by:
//   - eslgo: callEventListener three-level dispatch (Unique-ID → Caller-Unique-ID → Job-UUID)
//   - esl: emit_later race cache
func (c *Client) eventLoop() {
	defer c.wg.Done()

	for ev := range c.transport.Events() {
		raw := &RawEvent{RawResponse: ev}

		// Dispatch keys: Unique-ID → Caller-Unique-ID → Job-UUID → broadcast
		keys := []string{
			ev.Header("Unique-ID"),
			ev.Header("Caller-Unique-ID"),
			ev.Header("Job-UUID"),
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
				case sub.ch <- raw:
				default: // Call too slow, drop event
				}
				dispatched = true
				break // deliver to first match only
			}
		}

		// Race handling (inspired by esl emit_later):
		// If event arrived before subscriber was registered, cache it.
		// Subscribe() will check the cache first.
		if !dispatched {
			for _, key := range keys {
				if key == "" {
					continue
				}
				c.mu.Lock()
				if _, exists := c.subscribers[key]; !exists {
					c.later[key] = raw
				}
				c.mu.Unlock()
				break
			}
		}
	}
}

// subscribe registers an event channel for a UUID (inspired by esl waitAsync).
func (c *Client) subscribe(uuid string) (<-chan *RawEvent, func()) {
	ch := make(chan *RawEvent, 64)
	unsub := func() {
		c.mu.Lock()
		delete(c.subscribers, uuid)
		delete(c.later, uuid)
		c.mu.Unlock()
	}

	c.mu.Lock()
	// Race handling: check later cache first (event may have arrived before Subscribe)
	if cached, ok := c.later[uuid]; ok {
		delete(c.later, uuid)
		c.mu.Unlock()
		// Async delivery to avoid blocking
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

// ─── Call ─────────────────────────────────────────────────────────────────────

// Call represents a logical call, sharing the Client's Transport.
//
// Each Call has its own isolated event channel (receives only events
// relevant to this call).
type Call struct {
	client *Client
	events chan *RawEvent  // isolated event channel
	uuid   string          // currently bound UUID (set after creation)
	ctx    context.Context
	cancel context.CancelFunc
	unsub  func()          // unsubscribe from Client event routing
	wg     sync.WaitGroup

	closed  atomic.Bool
	closeMu sync.Mutex
}

// Bind associates this Call with a UUID, starting event reception.
//
// Should be called before originate. UUID is typically pre-generated
// via create_uuid.
// Inspired by: eslgo callEventListener subscription by Unique-ID.
func (call *Call) Bind(uuid string) {
	call.uuid = uuid
	ch, unsub := call.client.subscribe(uuid)

	// proxyEvents: forward from Client's channel to Call's isolated channel
	call.unsub = unsub
	call.wg.Add(1)
	go func() {
		defer call.wg.Done()
		for {
			select {
			case ev, ok := <-ch:
				if !ok {
					return
				}
				select {
				case call.events <- ev:
				case <-call.ctx.Done():
					return
				}
			case <-call.ctx.Done():
				return
			}
		}
	}()
}

// Exec sends an ESL command (proxied to the shared Transport).
//
// Inspired by esl enqueue serialization → our Transport's writeMu handles it.
func (call *Call) Exec(ctx context.Context, cmd string) (*RawEvent, error) {
	call.client.cmdsSent.Add(1)
	resp, err := call.client.transport.SendCommand(ctx, cmd)
	if err != nil {
		return nil, err
	}
	return &RawEvent{RawResponse: resp}, nil
}

// Events returns the call's isolated event channel.
func (call *Call) Events() <-chan *RawEvent {
	return call.events
}

// SendMsg sends a sendmsg command to the bound UUID.
func (call *Call) SendMsg(ctx context.Context, headers map[string]string, body string) error {
	cmd := "sendmsg " + call.uuid + "\n"
	for k, v := range headers {
		cmd += k + ": " + v + "\n"
	}
	if body != "" {
		cmd += "\n" + body
	}
	_, err := call.Exec(ctx, cmd)
	return err
}

// SafeGo starts a goroutine with lifecycle tracking.
func (call *Call) SafeGo(fn func()) {
	call.wg.Add(1)
	go func() {
		defer call.wg.Done()
		fn()
	}()
}

// Context returns the Call's context.
func (call *Call) Context() context.Context {
	return call.ctx
}

// Close shuts down the Call and releases resources.
func (call *Call) Close() error {
	call.closeMu.Lock()
	if call.closed.Swap(true) {
		call.closeMu.Unlock()
		return nil // idempotent
	}
	call.closeMu.Unlock()

	call.cancel()
	call.wg.Wait()

	if call.unsub != nil {
		call.unsub()
	}

	call.client.callsActive.Add(-1)
	return nil
}

// WaitFor waits for a specific event (inspired by esl onceAsync).
func (call *Call) WaitFor(eventName string, timeout time.Duration) (*RawEvent, error) {
	ctx, cancel := context.WithTimeout(call.ctx, timeout)
	defer cancel()

	for {
		select {
		case ev, ok := <-call.events:
			if !ok {
				return nil, ErrCallClosed
			}
			if ev.Header("Event-Name") == eventName {
				return ev, nil
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// ─── RawEvent ─────────────────────────────────────────────────────────────────

// RawEvent wraps transport.RawResponse.
type RawEvent struct {
	*transport.RawResponse
}

// Name returns the Event-Name header.
func (e *RawEvent) Name() string { return e.Header("Event-Name") }

// Get returns a header value.
func (e *RawEvent) Get(key string) string { return e.Header(key) }

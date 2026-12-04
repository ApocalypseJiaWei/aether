package esl

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// NodeEvent is one event observed on a cluster node, tagged with its origin.
type NodeEvent struct {
	Node  string
	Event *Event
}

// Synthetic events emitted by the cluster itself (not by FreeSWITCH).
const (
	// EventNodeDown is emitted when a node is demoted. Headers carry
	// Lost-UUIDs (comma separated) and Lost-Count for calls that were in flight.
	EventNodeDown = "AETHER_NODE_DOWN"
)

// observerCritical are the event names that must survive a slow consumer: they
// drive call control. Everything else is best effort.
var observerCritical = []string{
	"DTMF",
	"CHANNEL_ANSWER",
	"CHANNEL_BRIDGE",
	"CHANNEL_HANGUP",
	"CHANNEL_HANGUP_COMPLETE",
	EventNodeDown,
}

const (
	observerNormalCap   = 512
	observerCriticalCap = 256
	observerRetryMin    = 200 * time.Millisecond
	observerRetryMax    = 5 * time.Second
)

// eventFanout is the bounded, two-class queue between the observers and the
// application.
//
// Same rationale as the inbound queue: the observer must never block (a blocked
// reader stalls that node's stream), and losing a DTMF or a hangup is not the
// same as losing a CHANNEL_STATE. A slow cluster-wide consumer therefore never
// affects any individual Call.
type eventFanout struct {
	mu       sync.Mutex
	critical []NodeEvent
	normal   []NodeEvent
	out      chan NodeEvent
	closed   chan struct{}
	once     sync.Once
	notify   chan struct{}

	dropped         atomic.Int64
	droppedCritical atomic.Int64
}

func newEventFanout(buffer int) *eventFanout {
	if buffer <= 0 {
		buffer = 1024
	}
	f := &eventFanout{
		out:    make(chan NodeEvent, buffer),
		closed: make(chan struct{}),
		notify: make(chan struct{}, 1),
	}
	go f.run()
	return f
}

func isObserverCritical(name string) bool {
	for _, n := range observerCritical {
		if n == name {
			return true
		}
	}
	return false
}

// push enqueues without blocking.
func (f *eventFanout) push(ne NodeEvent) {
	if ne.Event == nil {
		return
	}
	critical := isObserverCritical(ne.Event.Name())

	f.mu.Lock()
	if critical {
		if len(f.critical) >= observerCriticalCap {
			f.critical = f.critical[1:]
			f.droppedCritical.Add(1)
		}
		f.critical = append(f.critical, ne)
	} else {
		if len(f.normal) >= observerNormalCap {
			f.normal = f.normal[1:]
			f.dropped.Add(1)
		}
		f.normal = append(f.normal, ne)
	}
	f.mu.Unlock()

	select {
	case f.notify <- struct{}{}:
	default:
	}
}

func (f *eventFanout) pop() (NodeEvent, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.critical) > 0 {
		ne := f.critical[0]
		f.critical = f.critical[1:]
		return ne, true
	}
	if len(f.normal) > 0 {
		ne := f.normal[0]
		f.normal = f.normal[1:]
		return ne, true
	}
	return NodeEvent{}, false
}

// run pumps queued events into the public channel (owned by Cluster).
func (f *eventFanout) run() {
	for {
		for {
			ne, ok := f.pop()
			if !ok {
				break
			}
			select {
			case f.out <- ne:
			case <-f.closed:
				return
			}
		}
		select {
		case <-f.notify:
		case <-f.closed:
			return
		}
	}
}

func (f *eventFanout) close() {
	f.once.Do(func() { close(f.closed) })
}

// observer keeps one dedicated ESL connection per node, subscribed to the events
// the cluster wants to see.
//
// It deliberately does not touch Conn or Call: events here come from a separate
// connection, so a slow cluster-wide consumer cannot delay any call's events,
// and calls started outside this process (e.g. inbound through Kamailio) are
// visible too.
type observer struct {
	node     string
	addr     string
	password string
	events   []string
	logf     func(string, ...any)
	push     func(NodeEvent)

	connected atomic.Bool
}

// run keeps the observer connected until ctx is done.
func (o *observer) run(ctx context.Context) {
	delay := time.Duration(0)
	for {
		if ctx.Err() != nil {
			return
		}
		err := o.connectAndPump(ctx)
		o.connected.Store(false)
		if ctx.Err() != nil {
			return
		}
		if err != nil && o.logf != nil {
			o.logf("esl: observer %s: %v", o.node, err)
		}
		// 退避重连：从 observerRetryMin 起步，指数到 observerRetryMax
		if delay == 0 {
			delay = observerRetryMin
		} else if delay < observerRetryMax {
			delay *= 2
			if delay > observerRetryMax {
				delay = observerRetryMax
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// connectAndPump dials, subscribes and forwards events until the connection dies.
func (o *observer) connectAndPump(ctx context.Context) error {
	tr, err := transport.DialTCP(ctx, o.addr, o.password, nil)
	if err != nil {
		return err
	}
	defer tr.Close()
	o.connected.Store(true)

	sub := "event plain"
	if len(o.events) > 0 {
		sub += " " + strings.Join(o.events, " ")
	}
	if _, err := tr.SendCommand(ctx, sub); err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case raw, ok := <-tr.Events():
			if !ok {
				return nil
			}
			if raw == nil {
				continue
			}
			o.push(NodeEvent{Node: o.node, Event: &Event{RawResponse: raw}})
		}
	}
}

// Connected reports whether the observer currently holds a subscription.
func (o *observer) Connected() bool { return o.connected.Load() }

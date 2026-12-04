package inbound

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// defaultCriticalEvents are the events a call-control flow cannot afford to
// lose. Under load every event is drained from the socket the same way, but the
// handler may be slow: dropping a CHANNEL_STATE is harmless, dropping a DTMF
// digit or the hangup means the application never learns what happened.
var defaultCriticalEvents = []string{
	"DTMF",
	"CHANNEL_ANSWER",
	"CHANNEL_BRIDGE",
	"CHANNEL_HANGUP",
	"CHANNEL_HANGUP_COMPLETE",
}

const (
	// normalCapacity matches the historical buffer size, so behaviour for
	// well-behaved handlers is unchanged.
	normalCapacity = 64
	// criticalCapacity is deliberately generous: if this many critical events
	// are pending the handler is not reading at all.
	criticalCapacity = 256
)

// eventQueue is a bounded, two-class queue between the socket reader and the
// handler.
//
// The reader must never block (a blocked reader stops parsing the socket and the
// call stalls), so both push paths are non-blocking:
//
//   - normal events evict the oldest normal event when full;
//   - critical events have their own budget, so a burst of chatter cannot push
//     a DTMF or a hangup out of the queue.
//
// A dedicated goroutine pops (critical first) into the public channel, which
// keeps Call.Events() a plain receive-only channel.
type eventQueue struct {
	mu       sync.Mutex
	critical []*Frame
	normal   []*Frame
	notify   chan struct{} // cap 1, coalescing wake-up
	closed   chan struct{}
	once     sync.Once

	criticalSet map[string]struct{}

	dropped         atomic.Int64
	droppedCritical atomic.Int64
}

func newEventQueue(critical []string) *eventQueue {
	set := make(map[string]struct{}, len(defaultCriticalEvents)+len(critical))
	for _, n := range defaultCriticalEvents {
		set[n] = struct{}{}
	}
	for _, n := range critical {
		if n = strings.TrimSpace(n); n != "" {
			set[n] = struct{}{}
		}
	}
	return &eventQueue{
		notify:      make(chan struct{}, 1),
		closed:      make(chan struct{}),
		criticalSet: set,
	}
}

// isCritical reports whether the event must survive a backlog.
func (q *eventQueue) isCritical(name string) bool {
	_, ok := q.criticalSet[name]
	return ok
}

// push enqueues without blocking.
func (q *eventQueue) push(f *Frame) {
	if f == nil {
		return
	}
	q.mu.Lock()
	if q.isCritical(f.Get("Event-Name")) {
		if len(q.critical) >= criticalCapacity {
			// 临界事件也满了：handler 完全没在读。丢最旧的临界事件并计数，
			// 让监控看得见"有事件丢了"，而不是静默。
			q.critical = q.critical[1:]
			q.droppedCritical.Add(1)
		}
		q.critical = append(q.critical, f)
	} else {
		if len(q.normal) >= normalCapacity {
			q.normal = q.normal[1:]
			q.dropped.Add(1)
		}
		q.normal = append(q.normal, f)
	}
	q.mu.Unlock()

	select {
	case q.notify <- struct{}{}:
	default:
	}
}

// pop returns the next event, critical first, or nil when empty.
func (q *eventQueue) pop() *Frame {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.critical) > 0 {
		f := q.critical[0]
		q.critical = q.critical[1:]
		return f
	}
	if len(q.normal) > 0 {
		f := q.normal[0]
		q.normal = q.normal[1:]
		return f
	}
	return nil
}

// close stops the runner; pending events are discarded.
func (q *eventQueue) close() {
	q.once.Do(func() { close(q.closed) })
}

// drainGrace bounds how long a closing queue keeps delivering already-queued
// events. FreeSWITCH sends CHANNEL_HANGUP_COMPLETE (and friends) just before the
// socket goes away; without this grace the handler would lose the tail of every
// call.
const drainGrace = 300 * time.Millisecond

// run pumps the queue into out until the queue is closed. It owns out and closes
// it on exit, so `for ev := range call.Events()` terminates.
func (q *eventQueue) run(out chan *Frame) {
	defer close(out)
	for {
		// 一次唤醒尽量把队列清空，减少调度开销
		for {
			f := q.pop()
			if f == nil {
				break
			}
			select {
			case out <- f:
			case <-q.closed:
				// 关键：f 已经从队列 pop 出来了，直接 flush 会把它丢掉——
				// 而关闭瞬间手上这条往往正是 CHANNEL_HANGUP_COMPLETE。
				q.flushPending(out, f, drainGrace)
				return
			}
		}
		select {
		case <-q.notify:
		case <-q.closed:
			q.flushPending(out, nil, drainGrace)
			return
		}
	}
}

// flushPending delivers one already-popped frame (may be nil) and then whatever
// is still queued, waiting at most grace for the receiver.
func (q *eventQueue) flushPending(out chan *Frame, pending *Frame, grace time.Duration) bool {
	deadline := time.Now().Add(grace)
	f := pending
	for {
		if f == nil {
			f = q.pop()
		}
		if f == nil {
			return true
		}
		remain := time.Until(deadline)
		if remain <= 0 {
			q.dropped.Add(1)
			return false
		}
		t := time.NewTimer(remain)
		select {
		case out <- f:
			t.Stop()
			f = nil
		case <-t.C:
			q.dropped.Add(1)
			return false
		}
	}
}

// pending reports how many events are queued (tests and diagnostics).
func (q *eventQueue) pending() (critical, normal int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.critical), len(q.normal)
}

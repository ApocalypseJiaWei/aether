package esl

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Call represents a single logical call sharing a Conn's TCP connection.
//
// Each Call has its own isolated event channel. Events are routed by UUID.
//
// Typical lifecycle:
//
//	call := pool.NewCall(ctx)
//	call.Originate(ctx, OriginateRequest{...})
//	defer call.Close()
//	for ev := range call.Events() { ... }
type Call struct {
	conn   *Conn
	events chan *Event // isolated event channel
	uuid   string      // bound UUID

	ctx    context.Context
	cancel context.CancelFunc
	unsub  func() // unsubscribe from Conn event routing
	wg     sync.WaitGroup

	pool   *Pool    // nil if created directly via Conn
	closed atomic.Bool
	mu     sync.Mutex
}

// ─── Construction ──────────────────────────────────────────────────────────────

// newCallOnPool creates a Call attached to a Pool.
func newCallOnPool(pool *Pool, ctx context.Context) (*Call, error) {
	conn := pool.acquire(ctx)
	if conn == nil {
		return nil, ErrPoolClosed
	}

	callCtx, callCancel := context.WithCancel(ctx)
	call := &Call{
		conn:   conn,
		events: make(chan *Event, 64),
		ctx:    callCtx,
		cancel: callCancel,
		pool:   pool,
	}
	conn.callsCreated.Add(1)
	conn.callsActive.Add(1)
	return call, nil
}

// ─── Originate ─────────────────────────────────────────────────────────────────

// OriginateRequest holds parameters for Call.Originate.
type OriginateRequest struct {
	// Destination is the dial string (e.g. "sofia/gateway/gw1/13800138000").
	Destination string

	// CallerID is the caller ID number presented to the destination.
	CallerID string

	// App is the application to execute on answer ("park", "echo", "bridge", etc.).
	App string

	// AppArgs are optional arguments for App.
	AppArgs string

	// Timeout is the originate timeout in seconds (default 60).
	Timeout int

	// Variables are channel variables set before the call.
	Variables map[string]string

	// AsyncOriginate, if true, uses bgapi (non-blocking). Default is true.
	AsyncOriginate bool
}

// Originate initiates a call and binds this Call to the channel UUID.
//
// On success, the Call's Events() channel will receive CHANNEL_* events
// for this call.
func (call *Call) Originate(ctx context.Context, req OriginateRequest) error {
	if req.Timeout <= 0 {
		req.Timeout = 60
	}

	// Pre-generate UUID
	resp, err := call.conn.sendCommand(ctx, "api create_uuid")
	if err != nil {
		return err
	}
	uuid := strings.TrimSpace(resp.Body)
	if strings.HasPrefix(uuid, "-ERR") {
		return &OriginateError{Reason: uuid}
	}
	call.uuid = uuid

	// Build originate string
	var sb strings.Builder
	sb.WriteString("{")
	sb.WriteString("origination_uuid=")
	sb.WriteString(uuid)
	if req.CallerID != "" {
		sb.WriteString(",origination_caller_id_number=")
		sb.WriteString(req.CallerID)
	}
	for k, v := range req.Variables {
		sb.WriteString(",")
		sb.WriteString(k)
		sb.WriteString("=")
		sb.WriteString(v)
	}
	sb.WriteString("}")
	sb.WriteString(req.Destination)

	if req.App != "" {
		sb.WriteString(" &")
		sb.WriteString(req.App)
		if req.AppArgs != "" {
			sb.WriteString("(")
			sb.WriteString(req.AppArgs)
			sb.WriteString(")")
		}
	}

	prefix := "bgapi originate "
	if !req.AsyncOriginate {
		prefix = "api originate "
	}
	cmd := prefix + sb.String()

	// Bind before originate so we don't miss events
	call.bind(uuid)

	resp, err = call.conn.sendCommand(ctx, cmd)
	if err != nil {
		return err
	}
	body := strings.TrimSpace(resp.Body)
	if strings.HasPrefix(body, "-ERR") {
		return &OriginateError{UUID: uuid, Reason: body}
	}

	return nil
}

// BindUUID associates this Call with a UUID, starting event reception.
//
// Use when you've pre-generated a UUID (e.g. for outbound socket).
// Originate() calls this internally.
func (call *Call) BindUUID(uuid string) {
	call.bind(uuid)
}

// bind subscribes to Conn events for this Call's UUID.
func (call *Call) bind(uuid string) {
	ch, unsub := call.conn.subscribe(uuid)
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

// ─── Call Control ─────────────────────────────────────────────────────────────

// Bridge bridges the A-leg to a destination.
func (call *Call) Bridge(ctx context.Context, dest string) error {
	return call.SendMsg(ctx, map[string]string{
		"call-command":     "execute",
		"execute-app-name": "bridge",
		"execute-app-arg":  dest,
	})
}

// Hangup hangs up the call with an optional cause.
func (call *Call) Hangup(ctx context.Context, cause string) error {
	hdrs := map[string]string{
		"call-command": "hangup",
	}
	if cause != "" {
		hdrs["hangup-cause"] = cause
	}
	return call.SendMsg(ctx, hdrs)
}

// Answer answers the call.
func (call *Call) Answer(ctx context.Context) error {
	return call.SendMsg(ctx, map[string]string{
		"call-command":     "execute",
		"execute-app-name": "answer",
	})
}

// Playback plays an audio file to the call.
func (call *Call) Playback(ctx context.Context, file string) error {
	return call.SendMsg(ctx, map[string]string{
		"call-command":     "execute",
		"execute-app-name": "playback",
		"execute-app-arg":  file,
	})
}

// Set sets a channel variable.
func (call *Call) Set(ctx context.Context, name, value string) error {
	return call.SendMsg(ctx, map[string]string{
		"call-command":     "execute",
		"execute-app-name": "set",
		"execute-app-arg":  name + "=" + value,
	})
}

// RecordSession starts recording the call.
func (call *Call) RecordSession(ctx context.Context, path string) error {
	return call.SendMsg(ctx, map[string]string{
		"call-command":     "execute",
		"execute-app-name": "record_session",
		"execute-app-arg":  path,
	})
}

// SendMsg sends a sendmsg command to this Call's channel.
func (call *Call) SendMsg(ctx context.Context, headers map[string]string) error {
	return call.sendMsg(ctx, headers, "")
}

// SendMsgOpt is a functional option for Call.SendMsgWith.
//
// Example:
//
//	call.SendMsgWith(ctx,
//	    esl.CallCommand("execute"),
//	    esl.ExecuteApp("bridge", "sofia/gateway/gw/1000"),
//	)
type SendMsgOpt func(headers map[string]string)

// CallCommand sets the call-command header (e.g. "execute", "hangup").
func CallCommand(cmd string) SendMsgOpt {
	return func(h map[string]string) { h["call-command"] = cmd }
}

// ExecuteApp sets call-command=execute plus execute-app-name and execute-app-arg.
func ExecuteApp(name, arg string) SendMsgOpt {
	return func(h map[string]string) {
		h["call-command"] = "execute"
		h["execute-app-name"] = name
		if arg != "" {
			h["execute-app-arg"] = arg
		}
	}
}

// HangupCause sets call-command=hangup with an optional hangup cause.
func HangupCause(cause string) SendMsgOpt {
	return func(h map[string]string) {
		h["call-command"] = "hangup"
		if cause != "" {
			h["hangup-cause"] = cause
		}
	}
}

// EventLock sets event-lock on a sendmsg.
func EventLock(lock bool) SendMsgOpt {
	return func(h map[string]string) {
		if lock {
			h["event-lock"] = "true"
		}
	}
}

// OptHeader sets an arbitrary sendmsg header.
func OptHeader(key, value string) SendMsgOpt {
	return func(h map[string]string) { h[key] = value }
}

// SendMsgWith sends a sendmsg command using functional options.
//
// This provides type-safe header construction as an alternative to
// the raw map[string]string API.
//
// Example:
//
//	call.SendMsgWith(ctx,
//	    esl.CallCommand("execute"),
//	    esl.ExecuteApp("playback", "/tmp/beep.wav"),
//	    esl.EventLock(true),
//	)
func (call *Call) SendMsgWith(ctx context.Context, opts ...SendMsgOpt) error {
	headers := make(map[string]string, len(opts)+1)
	for _, opt := range opts {
		opt(headers)
	}
	return call.sendMsg(ctx, headers, "")
}

// sendMsg is the internal implementation with optional body.
func (call *Call) sendMsg(ctx context.Context, headers map[string]string, body string) error {
	if call.uuid == "" {
		return fmt.Errorf("esl: call has no UUID (call Originate first)")
	}
	var sb strings.Builder
	sb.WriteString("sendmsg ")
	sb.WriteString(call.uuid)
	sb.WriteString("\n")
	for k, v := range headers {
		sb.WriteString(k)
		sb.WriteString(": ")
		sb.WriteString(v)
		sb.WriteString("\n")
	}
	if body != "" {
		// Content-Length header must be set by caller if body is non-empty
		sb.WriteString("\n")
		sb.WriteString(body)
	}
	_, err := call.conn.sendCommand(ctx, sb.String())
	return err
}

// ─── API Commands ──────────────────────────────────────────────────────────────

// API sends a synchronous API command and returns the response body.
//
//	uuid, _ := call.API(ctx, "create_uuid")
func (call *Call) API(ctx context.Context, cmd string) (string, error) {
	resp, err := call.conn.sendCommand(ctx, "api "+cmd)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(resp.Body), nil
}

// BGAPI sends an asynchronous API command and returns the Job-UUID.
//
//	jobID, _ := call.BGAPI(ctx, "originate sofia/gateway/gw1/1000 &echo")
func (call *Call) BGAPI(ctx context.Context, cmd string) (string, error) {
	resp, err := call.conn.sendCommand(ctx, "bgapi "+cmd)
	if err != nil {
		return "", err
	}
	jobUUID := resp.Header("Job-UUID")
	if jobUUID == "" {
		jobUUID = resp.Header("Job-Uuid")
	}
	if jobUUID == "" {
		return "", fmt.Errorf("esl: bgapi did not return Job-UUID: %s", resp.Body)
	}
	return jobUUID, nil
}

// ─── Events ───────────────────────────────────────────────────────────────────

// Events returns the Call's isolated event channel.
//
// The channel is NOT closed on Call.Close(). The goroutine that feeds it
// exits when the Call's context is cancelled. Use the Call's context or
// a select with ctx.Done() to stop reading — a bare for-range will block
// forever after Close().
//
//	// Correct usage:
//	for {
//	    select {
//	    case ev, ok := <-call.Events():
//	        if !ok { return }
//	        // process ev
//	    case <-ctx.Done():
//	        return
//	    }
//	}
func (call *Call) Events() <-chan *Event {
	return call.events
}

// WaitFor waits for a specific event by Event-Name.
func (call *Call) WaitFor(ctx context.Context, eventName string) (*Event, error) {
	for {
		select {
		case ev, ok := <-call.events:
			if !ok {
				return nil, ErrCallClosed
			}
			if ev.Name() == eventName {
				return ev, nil
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// WaitForAnswer waits for CHANNEL_ANSWER. Returns nil on success.
func (call *Call) WaitForAnswer(ctx context.Context) error {
	_, err := call.WaitFor(ctx, "CHANNEL_ANSWER")
	return err
}

// WaitForHangup waits for CHANNEL_HANGUP_COMPLETE and returns hangup details.
func (call *Call) WaitForHangup(ctx context.Context) (*HangupInfo, error) {
	ev, err := call.WaitFor(ctx, "CHANNEL_HANGUP_COMPLETE")
	if err != nil {
		return nil, err
	}
	info := &HangupInfo{}
	info.FromEvent(ev)
	return info, nil
}

// WaitForAny waits for any of the specified events.
func (call *Call) WaitForAny(ctx context.Context, eventNames ...string) (*Event, error) {
	set := make(map[string]struct{}, len(eventNames))
	for _, n := range eventNames {
		set[n] = struct{}{}
	}
	for {
		select {
		case ev, ok := <-call.events:
			if !ok {
				return nil, ErrCallClosed
			}
			if _, ok := set[ev.Name()]; ok {
				return ev, nil
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Consume drains and discards events (useful when you're done listening).
func (call *Call) Consume() {
	for {
		select {
		case <-call.events:
		default:
			return
		}
	}
}

// ─── Accessors ─────────────────────────────────────────────────────────────────

// UUID returns the call's bound UUID, or "" if not yet originated.
func (call *Call) UUID() string { return call.uuid }

// Context returns the Call's context (cancelled on Close).
func (call *Call) Context() context.Context { return call.ctx }

// Filter adds a server-side event filter on this Call's connection.
//
// Convenience wrapper around Conn.Filter. Note: the filter applies
// to the entire Conn, affecting all Calls on it.
func (call *Call) Filter(ctx context.Context, header, value string) error {
	return call.conn.Filter(ctx, header, value)
}

// FilterDelete removes a server-side event filter on this Call's connection.
func (call *Call) FilterDelete(ctx context.Context, header, value string) error {
	return call.conn.FilterDelete(ctx, header, value)
}

// ─── Lifecycle ─────────────────────────────────────────────────────────────────

// Close shuts down the Call and releases resources.
//
// Idempotent: safe to call multiple times.
func (call *Call) Close() error {
	call.mu.Lock()
	if call.closed.Swap(true) {
		call.mu.Unlock()
		return nil
	}
	call.mu.Unlock()

	call.cancel()
	call.wg.Wait()

	if call.unsub != nil {
		call.unsub()
	}

	if call.pool != nil {
		call.pool.release(call.conn)
	}
	call.conn.removeCall() // always decrement active count

	return nil
}

// ─── Convenience types ────────────────────────────────────────────────────────

// Duration alias for backward-compatible config types.
type Duration = time.Duration

// Constants for common durations in config.
const (
	Millisecond = time.Millisecond
	Second      = time.Second
)

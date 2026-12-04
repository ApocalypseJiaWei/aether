package esl

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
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
	conn *Conn
	// evsrc 是事件的来源连接。默认与 conn 相同；当连接池把事件面拆出去时，
	// 它指向专用的事件连接——命令走 conn，事件只从一条连接收一份。
	evsrc  *Conn
	events chan *Event // isolated event channel
	uuid   string      // bound UUID

	ctx    context.Context
	cancel context.CancelFunc
	unsub  func() // unsubscribe from Conn event routing
	wg     sync.WaitGroup

	pool   *Pool // nil if created directly via Conn
	closed atomic.Bool
	mu     sync.Mutex

	// onBind / onClose 是集群记账用的内部钩子：Call 拿到 UUID 时登记，
	// 关闭时注销。不导出，不影响公开 API。
	onBind  func(uuid string)
	onClose func()
}

// ─── Construction ──────────────────────────────────────────────────────────────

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

	// AsyncOriginate selects bgapi (true) or api (false) for the originate.
	//
	// The zero value is false, which means a SYNCHRONOUS originate: the call
	// blocks until FreeSWITCH finishes originating (for loopback/echo dial
	// strings that is seconds), and because commands are serialized per
	// connection, every other Call on the same connection waits too.
	//
	// Set it to true for softphone-style behaviour: originate returns as soon
	// as the job is queued and the outcome arrives as channel events.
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

	// Pre-generate UUID.
	//
	// 这一步是幂等的前置动作（只是取一个新 UUID），且在连接刚断开/正在重连时
	// 最容易被撞上。这里重试几次，让业务不必自己处理"刚好赶上重连窗口"。
	resp, err := call.sendWithRetry(ctx, "api create_uuid")
	if err != nil {
		return err
	}
	uuid := strings.TrimSpace(resp.Body)
	if strings.HasPrefix(uuid, "-") {
		return &OriginateError{Reason: uuid}
	}
	call.uuid = uuid

	// Build originate string
	var sb strings.Builder
	sb.WriteString("{")
	sb.WriteString("origination_uuid=")
	sb.WriteString(uuid)
	if req.Timeout > 0 {
		// 实际生效的无应答超时；原先只赋默认值却没写进命令，等于被忽略
		sb.WriteString(",originate_timeout=")
		sb.WriteString(strconv.Itoa(req.Timeout))
	}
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
	// FreeSWITCH 用 "-ERR ..." 表示拒绝、"-USAGE ..." 表示参数不合法，
	// 二者都是失败，统一按前缀 "-" 判定。
	if strings.HasPrefix(body, "-") {
		return &OriginateError{UUID: uuid, Reason: body}
	}
	// bgapi 的错误落在 Reply-Text 上（api 才在 body 里）：不同步检查会
	// 把「号码不存在/拨号串非法」这类立即失败当成成功返回。
	if reply := strings.TrimSpace(resp.HeaderCI("Reply-Text")); strings.HasPrefix(reply, "-ERR") {
		return &OriginateError{UUID: uuid, Reason: reply}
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
// Safe to call multiple times: previous subscription is closed first.
// eventSource 返回接收事件的连接（默认就是命令连接）。
func (call *Call) eventSource() *Conn {
	if call.evsrc != nil {
		return call.evsrc
	}
	return call.conn
}

func (call *Call) bind(uuid string) {
	// Close previous subscription if any
	if call.unsub != nil {
		call.unsub()
	}
	call.uuid = uuid
	if call.onBind != nil {
		call.onBind(uuid)
	}

	ch, unsub := call.eventSource().subscribe(uuid)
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
func (call *Call) SendMsgWith(ctx context.Context, opts ...SendMsgType) error {
	headers := make(map[string]string, len(opts)+1)
	var body string
	for _, opt := range opts {
		opt(headers, &body)
	}
	return call.sendMsg(ctx, headers, body)
}

// sendWithRetry 对幂等命令做短暂重试：连接正在重连时 SendCommand 会立即
// 返回 ErrNotConnected，稍等即可恢复。非连接类错误不重试。
func (call *Call) sendWithRetry(ctx context.Context, cmd string) (*transport.RawResponse, error) {
	const attempts = 8
	var lastErr error
	for i := 0; i < attempts; i++ {
		resp, err := call.conn.sendCommand(ctx, cmd)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if !isRetryableConnErr(err) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return nil, lastErr
}

// isRetryableConnErr 判断错误是否来自"连接暂不可用/刚断开"。
func isRetryableConnErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, transport.ErrNotConnected) || errors.Is(err, ErrConnClosed) {
		return true
	}
	var de *transport.DisconnectError
	if errors.As(err, &de) {
		return true
	}
	// 连接被关闭时底层返回 EOF / use of closed network connection
	msg := err.Error()
	return strings.Contains(msg, "disconnected") || strings.Contains(msg, "EOF")
}

// sendMsg is the internal implementation with optional body.
func (call *Call) sendMsg(ctx context.Context, headers map[string]string, body string) error {
	if call.uuid == "" {
		return fmt.Errorf("esl: call has no UUID (call Originate first)")
	}
	var sb strings.Builder
	sb.WriteString("sendmsg ")
	sb.WriteString(call.uuid)
	sb.WriteString("\r\n")
	for k, v := range headers {
		sb.WriteString(k)
		sb.WriteString(": ")
		sb.WriteString(v)
		sb.WriteString("\r\n")
	}
	if body != "" {
		sb.WriteString("Content-Length: ")
		sb.WriteString(strconv.Itoa(len(body)))
		sb.WriteString("\r\n\r\n")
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
	jobUUID := resp.HeaderCI("Job-UUID")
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
//
// Deprecated: This method is inherently racy — events can arrive between
// drain iterations. Prefer consuming events in a select loop with
// ctx.Done() instead.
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

// Conn returns the underlying connection.
//
// This is an escape hatch for diagnostics and tests; normal business code never
// needs it — the pool handles connection loss transparently.
func (call *Call) Conn() *Conn { return call.conn }

// UUID returns the call's bound UUID, or "" if not yet originated.
func (call *Call) UUID() string { return call.uuid }

// Context returns the Call's context (cancelled on Close).
func (call *Call) Context() context.Context { return call.ctx }

// Filter adds a server-side event filter on this Call's connection.
//
// Convenience wrapper around Conn.Filter. Note: the filter applies
// to the entire Conn, affecting all Calls on it.
func (call *Call) Filter(ctx context.Context, header, value string) error {
	// 事件从事件来源连接到达，因此过滤必须下到那条连接上；
	// 在拆分模式下命令连接根本没有订阅，过滤它没有意义。
	return call.eventSource().Filter(ctx, header, value)
}

// FilterDelete removes a server-side event filter on this Call's connection.
func (call *Call) FilterDelete(ctx context.Context, header, value string) error {
	return call.eventSource().FilterDelete(ctx, header, value)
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

	if call.onClose != nil {
		call.onClose()
	}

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

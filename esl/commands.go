// Package esl — ESL command builders for FreeSWITCH.
//
// Cmd provides typed builders for every standard FreeSWITCH Event Socket
// command. All methods return the ESL protocol string, ready for
// SendCommand. For commands not covered, use Raw().
//
// Reference: https://developer.signalwire.com/freeswitch/Introduction/Event-Socket-Library/
package esl

import (
	"fmt"
	"strings"
)

// ─── Cmd ────────────────────────────────────────────────────────────────────

// Cmd builds ESL protocol command strings.
//
// Usage:
//
//	// Typed builder:
//	resp, _ := conn.SendCommand(ctx, Cmd.API("status"))
//
//	// With event filtering:
//	resp, _ := conn.SendCommand(ctx, Cmd.Event("plain", "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE"))
//
//	// Raw escape hatch:
//	resp, _ := conn.SendCommand(ctx, Cmd.Raw("api custom_subcommand arg1 arg2"))
type Cmd struct{}

// ─── API 命令 ───────────────────────────────────────────────────────────────

// API builds an `api <command>` string for synchronous API execution.
//
//	conn.SendCommand(ctx, Cmd.API("status"))
//	conn.SendCommand(ctx, Cmd.API("create_uuid"))
//	conn.SendCommand(ctx, Cmd.API("conference", "3000", "list"))
func (Cmd) API(command string, args ...string) string {
	if len(args) > 0 {
		return "api " + command + " " + strings.Join(args, " ")
	}
	return "api " + command
}

// BGAPI builds a `bgapi <command>` string for asynchronous API execution.
// The result is delivered as a BACKGROUND_JOB event with Job-UUID.
//
//	conn.SendCommand(ctx, Cmd.BGAPI("originate user/1000 &echo"))
//	conn.SendCommand(ctx, Cmd.BGAPI("conference", "3000", "bg_dial", "user/1001"))
func (Cmd) BGAPI(command string, args ...string) string {
	if len(args) > 0 {
		return "bgapi " + command + " " + strings.Join(args, " ")
	}
	return "bgapi " + command
}

// ─── 事件订阅 ───────────────────────────────────────────────────────────────

// Event subscribes to events in the given format.
// format is "plain", "json", or "xml". events limits subscription;
// omit for ALL.
//
//	conn.SendCommand(ctx, Cmd.Event("plain"))                    // ALL events
//	conn.SendCommand(ctx, Cmd.Event("plain", "CHANNEL_CREATE"))   // single event
//	conn.SendCommand(ctx, Cmd.Event("json", "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE"))
func (Cmd) Event(format string, events ...string) string {
	if len(events) > 0 {
		return "event " + format + " " + strings.Join(events, " ")
	}
	return "event " + format + " ALL"
}

// NoEvents unsubscribes from all events (same as 'noevents').
func (Cmd) NoEvents() string { return "noevents" }

// MyEvents subscribes to events related to channels created by this ESL
// connection. Only events matching the channels this connection originated
// will be delivered.
//
//	conn.SendCommand(ctx, Cmd.MyEvents())
func (Cmd) MyEvents() string { return "myevents" }

// ─── 事件过滤器 ─────────────────────────────────────────────────────────────

// Filter adds a server-side event filter. Only events where header matches
// value are delivered. Multiple filters are AND-ed.
//
//	conn.SendCommand(ctx, Cmd.Filter("Event-Name", "CHANNEL_ANSWER"))
//	conn.SendCommand(ctx, Cmd.Filter("Unique-ID", "550e8400-..."))
func (Cmd) Filter(header, value string) string {
	return "filter " + header + " " + value
}

// FilterDelete removes a previously set filter.
func (Cmd) FilterDelete(header, value string) string {
	return "filter delete " + header + " " + value
}

// ─── 事件转发 ───────────────────────────────────────────────────────────────

// Divert diverts all events to another ESL connection at host:port.
// Event format defaults to "plain".
//
//	conn.SendCommand(ctx, Cmd.Divert("192.168.1.2:8022"))
func (Cmd) Divert(hostPort string) string {
	return "divert " + hostPort
}

// ─── 日志控制 ───────────────────────────────────────────────────────────────

// Log sets the console log level. Standard levels:
//
//	"console" | "alert" | "crit" | "err" | "warning" | "notice"
//	"info" | "debug"
//
//	conn.SendCommand(ctx, Cmd.Log("info"))
func (Cmd) Log(level string) string { return "log " + level }

// NoLog disables all console logging.
func (Cmd) NoLog() string { return "nolog" }

// ─── 连接生命周期 ───────────────────────────────────────────────────────────

// Linger tells FreeSWITCH not to send a disconnect-notice when this
// connection closes. The session stays alive until unlinger or timeout.
//
//	conn.SendCommand(ctx, Cmd.Linger())
func (Cmd) Linger() string { return "linger" }

// UnLinger re-enables normal disconnect behavior after a linger.
func (Cmd) UnLinger() string { return "unlinger" }

// Exit gracefully disconnects from FreeSWITCH.
func (Cmd) Exit() string { return "exit" }

// ─── 通道命令 (sendmsg) ──────────────────────────────────────────────────────

// SendMsgType configures a sendmsg command.
type SendMsgType func(headers map[string]string, body *string)

// SendMsg builds a sendmsg command string targeting a channel UUID.
// Use SendMsgType options to set headers and body.
//
//	cmd := Cmd.SendMsg("550e8400-...",
//	    Cmd.ExecuteApp("set", "myvar=val"),
//	    Cmd.EventLock(true),
//	)
//	conn.SendCommand(ctx, cmd)
func (Cmd) SendMsg(uuid string, opts ...SendMsgType) string {
	var sb strings.Builder
	sb.WriteString("sendmsg ")
	sb.WriteString(uuid)
	sb.WriteString("\r\n")

	headers := make(map[string]string)
	var body string
	for _, opt := range opts {
		opt(headers, &body)
	}

	// Ensure call-command is first (ESL convention)
	if cc, ok := headers["call-command"]; ok {
		sb.WriteString("call-command: ")
		sb.WriteString(cc)
		sb.WriteString("\r\n")
		delete(headers, "call-command")
	}

	for k, v := range headers {
		sb.WriteString(k)
		sb.WriteString(": ")
		sb.WriteString(v)
		sb.WriteString("\r\n")
	}

	if body != "" {
		sb.WriteString("Content-Length: ")
		sb.WriteString(fmt.Sprintf("%d", len(body)))
		sb.WriteString("\r\n\r\n")
		sb.WriteString(body)
	}

	return sb.String()
}

// ─── SendMsg 选项 ────────────────────────────────────────────────────────────

// CallCommand sets call-command header (execute, hangup, etc.).
func CallCommand(cmd string) SendMsgType {
	return func(h map[string]string, b *string) { h["call-command"] = cmd }
}

// ExecuteApp sets call-command=execute with app name and optional arg.
func ExecuteApp(name, arg string) SendMsgType {
	return func(h map[string]string, b *string) {
		h["call-command"] = "execute"
		h["execute-app-name"] = name
		if arg != "" {
			h["execute-app-arg"] = arg
		}
	}
}

// HangupCause sets call-command=hangup with optional hangup cause.
func HangupCause(cause string) SendMsgType {
	return func(h map[string]string, b *string) {
		h["call-command"] = "hangup"
		if cause != "" {
			h["hangup-cause"] = cause
		}
	}
}

// EventLock sets event-lock on a sendmsg.
func EventLock(lock bool) SendMsgType {
	return func(h map[string]string, b *string) {
		if lock {
			h["event-lock"] = "true"
		}
	}
}

// SendMsgBody sets a body on a sendmsg command.
// Content-Length is automatically computed.
func SendMsgBody(body string) SendMsgType {
	return func(h map[string]string, b *string) {
		*b = body
	}
}

// SendMsgHeader sets an arbitrary sendmsg header.
func SendMsgHeader(key, value string) SendMsgType {
	return func(h map[string]string, b *string) { h[key] = value }
}

// OptHeader is an alias for SendMsgHeader (backward compatibility).
func OptHeader(key, value string) SendMsgType { return SendMsgHeader(key, value) }

// ─── 自定义事件 ──────────────────────────────────────────────────────────────

// SendEvent builds a sendevent command to inject a custom event into
// FreeSWITCH's event system.
//
//	cmd := Cmd.SendEvent("CUSTOM", "subclass", "my::event",
//	    Cmd.SendMsgBody(`{"key":"val"}`),
//	)
func (Cmd) SendEvent(eventName string, opts ...SendMsgType) string {
	var sb strings.Builder
	sb.WriteString("sendevent ")
	sb.WriteString(eventName)
	sb.WriteString("\r\n")

	headers := make(map[string]string)
	var body string
	for _, opt := range opts {
		opt(headers, &body)
	}

	for k, v := range headers {
		sb.WriteString(k)
		sb.WriteString(": ")
		sb.WriteString(v)
		sb.WriteString("\r\n")
	}

	if body != "" {
		sb.WriteString("Content-Length: ")
		sb.WriteString(fmt.Sprintf("%d", len(body)))
		sb.WriteString("\r\n\r\n")
		sb.WriteString(body)
	}

	return sb.String()
}

// ─── 连接参数 ───────────────────────────────────────────────────────────────

// Connect sets connection parameters (used by some FS modules).
//
//	conn.SendCommand(ctx, Cmd.Connect("app_name", "myapp"))
//	conn.SendCommand(ctx, Cmd.Connect("control", "start"))
func (Cmd) Connect(key, value string) string {
	return "connect " + key + " " + value
}

// ─── 原始通道 ────────────────────────────────────────────────────────────────

// Raw passes through any ESL command string without modification.
// Use this for custom or undocumented commands.
//
//	conn.SendCommand(ctx, Cmd.Raw("api uuid_getvar 550e8400-... hold_music"))
//	conn.SendCommand(ctx, Cmd.Raw("myevents"))
func (Cmd) Raw(cmd string) string { return cmd }

// ─── 会议模式 ────────────────────────────────────────────────────────────────

// ConferenceCall builds a `conference` API command targeting a conference room.
// Sub-commands: list, xml_list, json_list, count, energy, mute, kick,
// hangup, play, moh, pause, transfer, bg_dial, volume_in, volume_out, etc.
//
//	conn.SendCommand(ctx, Cmd.ConferenceCall("3000", "list"))
//	conn.SendCommand(ctx, Cmd.ConferenceCall("3000", "bg_dial", "loopback/1000"))
//	conn.SendCommand(ctx, Cmd.ConferenceCall("3000", "kick", "last"))
func (Cmd) ConferenceCall(name string, subcmd string, args ...string) string {
	parts := make([]string, 0, 4+len(args))
	parts = append(parts, "conference", name, subcmd)
	parts = append(parts, args...)
	return "api " + strings.Join(parts, " ")
}

// ConferenceList is shorthand for ConferenceCall(name, "list").
func (Cmd) ConferenceList(name string) string {
	return Cmd{}.ConferenceCall(name, "list")
}

// ConferenceXMLList is shorthand for ConferenceCall(name, "xml_list").
func (Cmd) ConferenceXMLList(name string) string {
	return Cmd{}.ConferenceCall(name, "xml_list")
}

// ConferenceCount is shorthand for ConferenceCall(name, "count").
func (Cmd) ConferenceCount(name string) string {
	return Cmd{}.ConferenceCall(name, "count")
}

// ConferenceBGdial dials out from a conference to join a participant.
// If the conference doesn't exist, it is created automatically.
func (Cmd) ConferenceBGdial(name, endpoint string) string {
	return Cmd{}.ConferenceCall(name, "bg_dial", endpoint)
}

// ConferenceKick removes a member from the conference.
func (Cmd) ConferenceKick(name, member string) string {
	return Cmd{}.ConferenceCall(name, "kick", member)
}

// ConferenceMute mutes/unmutes a conference member.
func (Cmd) ConferenceMute(name, member string, mute bool) string {
	if mute {
		return Cmd{}.ConferenceCall(name, "mute", member)
	}
	return Cmd{}.ConferenceCall(name, "unmute", member)
}

// ConferencePlay plays a sound file into the conference.
func (Cmd) ConferencePlay(name, filePath string) string {
	return Cmd{}.ConferenceCall(name, "play", filePath)
}

// ConferenceMoh sets music-on-hold for the conference.
func (Cmd) ConferenceMoh(name string, on bool) string {
	if on {
		return Cmd{}.ConferenceCall(name, "moh", "on")
	}
	return Cmd{}.ConferenceCall(name, "moh", "off")
}

// ConferenceHangup hangs up a member of the conference.
func (Cmd) ConferenceHangup(name, member string) string {
	return Cmd{}.ConferenceCall(name, "hangup", member)
}

// ConferenceTransfer transfers a member to another extension.
func (Cmd) ConferenceTransfer(name, member, extension string) string {
	return Cmd{}.ConferenceCall(name, "transfer", member, extension)
}

// ConferenceOriginate originates a call that joins the conference.
// Shorthand for: bgapi originate <endpoint> &conference(<name>)
func (Cmd) ConferenceOriginate(name, endpoint string) string {
	return "bgapi originate " + endpoint + " &conference(" + name + ")"
}

// ─── 便捷函数 ────────────────────────────────────────────────────────────────

// CmdVar is a convenience instance so callers can write Cmd.API(...)
// instead of Cmd{}.API(...).
var CmdVar Cmd

// Package inbound implements the FreeSWITCH *outbound* Event Socket: a server
// that FreeSWITCH dials into, one TCP connection per call.
//
// FreeSWITCH becomes the client here: the dialplan `socket` application makes
// FreeSWITCH connect *out* to this server, so the application controls a single
// channel without guessing UUIDs or polling `show channels`.
//
// Protocol (verified against FreeSWITCH 1.11.1, see reports/):
//
//  1. the server speaks first and its first command must be "connect";
//  2. FreeSWITCH answers with one frame: a serialized CHANNEL_DATA event whose
//     header values are percent-encoded, terminated by a blank line;
//  3. the frame carries Channel-Unique-ID (the UUID), caller/callee numbers,
//     context, channel name and every channel variable;
//  4. afterwards the server drives the call with "myevents", "sendmsg",
//     "getvar", and "linger"/"nolinger".
//
// This file contains the wire codec only: no sockets, no goroutines.
package inbound

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
)

// Frame is one protocol message from FreeSWITCH.
type Frame struct {
	// Headers keeps the wire spelling (e.g. "Channel-Unique-ID"); look values up
	// with Get, which is case-insensitive.
	Headers map[string]string
	// Body is present when the frame carried Content-Length (api/response and
	// some event frames do).
	Body string
}

// Get returns a header value, case-insensitively. A zero Frame is safe.
func (f *Frame) Get(key string) string {
	if f == nil {
		return ""
	}
	if v, ok := f.Headers[key]; ok {
		return v
	}
	for k, v := range f.Headers {
		if strings.EqualFold(k, key) {
			return v
		}
	}
	return ""
}

// ContentType is a convenience for the frame type.
func (f *Frame) ContentType() string { return f.Get("Content-Type") }

var (
	// errEmptyFrame means the peer closed the connection before a frame arrived.
	errEmptyFrame = errors.New("inbound: empty frame (connection closed)")
	// errMalformedLine means a header line was not "Key: Value".
	errMalformedLine = errors.New("inbound: malformed header line")
)

// readFrame reads one frame: header lines until a blank line, then an optional
// body when Content-Length is present. Values are percent-decoded.
func readFrame(r *bufio.Reader) (*Frame, error) {
	f := &Frame{Headers: make(map[string]string, 64)}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			if err == io.EOF && len(f.Headers) == 0 {
				return nil, errEmptyFrame
			}
			if err == io.EOF {
				return nil, fmt.Errorf("inbound: truncated frame: %w", err)
			}
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			break
		}
		idx := strings.Index(line, ":")
		if idx <= 0 {
			return nil, fmt.Errorf("%w: %q", errMalformedLine, line)
		}
		key := strings.TrimSpace(line[:idx])
		raw := strings.TrimSpace(line[idx+1:])
		// 值做百分号编码（%3A=冒号、%2B=加号、%0A=换行），解码失败时保留原文：
		// 宁可让调用方看到 %xx，也不要因为一个坏值丢掉整条消息。
		if v, err := url.QueryUnescape(raw); err == nil {
			f.Headers[key] = v
		} else {
			f.Headers[key] = raw
		}
	}

	if cl := f.Get("Content-Length"); cl != "" {
		n, err := strconv.Atoi(cl)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("inbound: bad Content-Length %q", cl)
		}
		if n > 0 {
			buf := make([]byte, n)
			if _, err := io.ReadFull(r, buf); err != nil {
				return nil, fmt.Errorf("inbound: read body: %w", err)
			}
			f.Body = string(buf)
		}
	}

	// 事件帧的正文才是事件头：text/event-plain 是 URL 编码的 Key: Value 行，
	// text/event-json 是 JSON。不合并的话 Event-Name 之类的字段会是空的
	// （实测踩过：myevents 收到的帧外层只有 Content-Type/Content-Length）。
	switch f.ContentType() {
	case "text/event-plain":
		mergePlainEvent(f)
	case "text/event-json":
		mergeJSONEvent(f)
	}
	return f, nil
}

// mergePlainEvent 把 text/event-plain 正文里的头合并进 Frame。
func mergePlainEvent(f *Frame) {
	for _, line := range strings.Split(f.Body, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			continue
		}
		idx := strings.Index(line, ":")
		if idx <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:idx])
		raw := strings.TrimSpace(line[idx+1:])
		if v, err := url.QueryUnescape(raw); err == nil {
			f.Headers[key] = v
		} else {
			f.Headers[key] = raw
		}
	}
}

// mergeJSONEvent 把 text/event-json 正文里的字段合并进 Frame（值统一转字符串）。
func mergeJSONEvent(f *Frame) {
	var m map[string]any
	if err := json.Unmarshal([]byte(f.Body), &m); err != nil {
		return
	}
	for k, v := range m {
		if s, ok := v.(string); ok {
			f.Headers[k] = s
			continue
		}
		f.Headers[k] = fmt.Sprint(v)
	}
}

// writeCommand writes one command line followed by the blank line that
// terminates a command block.
func writeCommand(w io.Writer, cmd string) error {
	_, err := fmt.Fprintf(w, "%s\n\n", strings.TrimRight(cmd, "\n"))
	return err
}

// writeSendmsg builds the "sendmsg" block that executes a dialplan application
// on the bound channel.
func writeSendmsg(w io.Writer, uuid, app, args string) error {
	var sb strings.Builder
	sb.WriteString("sendmsg ")
	sb.WriteString(uuid)
	sb.WriteString("\ncall-command: execute\nexecute-app-name: ")
	sb.WriteString(app)
	sb.WriteString("\n")
	if args != "" {
		sb.WriteString("execute-app-arg: ")
		sb.WriteString(args)
		sb.WriteString("\n")
	}
	sb.WriteString("\n")
	_, err := io.WriteString(w, sb.String())
	return err
}

// ChannelData is the parsed "connect" reply: the snapshot FreeSWITCH sends for
// the call this connection controls.
type ChannelData struct {
	UUID        string
	CallerID    string // ANI / caller number
	CalleeID    string // destination number
	Context     string
	ChannelName string
	Direction   string
	State       string
	SocketMode  string // "static" (sync) or "async"
	Control     string // "single-channel" or "full"
	Headers     map[string]string
}

// parseChannelData extracts the fields the server needs from a connect reply.
func parseChannelData(f *Frame) (*ChannelData, error) {
	if f == nil {
		return nil, errors.New("inbound: nil connect reply")
	}
	uuid := f.Get("Channel-Unique-ID")
	if uuid == "" {
		uuid = f.Get("Unique-ID")
	}
	if uuid == "" {
		return nil, errors.New("inbound: connect reply without Channel-Unique-ID")
	}
	return &ChannelData{
		UUID:        uuid,
		CallerID:    f.Get("Channel-Caller-ID-Number"),
		CalleeID:    f.Get("Channel-Destination-Number"),
		Context:     f.Get("Channel-Context"),
		ChannelName: f.Get("Channel-Name"),
		Direction:   f.Get("Channel-Direction"),
		State:       f.Get("Channel-State"),
		SocketMode:  f.Get("Socket-Mode"),
		Control:     f.Get("Control"),
		Headers:     f.Headers,
	}, nil
}

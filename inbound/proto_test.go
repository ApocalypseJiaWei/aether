package inbound

import (
	"bufio"
	"bytes"
	"context"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
)

// readFixture 载入真实抓包（脱敏后）：FreeSWITCH 1.11.1 对 `connect` 的回复。
// 这是本包最重要的测试资产——协议细节全部来自它，而不是手写样例。
func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatalf("读取 fixture: %v", err)
	}
	return b
}

// TestReadFrameRealConnectReply 用真实帧验证解析：UUID、主被叫、context、
// percent 解码、以及 Socket-Mode/Control 两个标志。
func TestReadFrameRealConnectReply(t *testing.T) {
	raw := readFixture(t, "connect-reply.txt")
	f, err := readFrame(bufio.NewReader(bytes.NewReader(raw)))
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}

	if got := f.Get("Event-Name"); got != "CHANNEL_DATA" {
		t.Errorf("Event-Name = %q，期望 CHANNEL_DATA", got)
	}
	// Reply-Text 在线上是 %2BOK%0A，解码后应回到 "+OK\n"
	if got := f.Get("Reply-Text"); strings.TrimSpace(got) != "+OK" {
		t.Errorf("Reply-Text 解码后应为 +OK，得到 %q", got)
	}
	// 通道名里的 %40 / %3A 必须解码回 @ 与 :
	if got := f.Get("Channel-Name"); !strings.Contains(got, "@") || !strings.Contains(got, ":") {
		t.Errorf("Channel-Name 未正确解码: %q", got)
	}

	cd, err := parseChannelData(f)
	if err != nil {
		t.Fatalf("parseChannelData: %v", err)
	}
	if cd.UUID == "" || len(cd.UUID) != 36 {
		t.Errorf("UUID 异常: %q", cd.UUID)
	}
	if cd.CallerID == "" || cd.CalleeID == "" {
		t.Errorf("主被叫为空: caller=%q callee=%q", cd.CallerID, cd.CalleeID)
	}
	if cd.Context != "default" {
		t.Errorf("Context = %q，期望 default", cd.Context)
	}
	if cd.SocketMode != "static" || cd.Control != "single-channel" {
		t.Errorf("标志解析错误: mode=%q control=%q", cd.SocketMode, cd.Control)
	}
	// 首帧必须带全部通道变量（这是"不用再查一次"的依据）
	var vars int
	for k := range f.Headers {
		if strings.HasPrefix(k, "variable_") {
			vars++
		}
	}
	if vars < 10 {
		t.Errorf("通道变量太少（%d），首帧应与抓包一致", vars)
	}
	t.Logf("✅ 真实帧解析：uuid=%s caller=%s callee=%s context=%s vars=%d mode=%s control=%s",
		cd.UUID, cd.CallerID, cd.CalleeID, cd.Context, vars, cd.SocketMode, cd.Control)
}

// TestReadFrameWithBody 验证 Content-Length 正文读取（api/response 帧会带正文）。
func TestReadFrameWithBody(t *testing.T) {
	raw := "Content-Type: api/response\nContent-Length: 5\n\nhello"
	f, err := readFrame(bufio.NewReader(strings.NewReader(raw)))
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if f.Body != "hello" {
		t.Errorf("Body = %q，期望 hello", f.Body)
	}
	if f.ContentType() != "api/response" {
		t.Errorf("ContentType = %q", f.ContentType())
	}
}

// TestReadFrameDisconnect 验证断开通知帧（我们实测抓到过的那一帧）。
func TestReadFrameDisconnect(t *testing.T) {
	raw := "Content-Type: text/disconnect-notice\n" +
		"Controlled-Session-UUID: 6e581284-2dfa-4cc7-9bc0-5dc867d778b2\n" +
		"Content-Disposition: disconnect\n" +
		"Content-Length: 67\n\n" +
		"Disconnected, goodbye.\nSee you at ClueCon! http://www.cluecon.com/\n"
	f, err := readFrame(bufio.NewReader(strings.NewReader(raw)))
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if f.ContentType() != "text/disconnect-notice" {
		t.Errorf("ContentType = %q", f.ContentType())
	}
	if !strings.Contains(f.Body, "goodbye") {
		t.Errorf("Body 缺失: %q", f.Body)
	}
	if got := f.Get("Controlled-Session-UUID"); got == "" {
		t.Error("Controlled-Session-UUID 解析失败")
	}
}

// TestReadFrameErrors 覆盖空帧、截断与坏行。
func TestReadFrameErrors(t *testing.T) {
	if _, err := readFrame(bufio.NewReader(strings.NewReader(""))); err == nil {
		t.Error("空输入应报错")
	}
	if _, err := readFrame(bufio.NewReader(strings.NewReader("no-colon-line\n\n"))); err == nil {
		t.Error("缺冒号的行应报错")
	}
	// Content-Length 声明 10 但只有 3 字节 → 截断
	if _, err := readFrame(bufio.NewReader(strings.NewReader("Content-Length: 10\n\nabc"))); err == nil {
		t.Error("正文字节不足应报错")
	}
	if _, err := readFrame(bufio.NewReader(strings.NewReader("Content-Length: abc\n\n"))); err == nil {
		t.Error("非法 Content-Length 应报错")
	}
}

// TestFrameGetCaseInsensitive 验证大小写不敏感查找（FreeSWITCH 不同版本头大小写不一）。
func TestFrameGetCaseInsensitive(t *testing.T) {
	f := &Frame{Headers: map[string]string{"Channel-Unique-ID": "u1"}}
	if f.Get("channel-unique-id") != "u1" || f.Get("CHANNEL-UNIQUE-ID") != "u1" {
		t.Error("Header lookup 应大小写不敏感")
	}
	var nilFrame *Frame
	if nilFrame.Get("x") != "" {
		t.Error("nil Frame 应返回空串而不是 panic")
	}
}

// TestParseChannelDataRequiresUUID 验证缺 UUID 时明确报错（不静默继续）。
func TestParseChannelDataRequiresUUID(t *testing.T) {
	if _, err := parseChannelData(&Frame{Headers: map[string]string{}}); err == nil {
		t.Error("缺 Channel-Unique-ID 应报错")
	}
	if _, err := parseChannelData(nil); err == nil {
		t.Error("nil 帧应报错")
	}
}

// TestWriteCommand 验证命令块以空行结束（协议要求）。
func TestWriteCommand(t *testing.T) {
	var buf bytes.Buffer
	if err := writeCommand(&buf, "connect"); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "connect\n\n" {
		t.Errorf("命令块 = %q，期望 %q", buf.String(), "connect\n\n")
	}
	// 传进来的换行不应导致多个空行
	buf.Reset()
	_ = writeCommand(&buf, "myevents\n")
	if buf.String() != "myevents\n\n" {
		t.Errorf("命令块 = %q", buf.String())
	}
}

// TestWriteSendmsg 验证 sendmsg 报文结构（execute-app-name/arg 两个头）。
func TestWriteSendmsg(t *testing.T) {
	var buf bytes.Buffer
	if err := writeSendmsg(&buf, "uuid-1", "playback", "ivr/welcome.wav"); err != nil {
		t.Fatal(err)
	}
	got := buf.String()
	for _, want := range []string{
		"sendmsg uuid-1\n",
		"call-command: execute\n",
		"execute-app-name: playback\n",
		"execute-app-arg: ivr/welcome.wav\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("sendmsg 缺少 %q，实际:\n%s", want, got)
		}
	}
	if !strings.HasSuffix(got, "\n\n") {
		t.Errorf("sendmsg 应以空行结束，实际尾部 %q", got[len(got)-4:])
	}

	// 无参数的应用不应出现空 arg 头
	buf.Reset()
	_ = writeSendmsg(&buf, "uuid-1", "answer", "")
	if strings.Contains(buf.String(), "execute-app-arg") {
		t.Errorf("无参数时不应写 execute-app-arg:\n%s", buf.String())
	}
}

// tcpPair 返回一对已连接的本地 socket，用于不经过真实监听的会话测试。
func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	type res struct {
		c   net.Conn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		c, err := ln.Accept()
		ch <- res{c, err}
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	r := <-ch
	if r.err != nil {
		t.Fatalf("accept: %v", r.err)
	}
	t.Cleanup(func() { _ = client.Close(); _ = r.c.Close() })
	return client, r.c
}

var _ = context.Background // 保持导入被使用

// TestReadFrameEventPlain 验证 text/event-plain：事件头在正文里且被 percent 编码。
// 这是 myevents 实测遇到过的形状（外层只有 Content-Type/Content-Length）。
func TestReadFrameEventPlain(t *testing.T) {
	body := "Event-Name: CHANNEL_ANSWER\n" +
		"Unique-ID: abc-123\n" +
		"Channel-Caller-ID-Number: 1001\n" +
		"Application: playback\n" +
		"variable_digits: 5\n"
	raw := "Content-Type: text/event-plain\nContent-Length: " +
		strconv.Itoa(len(body)) + "\n\n" + body

	f, err := readFrame(bufio.NewReader(strings.NewReader(raw)))
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if got := f.Get("Event-Name"); got != "CHANNEL_ANSWER" {
		t.Errorf("Event-Name = %q，期望从正文合并出来", got)
	}
	if got := f.Get("Unique-ID"); got != "abc-123" {
		t.Errorf("Unique-ID = %q", got)
	}
	if got := f.Get("Channel-Caller-ID-Number"); got != "1001" {
		t.Errorf("Caller = %q", got)
	}
}

// TestReadFrameEventJSON 验证 text/event-json 正文合并。
func TestReadFrameEventJSON(t *testing.T) {
	body := `{"Event-Name":"DTMF","DTMF-Digit":"5","Event-Sequence":42}`
	raw := "Content-Type: text/event-json\nContent-Length: " +
		strconv.Itoa(len(body)) + "\n\n" + body

	f, err := readFrame(bufio.NewReader(strings.NewReader(raw)))
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if f.Get("Event-Name") != "DTMF" || f.Get("DTMF-Digit") != "5" {
		t.Errorf("JSON 事件合并失败: %v", f.Headers)
	}
	if f.Get("Event-Sequence") != "42" {
		t.Errorf("非字符串字段应转成字符串，得到 %q", f.Get("Event-Sequence"))
	}
}

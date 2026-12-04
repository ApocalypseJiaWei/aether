package esl

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// parseSendMsg 把 `sendmsg <uuid>\r\nkey: value\r\n...` 解析成 header map。
// 命令头是按 map 迭代写出的，顺序不确定，所以只能解析不能比字符串。
func parseSendMsg(t *testing.T, cmd string) (uuid string, headers map[string]string, body string) {
	t.Helper()
	lines := strings.Split(cmd, "\r\n")
	if len(lines) == 0 || !strings.HasPrefix(lines[0], "sendmsg ") {
		t.Fatalf("不是 sendmsg 命令: %q", cmd)
	}
	uuid = strings.TrimPrefix(lines[0], "sendmsg ")
	headers = make(map[string]string)

	i := 1
	for ; i < len(lines); i++ {
		line := lines[i]
		if line == "" {
			i++
			break
		}
		idx := strings.Index(line, ": ")
		if idx < 0 {
			t.Fatalf("头格式错误: %q（整条命令 %q）", line, cmd)
		}
		headers[line[:idx]] = line[idx+2:]
	}
	if i < len(lines) {
		body = strings.Join(lines[i:], "\r\n")
	}
	return uuid, headers, body
}

// newBoundCall 建一个已绑定 UUID 的 Call（不经过 originate）。
func newBoundCall(t *testing.T, tr *cmdTransport) *Call {
	t.Helper()
	call := callFor(t, tr)
	call.BindUUID(testUUID)
	t.Cleanup(func() { _ = call.Close() })
	return call
}

// TestCallExecuteWrappersWire 逐个验证薄封装的线上命令：
// 应用名与参数必须完全正确，否则真机上是静默无效（应用跑错或参数被吞）。
func TestCallExecuteWrappersWire(t *testing.T) {
	cases := []struct {
		name    string
		invoke  func(ctx context.Context, c *Call) error
		wantApp string
		wantArg string
	}{
		{"Answer", func(ctx context.Context, c *Call) error { return c.Answer(ctx) }, "answer", ""},
		{"Playback", func(ctx context.Context, c *Call) error { return c.Playback(ctx, "/tmp/beep.wav") }, "playback", "/tmp/beep.wav"},
		{"Bridge", func(ctx context.Context, c *Call) error { return c.Bridge(ctx, "sofia/gateway/gw1/1000") }, "bridge", "sofia/gateway/gw1/1000"},
		{"Set", func(ctx context.Context, c *Call) error { return c.Set(ctx, "quality_flag", "vip") }, "set", "quality_flag=vip"},
		{"RecordSession", func(ctx context.Context, c *Call) error { return c.RecordSession(ctx, "/storage/rec/a.wav") }, "record_session", "/storage/rec/a.wav"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := newCmdTransport(goodHandler)
			call := newBoundCall(t, tr)

			if err := tc.invoke(context.Background(), call); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			cmds := tr.sent()
			if len(cmds) == 0 {
				t.Fatalf("%s 未发出任何命令", tc.name)
			}
			uuid, hdrs, _ := parseSendMsg(t, cmds[len(cmds)-1])
			if uuid != testUUID {
				t.Errorf("sendmsg 目标 UUID = %q，期望 %q", uuid, testUUID)
			}
			if got := hdrs["call-command"]; got != "execute" {
				t.Errorf("call-command = %q，期望 execute", got)
			}
			if got := hdrs["execute-app-name"]; got != tc.wantApp {
				t.Errorf("execute-app-name = %q，期望 %q", got, tc.wantApp)
			}
			if got := hdrs["execute-app-arg"]; got != tc.wantArg {
				t.Errorf("execute-app-arg = %q，期望 %q", got, tc.wantArg)
			}
		})
	}
}

// TestCallHangupWire 验证挂断走的是 call-command: hangup（不是 execute-app），
// 且空 cause 时不带 hangup-cause 头。
func TestCallHangupWire(t *testing.T) {
	t.Run("带原因", func(t *testing.T) {
		tr := newCmdTransport(goodHandler)
		call := newBoundCall(t, tr)
		if err := call.Hangup(context.Background(), "USER_BUSY"); err != nil {
			t.Fatalf("Hangup: %v", err)
		}
		cmds := tr.sent()
		_, hdrs, _ := parseSendMsg(t, cmds[len(cmds)-1])
		if hdrs["call-command"] != "hangup" {
			t.Errorf("call-command = %q，期望 hangup", hdrs["call-command"])
		}
		if hdrs["hangup-cause"] != "USER_BUSY" {
			t.Errorf("hangup-cause = %q", hdrs["hangup-cause"])
		}
		if _, ok := hdrs["execute-app-name"]; ok {
			t.Error("hangup 不应使用 execute-app-name")
		}
	})
	t.Run("无原因", func(t *testing.T) {
		tr := newCmdTransport(goodHandler)
		call := newBoundCall(t, tr)
		if err := call.Hangup(context.Background(), ""); err != nil {
			t.Fatalf("Hangup: %v", err)
		}
		cmds := tr.sent()
		_, hdrs, _ := parseSendMsg(t, cmds[len(cmds)-1])
		if _, ok := hdrs["hangup-cause"]; ok {
			t.Error("空 cause 不应带 hangup-cause 头")
		}
	})
}

// TestSendMsgRequiresUUID 验证没有 UUID 时明确报错（而不是发一条无目标命令）。
func TestSendMsgRequiresUUID(t *testing.T) {
	tr := newCmdTransport(goodHandler)
	call := callFor(t, tr) // 未 BindUUID
	err := call.Answer(context.Background())
	if err == nil {
		t.Fatal("没有 UUID 时应报错")
	}
	if !strings.Contains(err.Error(), "UUID") {
		t.Errorf("错误信息应说明缺 UUID: %v", err)
	}
	if got := len(tr.sent()); got != 0 {
		t.Errorf("不应发出命令，实际发了 %d 条", got)
	}
}

// TestSendMsgWithBody 验证带正文的 sendmsg 会写 Content-Length 且正文完整。
func TestSendMsgWithBody(t *testing.T) {
	tr := newCmdTransport(goodHandler)
	call := newBoundCall(t, tr)

	body := "hello-body"
	err := call.sendMsg(context.Background(), map[string]string{
		"call-command": "execute",
		"content-type": "text/plain",
	}, body)
	if err != nil {
		t.Fatalf("sendMsg: %v", err)
	}
	cmds := tr.sent()
	raw := cmds[len(cmds)-1]
	_, hdrs, gotBody := parseSendMsg(t, raw)
	if hdrs["Content-Length"] != strconv.Itoa(len(body)) {
		t.Errorf("Content-Length = %q，期望 %d", hdrs["Content-Length"], len(body))
	}
	if gotBody != body {
		t.Errorf("正文 = %q，期望 %q", gotBody, body)
	}
}

// TestCallAPIAndBGAPI 验证 api/bgapi 的命令前缀与返回值处理。
func TestCallAPIAndBGAPI(t *testing.T) {
	t.Run("api 去空白", func(t *testing.T) {
		tr := newCmdTransport(func(cmd string) (*transport.RawResponse, error) {
			if strings.HasPrefix(cmd, "api ") {
				return okResp("  version 1.11.1  \n"), nil
			}
			return okResp("+OK"), nil
		})
		call := newBoundCall(t, tr)
		out, err := call.API(context.Background(), "version")
		if err != nil {
			t.Fatalf("API: %v", err)
		}
		if out != "version 1.11.1" {
			t.Errorf("API 返回 %q，期望去空白后的 version 1.11.1", out)
		}
	})

	t.Run("bgapi 取 Job-UUID", func(t *testing.T) {
		tr := newCmdTransport(func(cmd string) (*transport.RawResponse, error) {
			return &transport.RawResponse{
				ContentType: "command/reply",
				Headers: map[string]string{
					"Content-Type": "command/reply",
					"Job-UUID":     "job-123",
				},
			}, nil
		})
		call := newBoundCall(t, tr)
		job, err := call.BGAPI(context.Background(), "originate user/1000 &park")
		if err != nil {
			t.Fatalf("BGAPI: %v", err)
		}
		if job != "job-123" {
			t.Errorf("Job-UUID = %q，期望 job-123", job)
		}
	})

	t.Run("bgapi 缺 Job-UUID 报错", func(t *testing.T) {
		tr := newCmdTransport(func(cmd string) (*transport.RawResponse, error) {
			return okResp("+OK"), nil
		})
		call := newBoundCall(t, tr)
		if _, err := call.BGAPI(context.Background(), "x"); err == nil {
			t.Fatal("缺 Job-UUID 应报错")
		}
	})
}

// TestCallFilterWire 验证 filter 命令下到事件来源连接。
func TestCallFilterWire(t *testing.T) {
	tr := newCmdTransport(goodHandler)
	call := newBoundCall(t, tr)

	if err := call.Filter(context.Background(), "Unique-ID", testUUID); err != nil {
		t.Fatalf("Filter: %v", err)
	}
	want := "filter Unique-ID " + testUUID
	var found bool
	for _, c := range tr.sent() {
		if c == want {
			found = true
		}
	}
	if !found {
		t.Errorf("未发出 %q，实际命令: %v", want, tr.sent())
	}

	if err := call.FilterDelete(context.Background(), "Unique-ID", testUUID); err != nil {
		t.Fatalf("FilterDelete: %v", err)
	}
	wantDel := "filter delete Unique-ID " + testUUID
	found = false
	for _, c := range tr.sent() {
		if c == wantDel {
			found = true
		}
	}
	if !found {
		t.Errorf("未发出 %q，实际命令: %v", wantDel, tr.sent())
	}
}

// TestCallAccessorsAndClose 覆盖 UUID/Conn/Context 与幂等 Close。
func TestCallAccessorsAndClose(t *testing.T) {
	tr := newCmdTransport(goodHandler)
	call := callFor(t, tr)
	call.BindUUID(testUUID)

	if call.UUID() != testUUID {
		t.Errorf("UUID = %q", call.UUID())
	}
	if call.Conn() == nil {
		t.Error("Conn() 不应为 nil")
	}
	if call.Context() == nil {
		t.Error("Context() 不应为 nil")
	}

	// 幂等：多次 Close 不 panic
	if err := call.Close(); err != nil {
		t.Errorf("首次 Close: %v", err)
	}
	if err := call.Close(); err != nil {
		t.Errorf("重复 Close: %v", err)
	}

	// 关闭后 context 应已取消
	select {
	case <-call.Context().Done():
	case <-time.After(time.Second):
		t.Error("Close 后 Context 未取消")
	}
}

// TestSendWithRetryRecovers 验证连接类错误会重试并最终成功
// （重连窗口里命令不该直接失败）。非连接类错误不重试。
func TestSendWithRetryRecovers(t *testing.T) {
	var calls int
	tr := newCmdTransport(func(cmd string) (*transport.RawResponse, error) {
		calls++
		if calls < 3 {
			return nil, transport.ErrNotConnected
		}
		return okResp("+OK"), nil
	})
	call := newBoundCall(t, tr)

	resp, err := call.sendWithRetry(context.Background(), "api status")
	if err != nil {
		t.Fatalf("重试后仍失败: %v", err)
	}
	if resp == nil || resp.Body != "+OK" {
		t.Errorf("返回值异常: %+v", resp)
	}
	if calls < 3 {
		t.Errorf("应至少重试 2 次，实际调用 %d 次", calls)
	}
}

// TestSendWithRetryStopsOnBusinessError 验证业务错误不重试（避免重复执行）。
func TestSendWithRetryStopsOnBusinessError(t *testing.T) {
	business := errors.New("boom")
	var calls int
	tr := newCmdTransport(func(cmd string) (*transport.RawResponse, error) {
		calls++
		return nil, business
	})
	call := newBoundCall(t, tr)

	_, err := call.sendWithRetry(context.Background(), "api status")
	if !errors.Is(err, business) {
		t.Errorf("应返回原错误，得到 %v", err)
	}
	if calls != 1 {
		t.Errorf("业务错误不应重试，实际调用 %d 次", calls)
	}
}

package inbound

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// newTestCall 构造一个直连假会话的 Call（不经过服务端），用于测试访问器与守卫。
func newTestCall(t *testing.T) (*Call, *fakeFS) {
	t.Helper()
	a, b := tcpPair(t)
	fs := newFakeFS(t, b)
	q := newEventQueue(nil)
	c := &Call{
		data:   &ChannelData{UUID: "uuid-1", CallerID: "1001", CalleeID: "2002", Context: "public"},
		sess:   newSession(a),
		queue:  q,
		events: make(chan *Frame),
	}
	go q.run(c.events)
	go c.sess.readLoop(q)
	t.Cleanup(func() { c.Close() })
	return c, fs
}

// TestCallAccessors 覆盖基础访问器。
func TestCallAccessors(t *testing.T) {
	c, _ := newTestCall(t)
	if c.UUID() != "uuid-1" || c.CallerID() != "1001" || c.Destination() != "2002" || c.Context() != "public" {
		t.Errorf("访问器返回值错误: %s %s %s %s", c.UUID(), c.CallerID(), c.Destination(), c.Context())
	}
	if c.Dropped() != 0 {
		t.Errorf("初始 Dropped 应为 0")
	}
	if got := c.String(); !strings.Contains(got, "uuid-1") {
		t.Errorf("String() = %q", got)
	}
}

// TestHeaderAndVar 验证头查找（含大小写回退）与通道变量前缀。
func TestHeaderAndVar(t *testing.T) {
	c, _ := newTestCall(t)
	c.data.Headers = map[string]string{
		"Channel-Name":       "sofia/internal/1001",
		"variable_call_uuid": "uuid-1",
	}
	if got := c.ChannelName(); got != "sofia/internal/1001" {
		t.Errorf("ChannelName = %q", got)
	}
	if got := c.Header("channel-name"); got != "sofia/internal/1001" {
		t.Errorf("大小写回退失败: %q", got)
	}
	if got := c.Var("call_uuid"); got != "uuid-1" {
		t.Errorf("Var = %q", got)
	}
	if got := c.Var("missing"); got != "" {
		t.Errorf("缺失变量应为空，得到 %q", got)
	}
	hs := c.Headers()
	hs["Channel-Name"] = "mutated"
	if c.ChannelName() != "sofia/internal/1001" {
		t.Error("Headers() 必须返回副本，不能暴露内部 map")
	}
}

// TestCallClosedGuards 验证关闭后的命令入口返回 ErrCallClosed。
func TestCallClosedGuards(t *testing.T) {
	c, _ := newTestCall(t)
	_ = c.Close()
	ctx := context.Background()
	if err := c.Answer(ctx); !errors.Is(err, ErrCallClosed) {
		t.Errorf("Answer: %v", err)
	}
	if err := c.Subscribe(ctx); !errors.Is(err, ErrCallClosed) {
		t.Errorf("Subscribe: %v", err)
	}
	if _, err := c.GetVar(ctx, "x"); !errors.Is(err, ErrCallClosed) {
		t.Errorf("GetVar: %v", err)
	}
	// 重复 Close 必须安全
	_ = c.Close()
}

// TestCommandContextCancel 验证命令等待时 ctx 取消会返回。
func TestCommandContextCancel(t *testing.T) {
	c, fs := newTestCall(t)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	// 让假 FS 读掉命令但不回复
	go func() { _ = fs.readCommand() }()
	if err := c.Answer(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("应以 ctx 超时返回，得到 %v", err)
	}
}

// TestDisconnectWhileWaiting 验证等待回复时对端断开 → ErrCallClosed。
func TestDisconnectWhileWaiting(t *testing.T) {
	c, fs := newTestCall(t)
	go func() {
		_ = fs.readCommand()
		_ = fs.conn.Close()
	}()
	if err := c.Answer(context.Background()); !errors.Is(err, ErrCallClosed) {
		t.Errorf("对端断开应返回 ErrCallClosed，得到 %v", err)
	}
}

// TestMalformedFrameClosesSession 验证坏帧会终止会话（而不是无限重试）。
func TestMalformedFrameClosesSession(t *testing.T) {
	c, fs := newTestCall(t)
	fs.write([]byte("this-line-has-no-colon\n\n"))
	select {
	case <-c.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("坏帧后会话未关闭")
	}
}

// TestApplicationWrappers 覆盖所有控制方法的线上命令（app 名与参数）。
func TestApplicationWrappers(t *testing.T) {
	cases := []struct {
		name    string
		call    func(ctx context.Context, c *Call) error
		wantApp string
		wantArg string
	}{
		{"Answer", func(ctx context.Context, c *Call) error { return c.Answer(ctx) }, "answer", ""},
		{"Playback", func(ctx context.Context, c *Call) error { return c.Playback(ctx, "ivr/a.wav") }, "playback", "ivr/a.wav"},
		{"Bridge", func(ctx context.Context, c *Call) error { return c.Bridge(ctx, "user/1001") }, "bridge", "user/1001"},
		{"Record", func(ctx context.Context, c *Call) error { return c.Record(ctx, "/tmp/r.wav") }, "record", "/tmp/r.wav"},
		{"Hangup", func(ctx context.Context, c *Call) error { return c.Hangup(ctx, "NORMAL_CLEARING") }, "hangup", "NORMAL_CLEARING"},
		{"Execute", func(ctx context.Context, c *Call) error { return c.Execute(ctx, "play_and_get_digits", "4 4 3") }, "play_and_get_digits", "4 4 3"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, fs := newTestCall(t)
			errc := make(chan error, 1)
			go func() { errc <- tc.call(context.Background(), c) }()

			cmd := fs.readCommand()
			if !strings.Contains(cmd, "execute-app-name: "+tc.wantApp) {
				t.Errorf("缺少 execute-app-name: %s，实际:\n%s", tc.wantApp, cmd)
			}
			if tc.wantArg != "" && !strings.Contains(cmd, "execute-app-arg: "+tc.wantArg) {
				t.Errorf("缺少 execute-app-arg: %s，实际:\n%s", tc.wantArg, cmd)
			}
			fs.sendReply("+OK")
			select {
			case err := <-errc:
				if err != nil {
					t.Errorf("%s 返回错误: %v", tc.name, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("%s 未返回", tc.name)
			}
		})
	}
}

// TestLingerCommands 验证 linger / nolinger 的线上格式。
func TestLingerCommands(t *testing.T) {
	c, fs := newTestCall(t)

	go func() { _ = c.Linger(context.Background(), 5) }()
	if cmd := fs.readCommand(); strings.TrimSpace(cmd) != "linger 5" {
		t.Errorf("linger 5 命令错误: %q", cmd)
	}
	fs.sendReply("+OK")

	go func() { _ = c.Linger(context.Background(), 0) }()
	if cmd := fs.readCommand(); strings.TrimSpace(cmd) != "linger" {
		t.Errorf("linger（无参）命令错误: %q", cmd)
	}
	fs.sendReply("+OK")

	go func() { _ = c.NoLinger(context.Background()) }()
	if cmd := fs.readCommand(); strings.TrimSpace(cmd) != "nolinger" {
		t.Errorf("nolinger 命令错误: %q", cmd)
	}
	fs.sendReply("+OK")
}

// TestCommandErrorIncludesContext 验证错误信息带应用名与 UUID（排障用）。
func TestCommandErrorIncludesContext(t *testing.T) {
	c, fs := newTestCall(t)
	errc := make(chan error, 1)
	go func() { errc <- c.Playback(context.Background(), "x.wav") }()
	_ = fs.readCommand()
	fs.sendReply("-ERR FILE NOT FOUND")

	select {
	case err := <-errc:
		msg := err.Error()
		for _, want := range []string{"playback", "uuid-1", "FILE NOT FOUND"} {
			if !strings.Contains(msg, want) {
				t.Errorf("错误信息缺少 %q: %s", want, msg)
			}
		}
	case <-time.After(2 * time.Second):
		t.Fatal("未返回")
	}
}

// TestWriteErrorPropagates 验证写失败（对端已关）时错误能被带出。
func TestWriteErrorPropagates(t *testing.T) {
	c, fs := newTestCall(t)
	_ = fs.conn.Close()
	time.Sleep(50 * time.Millisecond) // 让服务端感知关闭
	err := c.Execute(context.Background(), "answer", "")
	if err == nil {
		t.Fatal("对端已关闭时应返回错误")
	}
	if !strings.Contains(err.Error(), "answer") {
		t.Errorf("错误应包含应用名: %v", err)
	}
}

// TestHandshakeWriteError 验证握手阶段写失败会报错。
func TestHandshakeWriteError(t *testing.T) {
	a, b := tcpPair(t)
	_ = b.Close()
	s := newSession(a)
	if _, err := s.handshake(context.Background()); err == nil {
		t.Fatal("对端关闭时握手应失败")
	}
}

// TestHeaderExactCase 覆盖头查找的精确命中分支（不经过大小写回退）。
func TestHeaderExactCase(t *testing.T) {
	c, _ := newTestCall(t)
	c.data.Headers = map[string]string{"Channel-Name": "exact"}
	if got := c.Header("Channel-Name"); got != "exact" {
		t.Errorf("精确匹配失败: %q", got)
	}
	// ChannelName 优先用解析字段
	c.data.ChannelName = "parsed"
	if got := c.ChannelName(); got != "parsed" {
		t.Errorf("应优先返回解析字段，得到 %q", got)
	}
}

// TestUnsolicitedReplyCounted 验证无人认领的 command/reply 会被计数而不是阻塞。
func TestUnsolicitedReplyCounted(t *testing.T) {
	c, fs := newTestCall(t)
	// 没有任何命令在等，直接塞一条回复
	for i := 0; i < 5; i++ {
		fs.sendReply("+OK")
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if c.Dropped() > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("无人认领的回复应被计数，Dropped=%d", c.Dropped())
}

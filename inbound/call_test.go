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
	c := &Call{
		data:   &ChannelData{UUID: "uuid-1", CallerID: "1001", CalleeID: "2002", Context: "public"},
		sess:   newSession(a),
		events: make(chan *Frame, eventBuffer),
	}
	go c.sess.readLoop(c.events, &c.dropped)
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

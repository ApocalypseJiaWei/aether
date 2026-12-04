package inbound

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// drain 从 Events() 收集事件直到 ctx 结束或通道关闭。
func drain(ctx context.Context, c *Call) []*Frame {
	var out []*Frame
	for {
		select {
		case ev, ok := <-c.Events():
			if !ok {
				return out
			}
			out = append(out, ev)
		case <-ctx.Done():
			return out
		}
	}
}

// TestCriticalSurvivesBacklog 是本功能的核心断言：普通事件把队列灌爆后，
// DTMF 仍然必须送达（旧实现会把它一起丢掉）。
func TestCriticalSurvivesBacklog(t *testing.T) {
	q := newEventQueue(nil)
	out := make(chan *Frame)
	go q.run(out)
	defer q.close()

	// 先灌 500 条普通事件（容量 64），再塞 1 个 DTMF
	for i := 0; i < 500; i++ {
		q.push(&Frame{Headers: map[string]string{"Event-Name": "CHANNEL_STATE"}})
	}
	q.push(&Frame{Headers: map[string]string{"Event-Name": "DTMF", "DTMF-Digit": "5"}})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var sawDTMF bool
	var normal int
	for {
		select {
		case ev := <-out:
			switch ev.Get("Event-Name") {
			case "DTMF":
				sawDTMF = true
				if ev.Get("DTMF-Digit") != "5" {
					t.Errorf("DTMF 内容被破坏: %v", ev.Headers)
				}
			default:
				normal++
			}
			if normal > 0 && sawDTMF {
				if normal > normalCapacity {
					t.Errorf("普通事件数 %d 超过上限 %d", normal, normalCapacity)
				}
				t.Logf("✅ 普通事件 %d 条 + DTMF 1 条（队列上限 %d，丢弃 %d）",
					normal, normalCapacity, q.dropped.Load())
				return
			}
		case <-ctx.Done():
			t.Fatalf("未收到 DTMF（普通 %d 条）；临界事件被普通事件挤掉了", normal)
		}
	}
}

// TestCriticalNotCountedAsDropped 验证丢弃计数只统计普通事件。
func TestCriticalNotCountedAsDropped(t *testing.T) {
	q := newEventQueue(nil)
	for i := 0; i < 200; i++ {
		q.push(&Frame{Headers: map[string]string{"Event-Name": "CHANNEL_STATE"}})
	}
	if got := q.dropped.Load(); got != 200-normalCapacity {
		t.Errorf("普通丢弃数 = %d，期望 %d", got, 200-normalCapacity)
	}
	if got := q.droppedCritical.Load(); got != 0 {
		t.Errorf("临界丢弃数应为 0，得到 %d", got)
	}
	crit, norm := q.pending()
	if crit != 0 || norm != normalCapacity {
		t.Errorf("队列状态异常: critical=%d normal=%d", crit, norm)
	}
}

// TestCriticalOverflowCounted 验证临界队列自身溢出会被计数（handler 完全停读）。
func TestCriticalOverflowCounted(t *testing.T) {
	q := newEventQueue(nil)
	for i := 0; i < criticalCapacity+10; i++ {
		q.push(&Frame{Headers: map[string]string{
			"Event-Name": "DTMF",
			"DTMF-Digit": fmt.Sprint(i % 10),
		}})
	}
	if got := q.droppedCritical.Load(); got != 10 {
		t.Errorf("临界丢弃数 = %d，期望 10", got)
	}
	crit, _ := q.pending()
	if crit != criticalCapacity {
		t.Errorf("临界队列长度 = %d，期望 %d", crit, criticalCapacity)
	}
}

// TestCustomCriticalEvent 验证 Config.CriticalEvents 可以扩充临界集合。
func TestCustomCriticalEvent(t *testing.T) {
	received := make(chan string, 4)
	srv := startServer(t, Config{
		CriticalEvents: []string{"CUSTOM_ALERT"},
		Handler: func(ctx context.Context, c *Call) {
			if err := c.Subscribe(ctx); err != nil {
				return
			}
			// 不读事件，让队列积压
			time.Sleep(300 * time.Millisecond)
			for ev := range c.Events() {
				if ev.Get("Event-Name") == "CUSTOM_ALERT" {
					received <- ev.Get("Event-Name")
					return
				}
			}
		},
	})
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()
	_ = fs.readCommand()
	fs.sendReply("+OK")

	for i := 0; i < 300; i++ {
		fs.write([]byte("Event-Name: CHANNEL_STATE\n\n"))
	}
	fs.write([]byte("Event-Name: CUSTOM_ALERT\nLevel: high\n\n"))

	select {
	case name := <-received:
		if name != "CUSTOM_ALERT" {
			t.Errorf("收到 %q", name)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("自定义临界事件在积压后丢失")
	}
}

// TestEventsChannelClosedOnClose 验证 Close 后 Events 通道被关闭（range 会退出）。
func TestEventsChannelClosedOnClose(t *testing.T) {
	c, _ := newTestCall(t)
	done := make(chan int, 1)
	go func() {
		n := 0
		for ev := range c.Events() {
			_ = ev
			n++
		}
		done <- n
	}()
	_ = c.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close 后 Events 通道未关闭，range 会永久阻塞")
	}
}

// TestIsCritical 覆盖默认与自定义临界名单。
func TestIsCritical(t *testing.T) {
	q := newEventQueue([]string{"CUSTOM_ALERT"})
	for _, name := range []string{"DTMF", "CHANNEL_ANSWER", "CHANNEL_BRIDGE", "CHANNEL_HANGUP", "CHANNEL_HANGUP_COMPLETE", "CUSTOM_ALERT"} {
		if !q.isCritical(name) {
			t.Errorf("%s 应为临界事件", name)
		}
	}
	for _, name := range []string{"CHANNEL_STATE", "CHANNEL_EXECUTE", "CHANNEL_PARK", ""} {
		if q.isCritical(name) {
			t.Errorf("%s 不应为临界事件", name)
		}
	}
	_ = strings.TrimSpace // 保持 strings 导入
}

// TestCloseDeliversPendingEvent 是 CHANNEL_HANGUP_COMPLETE 丢失的回归用例：
// 关闭瞬间"已 pop 但尚未送出"的那一条必须仍然送达。
func TestCloseDeliversPendingEvent(t *testing.T) {
	q := newEventQueue(nil)
	out := make(chan *Frame)
	go q.run(out)

	// 先塞一条普通事件；随后不读取，让 runner 卡在发送上
	q.push(&Frame{Headers: map[string]string{"Event-Name": "CHANNEL_STATE"}})
	time.Sleep(50 * time.Millisecond) // 让 runner pop 出来并阻塞在 out 上

	// 关闭队列：那条"手上"的事件不能丢
	q.close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	select {
	case ev, ok := <-out:
		if !ok {
			t.Fatal("关闭时把手上那条事件丢了")
		}
		if ev.Get("Event-Name") != "CHANNEL_STATE" {
			t.Errorf("收到 %q", ev.Get("Event-Name"))
		}
	case <-ctx.Done():
		t.Fatal("关闭后未送达 pending 事件")
	}
}

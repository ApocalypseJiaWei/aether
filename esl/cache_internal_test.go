package esl

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// feedTransport 是一个可注入事件的传输，用于验证事件缓存行为。
type feedTransport struct {
	ev chan *transport.RawResponse
}

func newFeedTransport() *feedTransport {
	return &feedTransport{ev: make(chan *transport.RawResponse, 8192)}
}

func (f *feedTransport) SendCommand(context.Context, string) (*transport.RawResponse, error) {
	return &transport.RawResponse{}, nil
}
func (f *feedTransport) Events() <-chan *transport.RawResponse { return f.ev }
func (f *feedTransport) Close() error                          { return nil }
func (f *feedTransport) IsAlive() bool                         { return true }

func eventFor(uuid string) *transport.RawResponse {
	return &transport.RawResponse{
		ContentType: "text/event-plain",
		Headers: map[string]string{
			"Event-Name": "CHANNEL_CREATE",
			"Unique-ID":  uuid,
		},
	}
}

// TestEventCacheBounded 是长稳的关键断言：
// 连接订阅了 event plain ALL，会看到整台交换机的所有事件。若「订阅前到达」
// 的竞态缓存无上限，长期运行的服务内存会随历史通话数持续增长。
func TestEventCacheBounded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ft := newFeedTransport()
	c := &Conn{
		tr:          ft,
		subscribers: make(map[string]*subscription),
		later:       make(map[string]*cachedEvent, 64),
		laterTTL:    time.Second,
		laterCap:    128,
		ctx:         ctx,
		cancel:      cancel,
		cmdTimeout:  time.Second,
	}
	c.wg.Add(2)
	go c.eventLoop()
	go c.sweepLater()

	const total = 5000
	for i := 0; i < total; i++ {
		ft.ev <- eventFor(fmt.Sprintf("uuid-%06d", i))
	}

	// 等消费完（缓存不会再增长）
	deadline := time.Now().Add(10 * time.Second)
	last := -1
	stable := 0
	for time.Now().Before(deadline) {
		n := c.CachedEvents()
		if n == last {
			stable++
			if stable >= 3 {
				break
			}
		} else {
			stable = 0
			last = n
		}
		time.Sleep(50 * time.Millisecond)
	}

	if got := c.CachedEvents(); got > 128 {
		t.Fatalf("事件缓存无界增长：投入 %d 个不同 UUID，缓存仍有 %d 条（上限 128）", total, got)
	}
	t.Logf("✅ 事件缓存有界：投入 %d 个 UUID，缓存稳定在 %d 条（上限 128）", total, c.CachedEvents())
}

// TestEventCacheTTL 验证空闲后会按 TTL 淘汰，长期不订阅的 UUID 不会常驻。
//
// 断言全部用轮询而非固定 sleep：TTL 与清扫周期都是 120ms，固定等待（例如等 200ms
// 再断言"缓存非空"）会与清扫赛跑，在负载高时偶发失败（已踩）。
func TestEventCacheTTL(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ft := newFeedTransport()
	c := &Conn{
		tr:          ft,
		subscribers: make(map[string]*subscription),
		later:       make(map[string]*cachedEvent, 64),
		laterTTL:    120 * time.Millisecond,
		laterCap:    1024,
		ctx:         ctx,
		cancel:      cancel,
		cmdTimeout:  time.Second,
	}
	c.wg.Add(2)
	go c.eventLoop()
	go c.sweepLater()

	for i := 0; i < 10; i++ {
		ft.ev <- eventFor(fmt.Sprintf("ttl-%02d", i))
	}

	// 1) 等到缓存确实写入（TTL 内完成，最多等 1s）
	var before int
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if before = c.CachedEvents(); before > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if before == 0 {
		t.Fatal("缓存未写入")
	}

	// 2) 等到 TTL 过期并被清扫（最多等 2s）
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if c.CachedEvents() == 0 {
			t.Logf("✅ 事件缓存按 TTL 淘汰：%d 条 → 0 条", before)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("过期事件未被清理：清理前 %d 条，2s 后仍有 %d 条", before, c.CachedEvents())
}

// TestEventCacheServesSubscribeRace 确认限界之后，竞态缓存仍然有效：
// 事件先到、订阅后到，业务依然能拿到该事件。
func TestEventCacheServesSubscribeRace(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ft := newFeedTransport()
	c := &Conn{
		tr:          ft,
		subscribers: make(map[string]*subscription),
		later:       make(map[string]*cachedEvent, 64),
		laterTTL:    5 * time.Second,
		laterCap:    1024,
		ctx:         ctx,
		cancel:      cancel,
		cmdTimeout:  time.Second,
	}
	c.wg.Add(2)
	go c.eventLoop()
	go c.sweepLater()

	ft.ev <- eventFor("race-uuid")
	time.Sleep(100 * time.Millisecond) // 确保先进入缓存

	ch, unsub := c.subscribe("race-uuid")
	defer unsub()

	select {
	case ev := <-ch:
		if ev.Get("Unique-ID") != "race-uuid" {
			t.Fatalf("收到错误事件: %v", ev.Name())
		}
		t.Log("✅ 竞态缓存在限界后依然生效（先到事件在订阅时补发）")
	case <-time.After(2 * time.Second):
		t.Fatal("订阅后未收到缓存事件（竞态保护失效）")
	}
}

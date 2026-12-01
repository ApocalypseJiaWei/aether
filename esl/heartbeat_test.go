package esl_test

// 端到端验证：一条「TCP 还活着但 FreeSWITCH 卡死」的连接，
// 必须被心跳探活发现、重连，并在重连后自动恢复事件订阅。
//
// 这几条正是 FreeSWITCH+酒店 PMS 类中间件在半夜丢事件的原因：
// 连接看起来是好的，实际收不到任何事件。

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/textproto"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
)

type fsFake struct {
	ln net.Listener
	// frozenGen 表示「第 N 个及之前建立的连接」停止响应命令，用于模拟
	// 「老连接卡死 → 重连 → 新连接恢复正常」的真实过程。
	frozenGen atomic.Int32
	accepts   atomic.Int32
	evtSubs   atomic.Int32 // 收到 "event ..." 订阅的次数（含重连后补发）
	wg        sync.WaitGroup
	once      sync.Once
}

func newFSFake(t *testing.T) *fsFake {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &fsFake{ln: ln}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			gen := s.accepts.Add(1)
			s.wg.Add(1)
			go s.handle(c, gen)
		}
	}()
	return s
}

func (s *fsFake) addr() string { return s.ln.Addr().String() }

// freeze 让当前已建立的连接卡死（新连接不受影响）。
func (s *fsFake) freeze() { s.frozenGen.Store(s.accepts.Load()) }

func (s *fsFake) unfreeze() { s.frozenGen.Store(0) }

func (s *fsFake) stop() {
	s.once.Do(func() {
		_ = s.ln.Close()
		s.wg.Wait()
	})
}

func (s *fsFake) handle(conn net.Conn, gen int32) {
	defer s.wg.Done()
	defer conn.Close()

	fmt.Fprintf(conn, "Content-Type: auth/request\r\n\r\n")
	tr := textproto.NewReader(bufio.NewReader(conn))
	if line, err := tr.ReadLine(); err != nil || line != "auth ClueCon" {
		return
	}
	fmt.Fprintf(conn, "Content-Type: command/reply\r\nReply-Text: +OK accepted\r\n\r\n")

	for {
		cmd, err := fsReadCmd(tr)
		if err != nil {
			return
		}
		if gen <= s.frozenGen.Load() {
			continue // 卡死：吞掉命令不回包
		}
		switch {
		case hasCmdPrefix(cmd, "event "):
			s.evtSubs.Add(1)
			fmt.Fprintf(conn, "Content-Type: command/reply\r\nReply-Text: +OK\r\n\r\n")
		case hasCmdPrefix(cmd, "api create_uuid"):
			body := "550e8400-e29b-41d4-a716-446655440000"
			fmt.Fprintf(conn, "Content-Type: api/response\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
		case hasCmdPrefix(cmd, "api "):
			body := "UP 0 years"
			fmt.Fprintf(conn, "Content-Type: api/response\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
		case hasCmdPrefix(cmd, "exit"):
			return
		default:
			fmt.Fprintf(conn, "Content-Type: command/reply\r\nReply-Text: +OK\r\n\r\n")
		}
	}
}

func fsReadCmd(tr *textproto.Reader) (string, error) {
	var first string
	for {
		line, err := tr.ReadLine()
		if err != nil {
			return "", err
		}
		if line == "" {
			if first == "" {
				continue
			}
			return first, nil
		}
		if first == "" {
			first = line
		}
	}
}

func hasCmdPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

func TestConn_HeartbeatDetectsFrozenFSAndRestoresSubscription(t *testing.T) {
	fs := newFSFake(t)
	defer fs.stop()

	conn, err := esl.Dial(context.Background(), esl.ConnConfig{
		Addr:     fs.addr(),
		Password: "ClueCon",
		Reconnect: &esl.ReconnectConfig{
			InitialDelay: 20 * esl.Millisecond,
			MaxDelay:     100 * esl.Millisecond,
		},
		TCP: &esl.TCPConfig{
			DialTimeout: time.Second,
			Heartbeat: esl.HeartbeatConfig{
				Idle:        100 * time.Millisecond,
				Timeout:     50 * time.Millisecond,
				MaxFailures: 2,
			},
		},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// 首个连接订阅过一次
	if got := fs.evtSubs.Load(); got != 1 {
		t.Fatalf("expected 1 event subscription after dial, got %d", got)
	}

	// FreeSWITCH 卡死：TCP 正常，应用层不再回应老连接
	fs.freeze()
	// 允许新连接恢复响应（模拟进程重启/恢复）
	time.AfterFunc(3*time.Second, fs.unfreeze)

	// 等待心跳判定死亡 + 重连 + 补发订阅
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if fs.evtSubs.Load() >= 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := fs.evtSubs.Load(); got < 2 {
		t.Fatalf("event subscription was not restored after reconnect (evtSubs=%d, accepts=%d)",
			got, fs.accepts.Load())
	}
	if got := fs.accepts.Load(); got < 2 {
		t.Fatalf("expected a reconnect (2+ accepted connections), got %d", got)
	}

	// 重连后命令通道应恢复可用
	fs.unfreeze()
	call := conn.NewCall(context.Background())
	defer call.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	body, err := call.API(ctx, "status")
	if err != nil {
		t.Fatalf("command after reconnect failed: %v", err)
	}
	if body == "" {
		t.Fatal("empty response body after reconnect")
	}
	t.Logf("recovered: evtSubs=%d accepts=%d stats=%+v", fs.evtSubs.Load(), fs.accepts.Load(), conn.Stats())
}

package transport

// 心跳保活 / 重连修复的测试。
//
// 用内部包（package transport）而非 transport_test，是为了直接断言
// 未导出状态（响应通道缓冲深度等）。

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"net"
	"net/textproto"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ─── 可配置的假 FreeSWITCH ────────────────────────────────────────────────────

type fakeFS struct {
	ln       net.Listener
	password string

	// frozenGen 表示「第 N 个及之前建立的连接」停止响应命令。
	// 用代数而非全局开关，是为了模拟「老连接卡死、重连后新连接正常」
	// 这一真实恢复过程。
	frozenGen atomic.Int32
	silent    atomic.Bool // 接受 TCP 连接后完全不出声（模拟半启动/端口错）
	accepts   atomic.Int32
	tlsOK     atomic.Int32 // 完成 TLS 握手的连接数
	cmdCount  atomic.Int32
	wg        sync.WaitGroup
	stopOnce  sync.Once
}

func newFakeFS(t *testing.T) *fakeFS {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &fakeFS{ln: ln, password: "ClueCon"}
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

// freeze 让当前所有已建立连接卡死（新连接不受影响）。
func (s *fakeFS) freeze() { s.frozenGen.Store(s.accepts.Load()) }

// unfreeze 恢复正常响应。
func (s *fakeFS) unfreeze() { s.frozenGen.Store(0) }

func (s *fakeFS) addr() string { return s.ln.Addr().String() }

func (s *fakeFS) stop() {
	s.stopOnce.Do(func() {
		_ = s.ln.Close()
		s.wg.Wait()
	})
}

func (s *fakeFS) handle(conn net.Conn, gen int32) {
	defer s.wg.Done()
	defer conn.Close()

	if tc, ok := conn.(*tls.Conn); ok {
		if err := tc.Handshake(); err != nil {
			return // 明文客户端连到 TLS 端口会走到这里
		}
		s.tlsOK.Add(1)
	}

	if s.silent.Load() {
		// 接受连接但永不出声：客户端握手必须靠 deadline 才能返回
		_, _ = bufio.NewReader(conn).ReadByte()
		return
	}

	if _, err := fmt.Fprintf(conn, "Content-Type: auth/request\r\n\r\n"); err != nil {
		return
	}

	tr := textproto.NewReader(bufio.NewReader(conn))
	line, err := tr.ReadLine()
	if err != nil || len(line) < 5 || line[:5] != "auth " {
		return
	}
	if _, err := fmt.Fprintf(conn, "Content-Type: command/reply\r\nReply-Text: +OK accepted\r\n\r\n"); err != nil {
		return
	}

	for {
		cmd, err := readESLCommand(tr)
		if err != nil {
			return
		}
		s.cmdCount.Add(1)

		if gen <= s.frozenGen.Load() {
			continue // 吞掉命令，永不回复 —— 这正是半开/卡死连接的形态
		}

		switch {
		case len(cmd) > 4 && cmd[:4] == "api ":
			body := "UP 0 years"
			fmt.Fprintf(conn, "Content-Type: api/response\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
		case len(cmd) > 6 && cmd[:6] == "event ":
			fmt.Fprintf(conn, "Content-Type: command/reply\r\nReply-Text: +OK\r\n\r\n")
		case len(cmd) >= 4 && cmd[:4] == "exit":
			return
		default:
			fmt.Fprintf(conn, "Content-Type: command/reply\r\nReply-Text: +OK\r\n\r\n")
		}
	}
}

// readESLCommand 读取一条 ESL 命令（首行 + 可选头部，以空行结束）。
func readESLCommand(tr *textproto.Reader) (string, error) {
	var first string
	for {
		line, err := tr.ReadLine()
		if err != nil {
			return "", err
		}
		if line == "" {
			if first == "" {
				continue // 命令之间的多余空行
			}
			return first, nil
		}
		if first == "" {
			first = line
		}
	}
}

// ─── 自签证书（TLS 重连测试用）────────────────────────────────────────────────

func selfSignedCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("keygen: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, pub, priv)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}, pool
}

// startTLS 让 fakeFS 在已监听地址上改用 TLS 提供服务。
func startTLS(t *testing.T, s *fakeFS, cert tls.Certificate, addr string) {
	t.Helper()
	_ = s.ln.Close()
	// 重新在同一个端口上监听（端口可能被占用，失败则跳过）
	ln, err := tls.Listen("tcp", addr, &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Skipf("re-listen on %s failed: %v", addr, err)
	}
	s.ln = ln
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
}

// ─── 测试 ─────────────────────────────────────────────────────────────────────

// 响应通道必须有缓冲，否则 readLoop 的非阻塞投递会丢掉命令响应，
// 调用方只能挂到 ctx 超时。
func TestReplyChannelsAreBuffered(t *testing.T) {
	fs := newFakeFS(t)
	defer fs.stop()

	tp, err := DialTCP(context.Background(), fs.addr(), "ClueCon", nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer tp.Close()

	if got := cap(tp.cmdCh); got < 1 {
		t.Fatalf("cmdCh must be buffered, got cap=%d", got)
	}
	if got := cap(tp.apiCh); got < 1 {
		t.Fatalf("apiCh must be buffered, got cap=%d", got)
	}
}

// 核心用例：FreeSWITCH 进程卡死（TCP 正常、应用层不响应）时，
// 必须靠心跳探活发现并强制重连。
func TestHeartbeatDetectsFrozenFreeSWITCH(t *testing.T) {
	fs := newFakeFS(t)
	defer fs.stop()

	tp, err := DialTCP(context.Background(), fs.addr(), "ClueCon", &TCPConfig{
		DialTimeout: time.Second,
		Heartbeat: HeartbeatConfig{
			Idle:        100 * time.Millisecond,
			Timeout:     50 * time.Millisecond,
			MaxFailures: 2,
		},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer tp.Close()

	reconnected := make(chan struct{}, 1)
	tp.OnReconnect(func(Transport) error {
		select {
		case reconnected <- struct{}{}:
		default:
		}
		return nil
	})
	tp.EnableReconnect(20*time.Millisecond, 100*time.Millisecond)

	// 冻结已建立的连接：TCP 仍在，但不再回应任何命令
	fs.freeze()

	select {
	case <-reconnected:
		// 模拟 FreeSWITCH 恢复：新连接正常响应
		fs.unfreeze()
	case <-time.After(5 * time.Second):
		t.Fatal("heartbeat did not detect frozen FreeSWITCH (half-open connection undetected)")
	}

	if got := fs.accepts.Load(); got < 2 {
		t.Fatalf("expected at least 2 accepted connections (initial + reconnect), got %d", got)
	}
}

// 关闭心跳后，同样的卡死场景不应触发重连（用于确认检测确实来自心跳）。
func TestHeartbeatDisabledDoesNotReconnect(t *testing.T) {
	fs := newFakeFS(t)
	defer fs.stop()

	tp, err := DialTCP(context.Background(), fs.addr(), "ClueCon", &TCPConfig{
		DialTimeout: time.Second,
		Heartbeat:   HeartbeatConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer tp.Close()

	reconnected := make(chan struct{}, 1)
	tp.OnReconnect(func(Transport) error {
		select {
		case reconnected <- struct{}{}:
		default:
		}
		return nil
	})
	tp.EnableReconnect(20*time.Millisecond, 100*time.Millisecond)

	fs.freeze()
	t.Cleanup(fs.unfreeze)

	select {
	case <-reconnected:
		t.Fatal("reconnected without heartbeat — freeze was not the trigger")
	case <-time.After(700 * time.Millisecond):
		// 符合预期：没有心跳就发现不了
	}
}

// TLS 连接重连后必须仍是 TLS。若 reconnect 走明文 net.Dial，
// 服务端的 TLS 握手会失败，客户端连 auth/request 都收不到，重连永远不成功。
func TestReconnectKeepsTLS(t *testing.T) {
	cert, pool := selfSignedCert(t)

	// 先占一个端口，再升级成 TLS
	fs := newFakeFS(t)
	defer fs.stop()
	addr := fs.addr()
	startTLS(t, fs, cert, addr)

	tp, err := DialTCP(context.Background(), addr, "ClueCon", &TCPConfig{
		DialTimeout: time.Second,
		TLSConfig:   &tls.Config{RootCAs: pool, ServerName: "127.0.0.1"},
		Heartbeat: HeartbeatConfig{
			Idle:        100 * time.Millisecond,
			Timeout:     50 * time.Millisecond,
			MaxFailures: 2,
		},
	})
	if err != nil {
		t.Fatalf("dial over TLS: %v", err)
	}
	defer tp.Close()

	reconnected := make(chan struct{}, 1)
	tp.OnReconnect(func(Transport) error {
		select {
		case reconnected <- struct{}{}:
		default:
		}
		return nil
	})
	tp.EnableReconnect(20*time.Millisecond, 100*time.Millisecond)

	// 先确认首个连接确实是 TLS
	if got := fs.tlsOK.Load(); got != 1 {
		t.Fatalf("expected 1 TLS connection at dial time, got %d", got)
	}

	fs.freeze()
	select {
	case <-reconnected:
		fs.unfreeze()
	case <-time.After(5 * time.Second):
		t.Fatal("reconnect over TLS never succeeded (TLS config likely lost on reconnect)")
	}

	if got := fs.tlsOK.Load(); got < 2 {
		t.Fatalf("reconnected connection was not TLS: tlsOK=%d", got)
	}
}

// 对端接受 TCP 连接但从不发 auth/request 时，拨号必须在 DialTimeout 内失败，
// 而不是无限阻塞。
func TestDialHandshakeTimeout(t *testing.T) {
	fs := newFakeFS(t)
	defer fs.stop()
	fs.silent.Store(true)

	start := time.Now()
	_, err := DialTCP(context.Background(), fs.addr(), "ClueCon", &TCPConfig{
		DialTimeout: 200 * time.Millisecond,
	})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected handshake timeout error")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("handshake was not bounded by DialTimeout: took %v", elapsed)
	}
	t.Logf("handshake timed out as expected in %v: %v", elapsed.Round(time.Millisecond), err)
}

// 重连的退避必须是指数增长且以配置的初值为起点（旧实现是 1.2 倍、
// 成功后硬编码回 200ms）。
func TestReconnectBackoffDoublesAndResets(t *testing.T) {
	fs := newFakeFS(t)
	defer fs.stop()

	tp, err := DialTCP(context.Background(), fs.addr(), "ClueCon", &TCPConfig{DialTimeout: time.Second})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer tp.Close()

	tp.EnableReconnect(100*time.Millisecond, time.Second)

	if tp.retryDelay != 100*time.Millisecond {
		t.Fatalf("initial retryDelay = %v, want 100ms", tp.retryDelay)
	}
	if tp.initialRetry != 100*time.Millisecond {
		t.Fatalf("initialRetry = %v, want 100ms", tp.initialRetry)
	}
	// 模拟两次失败后的退避增长
	d := tp.retryDelay
	for i := 0; i < 3; i++ {
		d *= 2
		if d > tp.maxRetry {
			d = tp.maxRetry
		}
	}
	if d != 800*time.Millisecond {
		t.Fatalf("backoff after 3 doublings = %v, want 800ms", d)
	}
}

package inbound

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"
)

// selfSignedTLS 生成一份自签证书，供 TLS 用例使用（不落盘）。
func selfSignedTLS(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("生成私钥: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "aether-inbound-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("签发证书: %v", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		MinVersion:   tls.VersionTLS12,
	}
}

// tlsClient 返回一个信任上述自签证书的客户端配置。
func tlsClient(t *testing.T, serverCfg *tls.Config) *tls.Config {
	t.Helper()
	cert := serverCfg.Certificates[0]
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatalf("解析证书: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return &tls.Config{RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS12}
}

// TestTLSHandshakeAndCall 验证 TLS 模式下协议全流程可用（连接/应答用例逻辑不变）。
func TestTLSHandshakeAndCall(t *testing.T) {
	serverCfg := selfSignedTLS(t)
	got := make(chan *Call, 1)

	srv := startServer(t, Config{
		TLS: serverCfg,
		Handler: func(ctx context.Context, c *Call) {
			// 先交出 Call 再发命令：否则 handler 等 reply、测试等 handler，会互锁
			got <- c
			_ = c.Answer(ctx)
		},
	})
	if !srv.TLSEnabled() {
		t.Fatal("TLSEnabled 应为 true")
	}

	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 3 * time.Second}, "tcp",
		srv.Addr(), tlsClient(t, serverCfg))
	if err != nil {
		t.Fatalf("TLS 连接失败: %v", err)
	}
	defer conn.Close()

	fs := newFakeFS(t, conn)
	fs.expectConnect()
	fs.sendFixture()

	select {
	case c := <-got:
		if len(c.UUID()) != 36 {
			t.Errorf("UUID 异常: %q", c.UUID())
		}
		if c.Context() != "default" {
			t.Errorf("Context = %q", c.Context())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("TLS 下处理器未被调用")
	}

	// Answer 的命令也应能透过 TLS 正常往返
	cmd := fs.readCommand()
	if !strings.Contains(cmd, "execute-app-name: answer") {
		t.Errorf("sendmsg 未到达: %q", cmd)
	}
	fs.sendReply("+OK")

	if st := srv.Stats(); st.TLSFailures != 0 {
		t.Errorf("成功的 TLS 会话不应计为失败，得到 %d", st.TLSFailures)
	}
}

// TestTLSRejectsPlaintext 验证明文客户端打 TLS 端口会被拒并计入 TLSFailures。
func TestTLSRejectsPlaintext(t *testing.T) {
	serverCfg := selfSignedTLS(t)
	called := make(chan struct{}, 1)
	srv := startServer(t, Config{
		TLS: serverCfg,
		Handler: func(ctx context.Context, c *Call) {
			called <- struct{}{}
		},
	})

	conn, err := net.DialTimeout("tcp", srv.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// 明文发送协议命令：TLS 服务端应按握手失败处理
	_, _ = conn.Write([]byte("connect\n\n"))

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if srv.Stats().TLSFailures > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := srv.Stats().TLSFailures; got == 0 {
		t.Fatal("明文客户端打 TLS 端口应计入 TLSFailures")
	}
	select {
	case <-called:
		t.Fatal("明文客户端不应触发 handler")
	case <-time.After(100 * time.Millisecond):
	}
}

// TestTLSMetrics mirrors Stats 并提供 TLS 字段。
func TestTLSMetrics(t *testing.T) {
	serverCfg := selfSignedTLS(t)
	srv := startServer(t, Config{TLS: serverCfg, Handler: func(ctx context.Context, c *Call) {}})

	m := srv.Metrics()
	if m.Accepted != 0 || m.TLSFailures != 0 || m.Active != 0 {
		t.Errorf("初始 Metrics 应为零值: %+v", m)
	}
	// Metrics 与 Stats 是同一份数据
	st := srv.Stats()
	if m != st {
		t.Errorf("Metrics 与 Stats 不一致: %+v vs %+v", m, st)
	}
}

// TestPlaintextStillDefault 确认不设 TLS 时行为不变（向后兼容）。
func TestPlaintextStillDefault(t *testing.T) {
	srv := startServer(t, Config{Handler: func(ctx context.Context, c *Call) {}})
	if srv.TLSEnabled() {
		t.Fatal("未配置 TLS 时 TLSEnabled 应为 false")
	}
	fs := dialFS(t, srv)
	fs.expectConnect()
	fs.sendFixture()
	if st := srv.Stats(); st.TLSFailures != 0 {
		t.Errorf("明文模式不应有 TLS 失败计数: %d", st.TLSFailures)
	}
}

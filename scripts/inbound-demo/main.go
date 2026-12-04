// inbound-demo 用 inbound 包起一个最小服务端：接起、保持一会儿、挂断。
// 用于真机验证（在 FreeSWITCH 的网络命名空间里跑，dialplan/originate 指向它）。
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"os"
	"os/signal"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ApocalypseJiaWei/aether/inbound"
)

func main() {
	addr := flag.String("listen", ":8084", "监听地址")
	hold := flag.Duration("hold", 2*time.Second, "接起后保持多久再挂断")
	sessionTimeout := flag.Duration("session-timeout", 30*time.Second, "单通会话兜底超时")
	maxSessions := flag.Int("max-sessions", 1000, "并发会话上限")
	statsInterval := flag.Duration("stats-interval", 0, "统计输出间隔（0=不输出）")
	quiet := flag.Bool("quiet", false, "只输出统计，不打印每通电话/事件（压测用）")
	selfSigned := flag.Bool("self-signed", false, "内存生成自签证书并启用 TLS（演示/测试用）")
	proxyListen := flag.String("proxy-listen", "", "代理模式：明文监听地址（供 FreeSWITCH 连接）")
	proxyTarget := flag.String("proxy-target", "", "代理模式：TLS 目标（aether 服务端）")
	plainProbe := flag.String("plain-probe", "", "负向探测：用明文连接该地址并发 connect（用于验证 TLS 端口拒绝明文）")
	flag.Parse()

	if *plainProbe != "" {
		runPlainProbe(*plainProbe)
		return
	}

	// 代理模式：FS 只会说明文，这里做"明文 → TLS"的桥，模拟 stunnel。
	if *proxyListen != "" {
		runProxy(*proxyListen, *proxyTarget)
		return
	}

	var peakActive atomic.Int64
	var calls atomic.Int64

	logger := log.New(os.Stdout, "[inbound] ", log.LstdFlags|log.Lmicroseconds)

	var tlsCfg *tls.Config
	if *selfSigned {
		tlsCfg = mustSelfSigned()
		fmt.Printf("TLS enabled (self-signed, addr %s)\n", *addr)
	}

	srv, err := inbound.NewServer(inbound.Config{
		TLS:            tlsCfg,
		Addr:           *addr,
		SessionTimeout: *sessionTimeout,
		MaxSessions:    *maxSessions,
		Logger:         logger,
		Handler: func(ctx context.Context, c *inbound.Call) {
			calls.Add(1)
			if !*quiet {
				fmt.Printf("CALL %s from=%s to=%s ctx=%s mode=%s control=%s vars=%d\n",
					c.UUID(), c.CallerID(), c.Destination(), c.Context(),
					c.SocketMode(), c.Control(), len(c.Headers()))
			}
			if err := c.Subscribe(ctx); err != nil {
				if !*quiet {
					fmt.Println("SUBSCRIBE ERR", err)
				}
			} else if !*quiet {
				// 事件流验证：把每条事件的类型与关键字段打出来
				go func() {
					for ev := range c.Events() {
						fmt.Printf("EVENT %s app=%s digits=%s cause=%s\n",
							ev.Get("Event-Name"), ev.Get("Application"),
							ev.Get("DTMF-Digit"), ev.Get("Hangup-Cause"))
					}
				}()
			}
			if err := c.Answer(ctx); err != nil {
				fmt.Println("ANSWER ERR", err)
				return
			}
			if !*quiet {
				fmt.Println("ANSWERED", c.UUID())
			}
			select {
			case <-time.After(*hold):
			case <-c.Done():
				fmt.Println("DISCONNECTED", c.UUID())
				return
			}
			if err := c.Hangup(ctx, "NORMAL_CLEARING"); err != nil {
				if !*quiet {
					fmt.Println("HANGUP ERR", err)
				}
				return
			}
			if !*quiet {
				fmt.Println("HUNGUP", c.UUID())
			}
			// 挂断后继续收尾随事件（CHANNEL_HANGUP_COMPLETE），最多等 3 秒
			select {
			case <-c.Done():
			case <-time.After(3 * time.Second):
				if !*quiet {
					fmt.Println("DONE TIMEOUT", c.UUID())
				}
			}
		},
	})
	if err != nil {
		log.Fatalf("NewServer: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Printf("listening %s baseline_goroutines=%d\n", *addr, runtime.NumGoroutine())

	if *statsInterval > 0 {
		go func() {
			t := time.NewTicker(*statsInterval)
			defer t.Stop()
			for range t.C {
				st := srv.Stats()
				if st.Active > peakActive.Load() {
					peakActive.Store(st.Active)
				}
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				fmt.Printf("STATS active=%d peak=%d accepted=%d completed=%d rejected=%d handshake=%d dropped=%d goroutines=%d heapMB=%.1f\n",
					st.Active, peakActive.Load(), st.Accepted, st.Completed, st.Rejected,
					st.Handshake, st.DroppedEvt, runtime.NumGoroutine(),
					float64(ms.HeapAlloc)/(1024*1024))
			}
		}()
	}
	if err := srv.Serve(ctx); err != nil {
		log.Fatalf("Serve: %v", err)
	}
	st := srv.Stats()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	fmt.Printf("FINAL accepted=%d completed=%d rejected=%d handshake=%d dropped=%d peak=%d calls=%d goroutines=%d heapMB=%.1f\n",
		st.Accepted, st.Completed, st.Rejected, st.Handshake, st.DroppedEvt,
		peakActive.Load(), calls.Load(), runtime.NumGoroutine(),
		float64(ms.HeapAlloc)/(1024*1024))
}

// mustSelfSigned 在内存里生成一份自签证书，避免测试依赖 openssl 与磁盘文件。
func mustSelfSigned() *tls.Config {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		log.Fatalf("生成密钥: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "aether-inbound-demo"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		log.Fatalf("签发证书: %v", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		MinVersion:   tls.VersionTLS12,
	}
}

// runProxy 在 listen 上接受明文连接，逐条转成到 target 的 TLS 连接（替代 stunnel）。
func runProxy(listen, target string) {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		log.Fatalf("proxy listen: %v", err)
	}
	fmt.Printf("proxy %s -> tls %s\n", listen, target)
	for {
		in, err := ln.Accept()
		if err != nil {
			return
		}
		go func(in net.Conn) {
			defer in.Close()
			out, err := tls.Dial("tcp", target, &tls.Config{
				InsecureSkipVerify: true, // 演示用自签证书
				MinVersion:         tls.VersionTLS12,
			})
			if err != nil {
				fmt.Println("proxy dial:", err)
				return
			}
			defer out.Close()
			done := make(chan struct{}, 2)
			go func() { _, _ = io.Copy(out, in); done <- struct{}{} }()
			go func() { _, _ = io.Copy(in, out); done <- struct{}{} }()
			<-done
		}(in)
	}
}

// runPlainProbe 用明文连一个 TLS 端口并发 connect，验证服务端会拒绝。
func runPlainProbe(addr string) {
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		fmt.Println("probe dial:", err)
		os.Exit(1)
	}
	defer conn.Close()
	_, _ = conn.Write([]byte("connect\n\n"))
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 16)
	n, err := conn.Read(buf)
	fmt.Printf("plain-probe got %d bytes, err=%v\n", n, err)
}

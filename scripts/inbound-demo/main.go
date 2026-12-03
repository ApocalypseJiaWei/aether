// inbound-demo 用 inbound 包起一个最小服务端：接起、保持一会儿、挂断。
// 用于真机验证（在 FreeSWITCH 的网络命名空间里跑，dialplan/originate 指向它）。
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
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
	flag.Parse()

	var peakActive atomic.Int64
	var calls atomic.Int64

	logger := log.New(os.Stdout, "[inbound] ", log.LstdFlags|log.Lmicroseconds)
	srv, err := inbound.NewServer(inbound.Config{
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

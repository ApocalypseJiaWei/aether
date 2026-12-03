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
	"syscall"
	"time"

	"github.com/ApocalypseJiaWei/aether/inbound"
)

func main() {
	addr := flag.String("listen", ":8084", "监听地址")
	hold := flag.Duration("hold", 2*time.Second, "接起后保持多久再挂断")
	sessionTimeout := flag.Duration("session-timeout", 30*time.Second, "单通会话兜底超时")
	flag.Parse()

	logger := log.New(os.Stdout, "[inbound] ", log.LstdFlags|log.Lmicroseconds)
	srv, err := inbound.NewServer(inbound.Config{
		Addr:           *addr,
		SessionTimeout: *sessionTimeout,
		Logger:         logger,
		Handler: func(ctx context.Context, c *inbound.Call) {
			fmt.Printf("CALL %s from=%s to=%s ctx=%s mode=%s control=%s vars=%d\n",
				c.UUID(), c.CallerID(), c.Destination(), c.Context(),
				c.SocketMode(), c.Control(), len(c.Headers()))
			if err := c.Subscribe(ctx); err != nil {
				fmt.Println("SUBSCRIBE ERR", err)
			} else {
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
			fmt.Println("ANSWERED", c.UUID())
			select {
			case <-time.After(*hold):
			case <-c.Done():
				fmt.Println("DISCONNECTED", c.UUID())
				return
			}
			if err := c.Hangup(ctx, "NORMAL_CLEARING"); err != nil {
				fmt.Println("HANGUP ERR", err)
				return
			}
			fmt.Println("HUNGUP", c.UUID())
			// 挂断后继续收尾随事件（CHANNEL_HANGUP_COMPLETE），最多等 3 秒
			select {
			case <-c.Done():
			case <-time.After(3 * time.Second):
				fmt.Println("DONE TIMEOUT", c.UUID())
			}
		},
	})
	if err != nil {
		log.Fatalf("NewServer: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Printf("listening %s\n", *addr)
	if err := srv.Serve(ctx); err != nil {
		log.Fatalf("Serve: %v", err)
	}
	fmt.Println("stats:", srv.Stats())
}

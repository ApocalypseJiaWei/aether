// inbound-capture 抓取 FreeSWITCH 的 `socket` 应用（ESL inbound 模式）原始字节。
//
// 用途：写 inbound 服务端之前先把协议钉死——尤其是初始 channel-data 头块的
// 具体帧格式。只做抓包与打印，不做任何业务逻辑。
package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

func main() {
	listen := flag.String("listen", ":8084", "监听地址")
	probe := flag.String("probe", "", "连接后向 FreeSWITCH 发送的命令（空 = 只收不发）")
	raw := flag.String("raw", "", "连接后原样发送的字节（不做换行补全，用于探测握手）")
	probeDelay := flag.Duration("probe-delay", 1500*time.Millisecond, "发送命令前的等待")
	duration := flag.Duration("duration", 8*time.Second, "单连接读取总时长")
	out := flag.String("out", "", "把收到的原始字节追加写入该文件（用于生成测试 fixture）")
	flag.Parse()

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		fmt.Println("listen:", err)
		os.Exit(1)
	}
	fmt.Printf("=== listening %s (probe=%q delay=%s duration=%s)\n", *listen, *probe, *probeDelay, *duration)

	conn, err := ln.Accept()
	if err != nil {
		fmt.Println("accept:", err)
		os.Exit(1)
	}
	defer conn.Close()
	fmt.Printf("=== CONNECTED #1 from %s\n", conn.RemoteAddr())

	// 同时接受后续连接：只 accept 一条时，若 FreeSWITCH 开了多条连接，
	// 真正承载 socket 应用的那条可能一直留在 backlog 里（排查踩过）。
	go func() {
		for i := 2; ; i++ {
			extra, err := ln.Accept()
			if err != nil {
				return
			}
			fmt.Printf("=== CONNECTED #%d from %s（额外连接，独立读取）\n", i, extra.RemoteAddr())
			go func(c net.Conn, id int) {
				defer c.Close()
				b := make([]byte, 8192)
				for {
					n, err := c.Read(b)
					if n > 0 {
						fmt.Printf("=== [conn#%d] RECV %d bytes\n--- quoted ---\n%s\n", id, n, strconv.Quote(string(b[:n])))
					}
					if err != nil {
						return
					}
				}
			}(extra, i)
		}
	}()

	if *raw != "" {
		go func() {
			time.Sleep(*probeDelay)
			fmt.Printf("=== SEND RAW %q\n", *raw)
			if _, err := conn.Write([]byte(*raw)); err != nil {
				fmt.Println("=== SEND RAW FAILED:", err)
			}
		}()
	}
	if *probe != "" {
		go func() {
			time.Sleep(*probeDelay)
			fmt.Printf("=== SEND %q\n", *probe)
			if _, err := fmt.Fprintf(conn, "%s\n\n", *probe); err != nil {
				fmt.Println("=== SEND FAILED:", err)
			}
		}()
	}

	var outFile *os.File
	if *out != "" {
		f, err := os.OpenFile(*out, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			fmt.Println("open out:", err)
			os.Exit(1)
		}
		outFile = f
		defer outFile.Close()
	}

	_ = conn.SetReadDeadline(time.Now().Add(*duration))
	buf := make([]byte, 8192)
	total := 0
	for {
		n, err := conn.Read(buf)
		if n > 0 {
			total += n
			chunk := buf[:n]
			if outFile != nil {
				_, _ = outFile.Write(chunk)
			}
			fmt.Printf("=== RECV %d bytes (total %d) at %s\n", n, total, time.Now().Format("15:04:05.000"))
			fmt.Printf("--- quoted ---\n%s\n", strconv.Quote(string(chunk)))
			fmt.Printf("--- hex (first 256) ---\n%s\n", hexDump(chunk, 256))
		}
		if err != nil {
			fmt.Println("=== READ END:", err)
			break
		}
	}
	fmt.Printf("=== DONE total=%d\n", total)
}

// hexDump 输出便于比对的十六进制 + ASCII。
func hexDump(b []byte, limit int) string {
	if len(b) > limit {
		b = b[:limit]
	}
	var sb strings.Builder
	for i := 0; i < len(b); i += 16 {
		end := i + 16
		if end > len(b) {
			end = len(b)
		}
		hexPart := make([]string, 0, 16)
		ascii := make([]byte, 0, 16)
		for _, c := range b[i:end] {
			hexPart = append(hexPart, fmt.Sprintf("%02x", c))
			if c >= 32 && c < 127 {
				ascii = append(ascii, c)
			} else {
				ascii = append(ascii, '.')
			}
		}
		sb.WriteString(fmt.Sprintf("%04x  %-48s %s\n", i, strings.Join(hexPart, " "), ascii))
	}
	return sb.String()
}

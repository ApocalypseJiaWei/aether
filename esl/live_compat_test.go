package esl_test

// FreeSWITCH 兼容性自检：连上交换机后逐项验证本库依赖的协议行为。
//
// 用法：
//   FS_ADDR=127.0.0.1:8021 go test ./esl/ -run TestFSCompatibility -v
// 或在软电话实验室里：
//   ./scripts/sip-test.sh TestFSCompatibility
//
// 输出一张矩阵表，确认当前交换机版本与 docs/COMPATIBILITY.md 的结论一致。

import (
	"context"
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
)

func TestFSCompatibility(t *testing.T) {
	addr := os.Getenv("FS_ADDR")
	if addr == "" {
		t.Skip("FS_ADDR 未设置，跳过兼容性自检")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pwd := os.Getenv("FS_PASSWORD")
	if pwd == "" {
		pwd = "ClueCon" // FreeSWITCH 默认口令
	}
	conn, err := esl.Dial(ctx, esl.ConnConfig{Addr: addr, Password: pwd})
	if err != nil {
		t.Skipf("连接 FreeSWITCH 失败: %v", err)
	}
	defer conn.Close()
	if conn.FSVersion() == "" {
		// Dial 时会尽力探测版本；密码可能来自环境变量缺省值
		time.Sleep(200 * time.Millisecond)
	}

	call := conn.NewCall(ctx)
	defer call.Close()

	type check struct {
		name   string
		detail string
		ok     bool
		core   bool
	}
	var results []check

	run := func(name, detail string, core bool, fn func() (string, bool)) {
		note, ok := fn()
		if detail != "" {
			note = detail + " " + note
		}
		results = append(results, check{name: name, detail: note, ok: ok, core: core})
	}

	// 1. 版本可获取（Dial 阶段已探测）
	run("api version", "", true, func() (string, bool) {
		v := conn.FSVersion()
		if v == "" {
			return "(未获取到)", false
		}
		return v, true
	})

	// 2. api status —— 心跳探针依赖它
	run("api status", "", true, func() (string, bool) {
		v, err := call.API(ctx, "status")
		if err != nil {
			return err.Error(), false
		}
		return strings.SplitN(v, "\n", 2)[0], strings.Contains(v, "UP") || len(v) > 0
	})

	// 3. create_uuid —— Originate 预生成 UUID 依赖它
	uuidRe := regexp.MustCompile(`^[0-9a-fA-F-]{36}$`)
	run("api create_uuid", "", true, func() (string, bool) {
		v, err := call.API(ctx, "create_uuid")
		if err != nil {
			return err.Error(), false
		}
		v = strings.TrimSpace(v)
		return v, uuidRe.MatchString(v)
	})

	// 4. bgapi + Job-UUID 头 —— 异步呼叫依赖它
	run("bgapi Job-UUID", "", true, func() (string, bool) {
		job, err := call.BGAPI(ctx, "status")
		if err != nil {
			return err.Error(), false
		}
		return job, job != ""
	})

	// 5. event plain 订阅（全量与白名单两种形式）
	run("event plain ALL", "", true, func() (string, bool) {
		_, err := conn.Transport().SendCommand(ctx, "event plain ALL")
		return "", err == nil
	})
	run("event plain <list>", "", true, func() (string, bool) {
		_, err := conn.Transport().SendCommand(ctx, "event plain CHANNEL_ANSWER CHANNEL_HANGUP_COMPLETE")
		return "", err == nil
	})

	// 6. show channels as json —— 未来状态对齐会用到
	run("show channels as json", "", false, func() (string, bool) {
		v, err := call.API(ctx, "show channels as json")
		if err != nil {
			return err.Error(), false
		}
		var anyJSON any
		if err := json.Unmarshal([]byte(v), &anyJSON); err != nil {
			return "返回非 JSON", false
		}
		return "JSON OK", true
	})

	// 7. 错误语义：未知 API 必须回 -ERR（库据此上报错误）
	run("error reply (-ERR)", "", true, func() (string, bool) {
		v, err := call.API(ctx, "aether_definitely_not_a_command")
		if err != nil {
			return err.Error(), false
		}
		return strings.TrimSpace(v), strings.HasPrefix(strings.TrimSpace(v), "-ERR")
	})

	// 8. 事件头大小写：观察一条真实事件里的 Unique-ID 字段形式
	run("event header casing", "", false, func() (string, bool) {
		cctx, c2 := context.WithTimeout(ctx, 15*time.Second)
		defer c2()
		c := conn.NewCall(cctx)
		defer c.Close()
		if err := c.Originate(cctx, esl.OriginateRequest{
			Destination: "null/", App: "park", Timeout: 10, AsyncOriginate: true,
		}); err != nil {
			return err.Error(), false
		}
		for {
			select {
			case ev := <-c.Events():
				if ev.Name() != "CHANNEL_CREATE" && ev.Name() != "CHANNEL_ANSWER" {
					continue
				}
				// 记录实际收到的键名，验证 HeaderCI 能覆盖
				var keys []string
				for k := range ev.Headers {
					if strings.EqualFold(k, "Unique-ID") {
						keys = append(keys, k)
					}
				}
				ok := ev.Get("Unique-ID") != "" && ev.Get("unique-id") != ""
				return "keys=" + strings.Join(keys, ","), ok
			case <-cctx.Done():
				return "未见事件", false
			}
		}
	})

	// 输出矩阵
	version := conn.FSVersion()
	if version == "" {
		version = "(unknown)"
	}
	short := conn.FSVersionShort()
	t.Logf("FreeSWITCH 版本: %s   (短版本 %s)", version, short)
	t.Logf("%-24s %-6s %s", "检查项", "结果", "说明")
	t.Logf("%s", strings.Repeat("-", 78))
	var failedCore []string
	for _, r := range results {
		status := "PASS"
		if !r.ok {
			status = "FAIL"
			if r.core {
				failedCore = append(failedCore, r.name)
			}
		}
		t.Logf("%-24s %-6s %s", r.name, status, r.detail)
	}

	// 与文档矩阵对照
	if short != "" && !strings.HasPrefix(short, "1.10") && !strings.HasPrefix(short, "1.11") {
		t.Logf("提示: 该版本 (%s) 未在 docs/COMPATIBILITY.md 的已验证矩阵内，请以上表结果为准",
			short)
	}
	if len(failedCore) > 0 {
		t.Fatalf("核心协议检查未通过: %v（该 FreeSWITCH 版本可能不兼容，见 docs/COMPATIBILITY.md）",
			failedCore)
	}
}

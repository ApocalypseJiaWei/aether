# Release Notes — v1.2.1（inbound 加固）

> 补丁版本，**无公开 API 变更**。TLS 与指标导出按 semver 归 v1.3.0
> （见 [docs/design/inbound-v1.2.1.md](design/inbound-v1.2.1.md)）。

## 改了什么

### 1. 错误信息带上上下文

以前：

```
inbound: command rejected: -ERR FILE NOT FOUND
```

现在：

```
inbound: playback 6e58...: command rejected: -ERR FILE NOT FOUND
```

一个进程同时跑着几百通电话时，"command rejected" 本身不构成可行动的信息——
现在能直接看出**哪个应用**、**哪通电话**失败。

### 2. 并发容量有了硬数据

新增 `TestConcurrentSessionsSynthetic`：直接用真实抓包帧作为协议客户端，
绕开 FreeSWITCH 的拨号速率，压服务端本身。

| 并发会话 | 结果 |
|---|---|
| 200 | 全部接受+完成 |
| 500 | 全部接受+完成 |
| **1000** | **全部接受+完成，103 ms**，goroutine 回落基线 |

真实呼叫路径（`scripts/inbound-load.sh`，经 FreeSWITCH）：

| 并发 | 结果 |
|---|---|
| 50 | 50/50 完成、0 丢弃 |
| 100 | 100/100 完成、0 丢弃 |
| 200 | 200/200 完成、0 丢弃 |

### 3. 长稳

`scripts/inbound-soak.sh`：持续发起呼叫，按分钟采样 goroutine 与堆，
断言不单调上涨（失败会打印完整日志）。

**30 分钟实测**：7090 通全部接受并完成、0 拒绝、0 丢弃；goroutine 3 → 峰值 35
→ 回落 5；堆 2.7 MB → 2.9 MB（持平）。

### 4. 覆盖率与死代码

- `inbound` 语句覆盖率 86% → **90.5%**；
- 删掉两个未使用的辅助函数（`readAll`/`parseInt`）与未接线的 `session.onClose`；
- 每个控制方法（`Answer`/`Playback`/`Bridge`/`Record`/`Hangup`/`Linger`/`NoLinger`）
  都有线级断言，防止参数拼错。

## 升级指引

无 API 变更，直接 `go get github.com/ApocalypseJiaWei/aether@v1.2.1` 即可。
行为差异仅在错误字符串（如果你对错误文本做了字符串匹配，需要调整）。

## 验证

| 项目 | 结果 |
|---|---|
| 单测 | `inbound` 90.5%，全量 `-race` 全绿 |
| 真实并发 | 50/100/200 全部完成、0 事件丢弃 |
| 合成并发 | 1000 会话 103 ms，goroutine 回落 |
| 长稳 | 30 分钟 7090 通，0 失败，goroutine/堆持平 |
| 回归 | v1.0.x 25 例 + v1.1.0 双节点 6 例 + v1.2.0 inbound 真机 8 项 |

## 已知边界

- 无 TLS（v1.3.0）；
- 事件通道满时丢最旧（需要完整事件流的应用请把 `Events()` 读干净）；
- 事件优先级已在 v1.3.1 提供（`Config.CriticalEvents`）。

# Release Notes — v1.2.0（呼入：库自带 outbound socket 服务端）

> 设计依据：[ROADMAP § Inbound](../docs/ROADMAP.md) · 协议抓包：[P0 报告](../reports/inbound-p0-capture-2026-12-03.md)

## 一句话

**库现在能接呼入了。** FreeSWITCH 通过 dialplan 的 `socket` 应用主动连到你的进程，
一通电话一条连接、天然绑定通道；业务只写一个 handler，不碰 UUID、不轮询。

## 新增能力

### 1. 一个 handler 接完一通电话

```go
srv, _ := inbound.NewServer(inbound.Config{
    Addr:           ":8084",
    MaxSessions:    2000,
    SessionTimeout: 10 * time.Minute,
    Handler: func(ctx context.Context, c *inbound.Call) {
        log.Printf("来电 %s -> %s (%s)", c.CallerID(), c.Destination(), c.Context())
        _ = c.Subscribe(ctx)                 // 订阅本通道事件
        _ = c.Answer(ctx)
        _ = c.Playback(ctx, "ivr/welcome.wav")
        _ = c.Bridge(ctx, "sofia/gateway/queue/100")
    },
})
_ = srv.Serve(ctx)
```

### 2. 首帧就给全量信息

`connect` 之后 FreeSWITCH 回一个 ~9KB 的 `CHANNEL_DATA` 帧，里面直接有：

- `Channel-Unique-ID`（UUID）
- 主叫 / 被叫号码、context、通道名、通道状态
- **全部 189 个通道变量**（`variable_*`）

不需要再查一次 `show channels`。

### 3. 事件流

`Subscribe()` 后事件通过 `c.Events()` 投递：

```
CHANNEL_PARK → CHANNEL_EXECUTE(answer) → CHANNEL_ANSWER
→ CHANNEL_EXECUTE_COMPLETE(answer) → DTMF → CHANNEL_HANGUP_COMPLETE
```

事件通道是**辅助性**的：handler 不读时丢最旧一条并计数（`Dropped()`），
**绝不阻塞读循环**。

### 4. 背压与兜底

| 机制 | 行为 |
|---|---|
| `MaxSessions` | 超限连接接受后立即关闭 → 交换机侧呼叫失败，进程不无界增长 |
| `SessionTimeout` | handler 卡死时强制释放会话，避免占死容量 |
| `ReadTimeout` | 约束握手阶段，防止空连接堆积 |

## 兼容性

- 现有 `esl` 包**零改动**；`inbound` 是新增包；
- 无新增第三方依赖；
- Go 1.23+。

## 验证

| 项目 | 结果 |
|---|---|
| 单元测试 | 21 个（含真实 9KB `connect` 帧作为 fixture） |
| 覆盖率 | 86%（`inbound` 包） |
| 真机端到端 | `scripts/inbound-live.sh` 8 项断言全过 |
| 50 并发压测 | 50/50 完成、0 事件丢弃、goroutine 3→峰值 74→回落 5 |
| 背压（上限 5 发 20） | 接受 20、完成 5、拒绝 15、peak=5 |
| 回归 | v1.0.x 25 例 + v1.1.0 双节点 6 例全绿 |

## 真机踩到的三个坑（已修）

1. **协议是服务端先说话**：第一条命令必须是 `connect`，否则 FreeSWITCH 一直静默
   （我们前两轮实验就是漏了这一步）。
2. **事件头在正文里**：`text/event-plain` 的外层只有 `Content-Type`/`Content-Length`，
   真正的 `Event-Name` 等头在 body 且做了 percent 编码。
3. **`Hangup` 不能立刻关 socket**：否则收不到 `CHANNEL_HANGUP_COMPLETE`。

## 部署要点

```xml
<extension name="inbound_ivr">
  <condition field="destination_number" expression="^4000$">
    <action application="socket" data="10.0.0.9:8084 async full"/>
  </condition>
</extension>
```

- **必须用 dialplan 写法**；`originate ... &socket(...)` 会丢掉 `async`/`full`
  标志（首帧回报会变成 `static`/`single-channel`）；
- 监听地址要对 FreeSWITCH 可达，且**不要暴露公网**（该端口能控制通话）；
- 每通电话一条 TCP 连接：100 并发 = 100 个连接，按 fd 规划容量。

## 已知边界

- 不做 TLS（v1.3 候选）；
- 不做跨节点/跨进程会话迁移；
- 事件通道满时丢弃（应用侧需要完整事件流时把 `Events()` 读干净）。

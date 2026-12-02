# Roadmap

Aether follows semantic versioning. This file states what is planned and — more
importantly — what is deliberately out of scope for the current version.

## v1.0.0 — released 2026-12-01

Single FreeSWITCH node, connection-transparent pool, liveness/reconnect/
watchdog, split event plane, observability, full softphone test lab.

## v1.1.0 — Multi-node clusters (`esl.Cluster`)

**Motivation.** FreeSWITCH's `mod_sofia` clustering (shared ODBC, `distributed`,
`sofia recover`) solves registration/call recovery, but each FreeSWITCH process
is still an independent event-socket server. "Supporting a FreeSWITCH cluster"
on the client side therefore means: manage N connections, route calls, and fail
over between nodes.

**Planned API.**

```go
c, err := esl.NewCluster(ctx, esl.ClusterConfig{
    Nodes: []esl.Node{
        {Name: "fs-a", Addr: "10.0.0.11:8021", Password: pwd, Weight: 1},
        {Name: "fs-b", Addr: "10.0.0.12:8021", Password: pwd, Weight: 1},
    },
    Policy:   esl.LeastActive, // RoundRobin | LeastActive | HashKey | Priority
    Failover: true,
})

call, node, err := c.NewCall(ctx, esl.CallOptions{Key: tenantID})
```

**Routing policies.**

| Policy | Use |
|---|---|
| `RoundRobin` | Stateless blending across nodes |
| `LeastActive` | Default; pick the healthiest node by `CallsActive / Capacity` |
| `HashKey` | Pin a tenant/agent to one node so its state stays local |
| `Priority` | Active/passive HA; spill over only when the primary is down |

**Failover safety boundary.** Node failover is only allowed while the call has
not been placed:

| Stage | Retry on another node? | Why |
|---|---|---|
| `NewCall` finds no healthy node | Yes | Nothing was attempted |
| `create_uuid` fails | Yes | Idempotent pre-step, no call exists yet |
| `bgapi originate` returns a connection error | Careful | The command may have been delivered |
| `originate` returned a UUID | **Never** | Retrying would dial the destination twice |

This boundary will be enforced in the API and documented, because silent
double-dialing is worse than a failed call.

**Cross-node calls.** The recommended topology is a SIP trunk between
FreeSWITCH nodes: the A-leg always stays on the originating node, so its events
never leave that node. Cross-node event takeover (`Call.Attach(uuid)`) is only
needed for migration scenarios and is not planned for v1.1.

**Also planned for v1.1.**

- `Cluster.WaitReady(ctx)`, per-node stats, cluster-wide capacity.
- Sharded event connections per node when a single event connection saturates
  (roughly >500 CPS on one node).

## Later — Inbound (呼入) capability

> 状态：**未实现**，评估于 2026-12-01 / 2026-12-02。定向为后期方向，不阻塞 v1.0.0 / v1.1.0。

### 现状（v1.0.0 实测边界）

| 环节 | 现状 | 证据 |
|---|---|---|
| 察觉来电 | ❌ 无任何事件/回调 API | `Conn` 无 `Events()`/`OnEvent`；`eventLoop` 是 `transport.Events()` 的唯一消费者；未订阅 UUID 的事件只进 `later` 缓存供 `BindUUID` 补发 |
| 拿到 UUID 后接管 | ✅ 可用 | 真机：对一条**非 aether 创建**的通道 `BindUUID(uuid)` 后，`Answer`/`Hangup` 下发成功，事件正常到达 |
| 发现通道的唯一手段 | ⚠️ 轮询 `show channels as json` | 真机验证：只能靠轮询找到外部通道 UUID；延迟 ≥1 次轮询间隔，且通道可能秒级结束导致漏接 |
| ESL inbound server（dialplan `socket` 回连业务） | ❌ 完全没有 | 当前只实现 client，不做监听 |

结论：**外呼完整，呼入只能"控制"不能"发现"**。

### 两条技术路线（均已真机验证可行性）

FreeSWITCH 只有两种方式把呼入交给外部业务：

| | 谁发起连接 | 谁控制通话 | 连接数模型 |
|---|---|---|---|
| **A. 事件订阅 + UUID 控制** | 业务连 FS（现有 `Pool`） | `sendmsg <uuid>` | 多通共享少量连接 |
| **B. ESL inbound server（`socket` 应用）** | **FS 连业务** | 同一连接上下命令 | **一通一连接** |

#### B 路线真机实测（2026-12-02）

```
① 应用存在
   socket,Connect to a socket,<ip>[:<port>],mod_event_socket
② FreeSWITCH 主动连出
   [INFO] EXECUTE [depth=0] null/service socket(127.0.0.1:19999)
   [NOTICE] mod_event_socket.c:449 Trying host: 127.0.0.1:19999
   监听器: FreeSWITCH connected: 127.0.0.1:47826
③ 命令通道双向可用
   >>> send: answer / hangup
   <<< Content-Type: command/reply
```

两个已暴露的实现难点（B 方案的主要不确定性）：

- 初始 `channel-data` 头块行为与文档描述不完全一致，需按真机抓包对齐协议状态机；
- FS 连不上监听器时**等 10s 后 `Socket Error!`**，dialplan 必须有兜底，否则通话直接失败。

### 会不会污染现有 API？（关键设计约束）

**结论：不会——前提是"另立包"，而不是"往 Pool 上挂"。**

外呼与呼入在语义上是两种东西：

| | 外呼（`Pool`） | 呼入（socket app） |
|---|---|---|
| 连接方向 | 业务 → FS | FS → 业务 |
| 连接与通话关系 | 一对多（多路复用） | **一对一** |
| 生命周期 | 连接常驻，通话是子对象 | 连接随通话生灭 |
| 失败语义 | `ErrPoolFull` / `ErrUnavailable` | 接受失败 / 会话超时 / 对端断开 |

如果把监听器塞进 `Pool`，会污染这些地方：`PoolConfig` 多出一堆方向性配置、
`PoolStats` 混入两种连接、`NewCall` 语义分叉（"发起"还是"等待来电"）、`Ready` 含义模糊。

**推荐的结构：`inbound` 独立包 + 复用底层三件套。**

```
aether/
├── esl/           外呼（Pool / Conn / Call）——现有 API 完全不动
├── transport/     命令/回复与事件分帧（inbound 也能复用）
└── inbound/       新增：Server / Session / InboundCall
```

复用点（现有代码只需做一次小重构）：

| 复用对象 | 现状 | 需要的改动 |
|---|---|---|
| 命令/回复分帧、事件解析 | `transport.TCPTransport` | 抽一个 `session` 级读写器，供 inbound 复用 |
| `Call` 的控制方法 | `call.conn.sendCommand` 等 5 处 + `subscribe` + `removeCall` | 把 `*Conn` 抽成 3 方法接口（`sendCommand` / `subscribe` / `removeCall`），`*inboundSession` 也实现它 |
| 事件路由（UUID → Call） | `Conn.eventLoop` + `subscribers` | 抽成 `router` 类型，两边共用 |

估算：接口抽取 ~150 行改动，`inbound` 包 ~300 行。

### 需要再建一套池化 API 吗？

**不需要，而且不应该。**

`Pool` 存在的理由是**多路复用**：一条 ESL 连接上能承载几十通外呼，所以要用少量连接摊薄成本、做容量与健康管理。

呼入的 `socket` 模式是 **FS 每通电话开一条连接**，没有可复用的连接池：

- 池化在这里没有意义（连接与通话 1:1，用完即关）；
- 真正需要的是**服务端能力**：accept 并发上限、每会话超时、优雅关停、TLS 可选。

所以呼入的正确抽象是 `Server`（并发与生命周期管理），不是 `Pool`：

```go
srv, _ := inbound.NewServer(inbound.Config{
    Addr:           ":8084",           // dialplan: socket 1.2.3.4:8084 async full
    MaxSessions:    2000,              // 并发上限（背压：拒绝时 FS 侧通话失败）
    SessionTimeout: 10 * time.Minute,  // 兜底：业务卡住不留悬停通话
    TLS:            nil,
})
srv.OnCall(func(ctx context.Context, c *inbound.Call) {   // 每通来电一个回调
    _ = c.Answer(ctx)
    _ = c.Playback(ctx, "ivr/welcome.wav")
    dtmf, _ := c.WaitForDTMF(ctx, 5*time.Second)
    _ = c.Bridge(ctx, "sofia/gateway/queue/"+dtmf)
})
```

容量上要有心理准备：**100 并发呼入 = 100 条 TCP 连接**（外呼 240 通只要 4 条），
fd 数、ACL、端口规划都要按这个量级准备。

### 三条路线对比与推荐

| | A. 事件 tap | B. inbound server | C. 混合 |
|---|---|---|---|
| 能力 | 来电发现 + 接管（需 dialplan `park`） | 从接通瞬间全权控制，可做 IVR/按键 | 监控用 A、IVR 用 B |
| 工作量 | ~100 行（不改架构） | ~300 行 + 接口抽取 ~150 行 | ~400 行 |
| 风险 | 低（tap 需缓冲 + 丢弃计数） | 中高（协议对齐、业务卡住会悬停通话） | 中 |
| 连接模型 | 复用现有 `Pool` | 独立 `Server` | 两套 |

**推荐：先 A 后 B。** 来电弹屏、坐席分配、接起、转接这些诉求 A 就够了；
只有需要「按键采集 / 语音导航 / 接通前放音」时才需要 B。

### 验收标准（实现时按此验收）

- A：来电事件从 `CHANNEL_CREATE` 到业务回调 ≤ 100ms；tap 消费者阻塞 5s 不影响其余呼叫路由（`TapDropped > 0` 且主流程正常）。
- B：baresip 真实呼入 → 业务接起 → 放音 → 挂断，全链路 0 人工干预；业务进程卡死时 `SessionTimeout` 能释放通话。

### 与"外呼"的关系

**外呼在 v1.0.0 已完整**（`Originate` 同步/异步、变量、主叫号、`bridge`、录音、DTMF，
真机 24 用例 + 200 CPS 零失败），**不需要排期**。外呼侧剩余的都是业务层能力
（pacing、重拨策略、主叫池），归应用侧。

## v1.2.0 — operational polish

- Prometheus/OpenTelemetry exporter package (`esl/metrics`) for `PoolStats`.
- Call-level retry helpers that respect the failover safety boundary above.
- Optional state reconciliation helper after reconnect
  (`show channels as json` → diff against local state).

## Out of scope (by design)

- ~~Answering inbound calls via ESL inbound socket~~ — 调整为后期方向，见上文
  "Later — Inbound (呼入) capability"（事件旁路 + InboundCall 先落地，
  ESL inbound server 作为可选项）。
- **Bundled SIP stack** — FreeSWITCH owns SIP; use the softphone lab only for
  testing.
- **Automatic media quality monitoring** (jitter, packet loss) — belongs to
  FreeSWITCH/RTCP, not to the ESL client.
- **A SIP registrar / proxy** — not what this library is for.

## How items get prioritised

1. Correctness and safety of an existing call (no double dial, no lost events).
2. Long-run stability (leaks, watchdog, capacity).
3. Scale (event fan-out, cluster routing).
4. Convenience APIs.

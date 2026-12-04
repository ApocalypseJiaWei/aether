# Roadmap

Aether follows semantic versioning. This file states what is planned and — more
importantly — what is deliberately out of scope for the current version.

## v1.0.0 — released 2026-12-01

Single FreeSWITCH node, connection-transparent pool, liveness/reconnect/
watchdog, split event plane, observability, full softphone test lab.

## v1.1.0 — Multi-node clusters (`esl.Cluster`)

> **已发布（v1.1.0，分支已合并并删除）**：[设计文档](design/cluster-v1.1.md) ·
> [API 复核报告](../reports/cluster-api-review-v1.1.0.md) ·
> [发布说明](release-notes-v1.1.0.md)。

**Motivation.** FreeSWITCH's `mod_sofia` clustering (shared ODBC, `distributed`,
`sofia recover`) solves registration/call recovery, but each FreeSWITCH process
is still an independent event-socket server. "Supporting a FreeSWITCH cluster"
on the client side therefore means: manage N connections, route calls, and fail
over between nodes.

**API（摘要，完整见设计文档）.**

```go
c, err := esl.NewCluster(ctx, esl.ClusterConfig{
    Nodes: []esl.Node{
        {Name: "fs-a", Addr: "10.0.0.11:8021", Password: pwd},
        {Name: "fs-b", Addr: "10.0.0.12:8021", Password: pwd},
    },
    Policy: esl.LeastActive,
})

call, node, err := c.NewCall(ctx, esl.WithKey(tenantID))
```

**Routing policies.**

| Policy | Use |
|---|---|
| `RoundRobin` | 默认；可预测，便于排障 |
| `LeastActive` | 按水位 `CallsActive / Capacity` 选最闲节点 |
| `HashKey` | 把租户/坐席固定到同一节点（节点集合变化会重映射） |
| `Priority` | 按声明顺序主备 |

**Failover safety boundary.**

| Situation | Behaviour |
|---|---|
| NewCall 失败（池满/不可用） | 换下一个节点（命令未发出，安全） |
| Originate 连接类错误（写失败/断链） | 判定命令未到达，换节点（安全） |
| Originate 业务错误（`-ERR`/`-USAGE`） | 不切换，原样返回 |
| **Originate 回应丢失（超时）** | **不重试**，返回 `ErrCallUncertain` 并计数——宁可失败也不双呼 |
| 已拿到 UUID | 绑定该节点，**永不切换** |
| `WithNode` 指定节点不可用 | 直接 `ErrUnavailable`，不切换 |

**观测.** `ClusterStats{Nodes, ReadyNodes, CallsActive, Capacity, Placements, Failovers, UncertainCalls}`；
`UncertainCalls > 0` 应告警。

**测试.** 单测（策略为纯函数，表驱动 + 假 Pool）+ 双 FS 真机
（分流均匀、水位、主备、节点宕机切换、恢复回切、全宕 `ErrUnavailable`、
**不双呼验证**、事件归属、30 分钟长稳）。

## Later — Inbound (呼入) capability

> 状态：**已实现并发布（v1.2.0）**。协议见 [P0 报告](../reports/inbound-p0-capture-2026-12-03.md)，
> 发布说明见 [release-notes-v1.2.0.md](release-notes-v1.2.0.md)。
> 关键点：outbound socket 是**服务端先说话**，第一条必须是 `connect`；
> FS 回一个 `CHANNEL_DATA` 帧（含 UUID/主被叫/context/全部通道变量）。
> P1 已实现 `inbound` 包并在真机验证：接起 + 挂断全链路通过。
> 已实现：`inbound` 包（Server/Call/Frame），协议 codec、事件流、
> 背压与超时兜底；真机脚本 `scripts/inbound-live.sh`（8 项断言）与
> `scripts/inbound-load.sh`（50 并发 / 背压）。
>
> 评估于 2026-12-01 / 2026-12-02。
> 定位：**由 aether 提供呼入服务端（不是业务自己写监听器）**，排在 v1.1 Cluster 之后。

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

所以呼入的正确抽象是 `Server`（并发与生命周期管理），不是 `Pool`。

### Inbound server（由 aether 提供，不是业务实现）

> 定位：**协议、连接、会话、超时、限流、控制方法全部由库提供**；
> 业务只写一个 handler，不碰 TCP、不碰 ESL 帧。

### 业务侧的使用形态（最终目标）

```go
srv, _ := inbound.NewServer(inbound.Config{
    Addr:           ":8084",          // dialplan: <action application="socket" data="10.0.0.9:8084 async full"/>
    MaxSessions:    2000,             // 并发上限（背压：超限直接拒，FS 侧通话失败）
    SessionTimeout: 10 * time.Minute, // 兜底：业务卡死也不留悬停通话
    Handler: func(ctx context.Context, c *inbound.Call) {
        _ = c.Subscribe(ctx)                    // 订阅事件（含 DTMF）
        _ = c.Answer(ctx)                       // 接起
        _ = c.Playback(ctx, "ivr/welcome.wav")
        _ = c.Bridge(ctx, "sofia/gateway/queue/100")
    },
})

_ = srv.Serve(ctx) // 阻塞；Shutdown 支持优雅关停
```

> 上面是**已实现**的形态（v1.2.0 起）。以下能力仍在候选列表，文档里不作既成事实：
> 按键收集便捷方法（`ReadDigits`）、按 CIDR 白名单限制来源（`AllowedCIDRs`）、
> 事件回放。需要时在后续版本中评估，当前可用 `Events()` + `Execute` 自行组合。

业务不实现监听、不解析帧、不管理连接——与 `Pool` 的"连接对业务不可见"是同一个设计原则。

### 库内结构（与 `esl` 并列，不污染外呼 API）

```
aether/
├── esl/          外呼：Pool / Conn / Call —— 公开 API 不变
├── transport/    分帧与解析原语（两边共用）
├── internal/     共享控制层：sendmsg 构造、UUID 路由、超时策略
└── inbound/      新增：Server / Session / Call
```

复用与改动：

| 复用对象 | 处理方式 | 对外 API 影响 |
|---|---|---|
| `transport` 的 MIME 头解析、`RawResponse` | 直接复用 | 无 |
| 命令/回复与事件分帧 | 抽到 `internal/` 共用 | 无 |
| `Call` 的 Answer/Bridge/Playback/Record/Hangup | 抽成 `internal/` 的 `callControl` 函数，`esl.Call` 与 `inbound.Call` 都调用 | 无（仅内部重构） |
| 事件路由（UUID → Call） | 抽成 `internal/router` | 无 |

**关键点：`esl` 包的公开 API 一行不改**，接口抽取全在 `internal/` 里完成。

### 协议实现清单（这是真正的活）

| # | 内容 | 状态 |
|---|---|---|
| 1 | accept + 源地址校验（CIDR 白名单） | 待实现 |
| 2 | **初始 `channel-data` 头块解析**（拿到 UUID/ANI/DNIS/全部通道变量） | ⚠️ **未完全对齐**，见下 |
| 3 | 命令/回复循环（`cmd\n\n` → `Content-Type: command/reply`） | 已验证可下发并收到回复 |
| 4 | 事件流（`event plain ...` 后同连接推事件） | 待实现 |
| 5 | 生命周期：对端断开 / 本端挂断 / 超时 | 待实现 |
| 6 | 并发上限、优雅关停、指标（会话数/拒绝数/时长） | 待实现 |
| 7 | TLS（可选）、Logger | 待实现 |

**最大的未知点**：第 2 项。2026-12-02 的真机实验里，FS 成功连出并能响应命令，
但初始头块没有按文档预期立即出现（连接后 3s 内未读到数据，发送 `hangup` 后才收到
`Content-Type: command/reply`）。实现第一步必须做一个**字节级抓包夹具**把这段协议钉死，
再写 codec——不要凭文档猜。

### 工作量重估

| 阶段 | 内容 | 预估 |
|---|---|---|
| P0 | 抓包夹具 + 协议 codec（头块/命令/回复/事件） | 200~300 行 |
| P1 | Server / Session / 生命周期 / 限流 / 超时 | 200~300 行 |
| P2 | `inbound.Call` 控制方法 + `internal` 抽取重构 | 150~200 行 |
| P3 | 真机测试（baresip 呼入 → 接起 → 按键 → 桥接 → 挂断） | 200~300 行 |
| 合计 | | **约 750~1100 行**（含测试） |

比我上一版估的 300 行高，原因：上一版只算了会话管理，没算协议 codec 与共享层重构。

### 风险与对策

| 风险 | 影响 | 对策 |
|---|---|---|
| 初始头块协议未对齐 | 可能返工 | 先做抓包夹具（P0），协议钉死再写服务端 |
| FS 连不上监听器 → 10s 后 `Socket Error` | 整通电话失败 | dialplan 必须有 fallback（voicemail / 排队音）；服务端要做健康检查 |
| 一通一连接 | 100 并发 = 100 fd | 容量按 fd 规划；`MaxSessions` 做背压 |
| 业务 handler 阻塞 | 通话悬停、连接堆积 | 每会话独立 goroutine + `SessionTimeout` 强制挂断 |
| 监听端口能控制通话 | 安全风险 | 默认只绑内网 + `AllowedCIDRs` + 不提供公网默认配置 |
| 与现有 Pool 是两套连接 | 监控/容量割裂 | `inbound.Stats()` 独立上报，文档明确两套容量算法 |

### 方案定位更新（相对上一版评估）

上一版建议"先做事件 tap（A），有 IVR 需求再做 socket server（B）"。
既然要求**由库提供呼入服务端**，排序变为：

| | 变化 |
|---|---|
| **B（socket server）** | 从"后期可选"升为 **v1.1+ 的主交付**，由 aether 实现 |
| A（事件 tap） | 降为**可选旁路**：只有"需要在不受控的呼入上做监控"或"dialplan 不能改"时才需要；socket server 落地后，业务侧的呼入需求它就能覆盖 |

### 验收标准

- baresip 真实呼入 → `srv.Handler` 收到 `Call`（含 UUID/ANI/DNIS）→ 接起 → 放音 → 收按键 → 桥接 → 挂断，全链路 0 人工干预。
- 业务 handler 阻塞 30s 时，`SessionTimeout` 能释放该通话，且其余会话不受影响。
- `MaxSessions` 打满时新会话被拒（有计数器），不拖垮进程。
- 断开监听器后，dialplan fallback 生效（通话不挂死在 10s 超时）。

### 与"外呼"的关系

**外呼在 v1.0.0 已完整**（`Originate` 同步/异步、变量、主叫号、`bridge`、录音、DTMF，
真机 24 用例 + 200 CPS 零失败），**不需要排期**。外呼侧剩余的都是业务层能力
（pacing、重拨策略、主叫池），归应用侧。

## 已发布补丁与次要版本（v1.2.1 起）

| 版本 | 日期 | 内容 | 文档 |
|---|---|---|---|
| v1.2.1 | 2026-12-03 | inbound 加固：错误上下文、合成并发测试、长稳脚本 | [release notes](release-notes-v1.2.1.md) |
| v1.3.0 | 2026-12-03 | TLS 监听（`Config.TLS`）+ `Server.Metrics()` | [release notes](release-notes-v1.3.0.md) · [设计](design/inbound-v1.3.0.md) |
| v1.3.1 | 2026-12-04 | 事件两级队列：高负载下不丢 DTMF/挂断 | [release notes](release-notes-v1.3.1.md) |

## 按需能力（不排期）

以下不做，除非出现真实需求。理由见 [RELEASE-PLAN §三](RELEASE-PLAN.md)。

| 能力 | 为什么先不做 |
|---|---|
| `Priority` 组内按权重 | 主备语义下加权自相矛盾；要分流应该用 `RoundRobin` / `LeastActive`（已支持权重） |
| 运行时改事件订阅 | 事件集合是"消费什么"的静态决策；改订阅需重连观察连接，收益低 |
| `Reconcile` 外部呼入记账 | `Cluster.Events()` 已能看到非本进程发起的通话（实测：交换机侧 originate 的通话在事件流里出现，虽不在 `CallsOn` 账上） |
| `HashKey` 一致性哈希 | 只在"节点集合频繁变动且不能接受 key 重映射"时才需要 |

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

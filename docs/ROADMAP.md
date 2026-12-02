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

> 状态：**未实现**，评估于 2026-12-01。定向为后期方向，不阻塞 v1.0.0 / v1.1.0 上线。

### 现状（v1.0.0 实测边界）

| 环节 | 现状 | 证据 |
|---|---|---|
| 察觉来电 | ❌ 无任何事件/回调 API | `Conn` 无 `Events()`/`OnEvent`；`eventLoop` 是 `transport.Events()` 的唯一消费者；未订阅 UUID 的事件只进 `later` 缓存供 `BindUUID` 补发 |
| 拿到 UUID 后接管 | ✅ 可用 | 真机：对一条**非 aether 创建**的通道 `BindUUID(uuid)` 后，`Answer`/`Hangup` 下发成功，事件正常到达 |
| 发现通道的唯一手段 | ⚠️ 轮询 `show channels as json` | 真机验证：只能靠轮询找到外部通道 UUID；延迟 ≥1 次轮询间隔，且通道可能秒级结束导致漏接 |
| ESL inbound server（dialplan `socket` 回连业务） | ❌ 完全没有 | 当前只实现 client，不做监听 |

结论：**外呼完整，呼入只能"控制"不能"发现"**。来电弹屏、IVR 接管、坐席分配这类
典型呼入场景在 v1.0.0 上做不了（只能上轮询 workaround，不建议生产）。

### 计划交付（按价值排序）

| # | 能力 | 说明 | 预估 |
|---|---|---|---|
| 1 | **事件旁路（tap）** | `Pool.OnChannel(handler)` 或 `Conn.Events()`：投递未绑定 Call 的 `CHANNEL_CREATE` 等事件；支持按 `call-direction` 过滤出 `inbound` | ~100 行 + 测试 |
| 2 | **呼入通道对象** | `InboundCall`（UUID / ANI / DNIS / destination / context）+ `Answer`/`Bridge`/`Hangup`/`Playback`，复用现有 `Call` 的控制方法 | ~200 行 |
| 3 | **ESL inbound server**（可选） | 监听 dialplan `socket` 应用回连，用于 IVR 接管；与现有 client 架构并列 | ~300 行 |

### 设计要点与风险

- **事件旁路的背压**：tap 消费者慢会拖慢事件循环（进而拖慢所有 Call 的路由）。
  必须带缓冲 + 明确的丢弃策略（例如环形缓冲 1024，丢最旧并计数 `TapDropped`）。
- **不要把 tap 做成第二消费者**：`eventLoop` 仍是唯一读取 `transport.Events()` 的地方，
  tap 只是它在派发时额外投递一份，避免破坏现有的 UUID 路由与竞态缓存。
- **来电去重**：B 腿事件也会带 `Caller-Unique-ID`，需要按 `Unique-ID` 去重，只上报主叫腿。
- **权限**：呼入控制依赖 FreeSWITCH 侧 dialplan（`park` / `socket`），需要在文档里给出参考配置。

### 验收标准

- 来电事件从 `CHANNEL_CREATE` 到业务回调 ≤ 100ms（真实软电话呼叫验证）。
- tap 消费者阻塞 5s 时，其余呼叫的事件路由不受影响（`TapDropped > 0` 且主流程正常）。
- 用 baresip 呼入发起真实通话 → 自动接起 → 挂断，全链路 0 人工干预。

### 与"外呼"的关系

**外呼在 v1.0.0 已完整**（`Originate` 同步/异步、变量、主叫号、`bridge`、录音、DTMF，
真机 24 用例 + 200 CPS 零失败），**不需要排期**。

外呼侧剩下的都是**业务层能力**，不属于本库职责，若要做建议放在应用侧：
预测式外呼的节奏控制（`pacing`）、失败重拨策略、主叫号码池轮换、呼叫结果分类。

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

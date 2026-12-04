# Aether

**A connection-transparent Go client for FreeSWITCH's Event Socket Library.**
You write call logic; Aether owns the connection.

[![Go Reference](https://pkg.go.dev/badge/github.com/ApocalypseJiaWei/aether.svg)](https://pkg.go.dev/github.com/ApocalypseJiaWei/aether)
[![Go Report Card](https://goreportcard.com/badge/github.com/ApocalypseJiaWei/aether)](https://goreportcard.com/report/github.com/ApocalypseJiaWei/aether)
[![CI](https://github.com/ApocalypseJiaWei/aether/actions/workflows/ci.yml/badge.svg)](https://github.com/ApocalypseJiaWei/aether/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Go Version](https://img.shields.io/github/go-mod/go-version/ApocalypseJiaWei/aether)](go.mod)

---

## 版本与 FreeSWITCH 适配表

只列出**已实测适配**的组合（未实测的组合不出现在表中，请用表格下方命令自检后再上线）：

| Aether 版本 | FreeSWITCH 版本 | Go | 已验证范围 |
|---|---|---|---|
| **v1.4.0**（最新） | **1.11.4** | 1.23 – 1.25 | 集群级事件流（双节点实测）+ 在途通话记账 + 节点权重 + WaitDrained；含 9/9 协议自检与 6/6 集群用例 |
| v1.3.3 | **1.11.4** | 1.23 – 1.25 | 双节点 HA 环境实测：协议自检 9/9 + 集群 6/6（含不双呼）；排水语义修正 |
| v1.3.2 | **1.11.4** | 1.23 – 1.25 | 双节点 HA 环境实测：协议自检 9/9 + 集群 6/6（含不双呼） |
| v1.3.2 | **1.11.1** | 1.23 – 1.25 | 滚动升级（Drain/NodesInfo/WithMinFSVersion）+ 新构建体检脚本 + esl 线级断言（esl 81.0% / inbound 91.5%） |
| v1.3.1 | **1.11.1** | 1.23 – 1.25 | Inbound 事件优先级 + 真机 8 项 + TLS 真机 + 1000 合成并发 + 30 分钟长稳 + 双节点 Cluster 6 例 + v1.0.x 25 例回归 |
| v1.3.0 | **1.11.1** | 1.23 – 1.25 | Inbound TLS 真机（含负向）+ 明文回归 + 1000 合成并发 + 30 分钟长稳 + 双节点 Cluster 6 例 + v1.0.x 25 例回归 |
| v1.2.1 | **1.11.1** | 1.23 – 1.25 | Inbound 真机 8 项 + 200 真实并发/1000 合成并发 + 30 分钟长稳 + 双节点 Cluster 6 例 + v1.0.x 25 例回归 |
| v1.2.0 | **1.11.1** | 1.23 – 1.25 | Inbound 真机 8 项 + 50 并发压测 + 双节点 Cluster 6 例 + v1.0.x 25 例回归 + 兼容性自检 9/9 |
| v1.1.0 | **1.11.1** | 1.23 – 1.25 | 双节点 Cluster 6 例（含不双呼）+ v1.0.x 单池 25 例回归 + 兼容性自检 9/9 |
| v1.0.1 | **1.11.1** | 1.23 – 1.25 | 25 个真机用例（含通话/桥接/录音/DTMF/拒接/断链恢复）+ 兼容性自检 9/9 |
| v1.0.0 | 1.11.1 | 1.23 – 1.25 | 24 个真机用例 + 兼容性自检 9/9 |

在你自己的交换机上复验（一条命令）：

```bash
FS_ADDR=10.0.0.11:8021 FS_PASSWORD=<pw> \
  go test ./esl/ -run TestFSCompatibility -v
```

版本差异处理与升级流程：[docs/COMPATIBILITY.md](docs/COMPATIBILITY.md)。

## Why Aether

Most ESL clients give you one TCP connection and make *you* responsible for it:
reconnecting, re-subscribing, deduplicating, and noticing that FreeSWITCH is
frozen while the socket looks perfectly healthy.

Aether takes the opposite position. A pool of connections carries many calls,
events are routed to the right call by UUID, and the connection is treated as an
implementation detail:

```go
pool, _ := esl.NewPool(ctx, esl.PoolConfig{Addr: addr, Password: pwd, Size: 30})

call, err := pool.NewCall(ctx)          // waits for a healthy connection
if err != nil { /* ErrPoolFull | ErrUnavailable | ... */ }

err = call.Originate(ctx, esl.OriginateRequest{
    Destination:    "sofia/gateway/gw1/13800138000",
    App:            "park",
    CallerID:       "01012345678",
    AsyncOriginate: true,
})

for ev := range call.Events() {         // only this call's events
    switch ev.Name() {
    case "CHANNEL_ANSWER":
        _ = call.Bridge(ctx, "sofia/gateway/gw2/13900139000")
    case "CHANNEL_HANGUP_COMPLETE":
        info, _ := call.WaitForHangup(ctx)
        log.Printf("hangup: %s after %ds", info.Cause, info.Duration)
    }
}
```

Nothing in that snippet handles reconnects, subscriptions, heartbeats or
backoff — because none of those are call logic.

## What sets it apart

| | Typical ESL client | Aether |
|---|---|---|
| Connections | one per call | one pool, many calls per connection |
| FreeSWITCH freeze | undetected forever | heartbeat probe forces a reconnect |
| Reconnect | you re-subscribe, re-filter | subscriptions **and filters** replayed |
| Dead connection | handed to your call | `NewCall` waits for a healthy one |
| Long-run memory | leaks with every call UUID | race cache bounded by TTL + size |
| Event volume at scale | every event × every connection | one event plane: 113.9 → 4.1 events/call |
| Stuck connection | restart the process | watchdog replaces the slot |

## Install

```bash
go get github.com/ApocalypseJiaWei/aether@v1.0.0
```

Go 1.23 or newer. No dependencies outside the standard library.

## Quick start

```go
package main

import (
    "context"
    "log"
    "time"

    "github.com/ApocalypseJiaWei/aether/esl"
)

func main() {
    ctx := context.Background()

    pool, err := esl.NewPool(ctx, esl.PoolConfig{
        Addr:            "127.0.0.1:8021",
        Password:        "ClueCon",
        Size:            4,  // command connections
        MaxCallsPerConn: 60, // capacity = 4 × 60 = 240 concurrent calls
        AcquireTimeout:  5 * time.Second,
        EventSize:       1, // one dedicated event connection
    })
    if err != nil {
        log.Fatal(err) // only invalid config / cancelled ctx
    }
    defer pool.Close()

    if err := pool.WaitReady(ctx); err != nil {
        log.Fatal(err)
    }

    call, err := pool.NewCall(ctx)
    if err != nil {
        log.Fatal(err)
    }
    defer call.Close()

    if err := call.Originate(ctx, esl.OriginateRequest{
        Destination:    "sofia/gateway/gw1/1000",
        App:            "park",
        AsyncOriginate: true,
    }); err != nil {
        log.Fatal(err)
    }

    if err := call.WaitForAnswer(ctx); err != nil {
        log.Fatal(err)
    }
    _ = call.Playback(ctx, "ivr/ivr-welcome_to_freeswitch.wav")
    _ = call.Hangup(ctx, "NORMAL_CLEARING")
}
```

## Multi-node clusters

`esl.Cluster` places calls across several FreeSWITCH nodes. Every node is an
ordinary `Pool`, so connection transparency works per node unchanged.

```go
c, err := esl.NewCluster(ctx, esl.ClusterConfig{
    Nodes: []esl.Node{
        {Name: "fs-a", Addr: "10.0.0.11:8021", Password: pwd, Routes: []string{"trunk-a", "trunk-b"}},
        {Name: "fs-b", Addr: "10.0.0.12:8021", Password: pwd, Routes: []string{"trunk-b"}},
    },
    Policy: esl.LeastActive,
    // 号段 → 路由：运维配置，业务代码里不出现中继名
    RouteRules: []esl.RouteRule{
        {Prefix: "138", Route: "trunk-a"},
        {Prefix: "139", Route: "trunk-b"},
    },
})

// 业务只给号码：路由、节点、健康全部由库决定
call, node, err := c.Originate(ctx, esl.OriginateRequest{
    Destination: "13800138000",
    App:         "park",
})
```

Node switches only happen when the previous attempt provably did not reach
FreeSWITCH. If an originate's reply is lost, the call is *unknown*: the call
returns `ErrCallUncertain` and is never retried, because a retry could dial the
customer twice.

## Inbound calls

The dialplan `socket` application makes FreeSWITCH dial **out** to your process,
one connection per call, already bound to the channel. You write a handler and
never touch UUIDs or polling.

```go
srv, _ := inbound.NewServer(inbound.Config{
    Addr:           ":8084",
    MaxSessions:    2000,
    SessionTimeout: 10 * time.Minute,
    Handler: func(ctx context.Context, c *inbound.Call) {
        log.Printf("inbound from=%s to=%s ctx=%s", c.CallerID(), c.Destination(), c.Context())

        _ = c.Subscribe(ctx)          // stream this channel's events
        _ = c.Answer(ctx)
        _ = c.Playback(ctx, "ivr/welcome.wav")
        _ = c.Bridge(ctx, "sofia/gateway/queue/100")
    },
})
_ = srv.Serve(ctx)
```

```xml
<!-- dialplan/default/00_inbound.xml -->
<extension name="inbound_ivr">
  <condition field="destination_number" expression="^4000$">
    <action application="socket" data="10.0.0.9:8084 async full"/>
  </condition>
</extension>
```

### TLS

The listener can terminate TLS itself:

```go
srv, _ := inbound.NewServer(inbound.Config{
    Addr: ":8443",
    TLS:  &tls.Config{Certificates: []tls.Certificate{cert}}, // never loaded from disk by the library
    TLSHandshakeTimeout: 10 * time.Second,
    Handler: handler,
})
```

**Know where the encryption boundary is.** FreeSWITCH's `socket` application
speaks plain TCP only, so in practice a TLS terminator sits in front and *it*
talks TLS to aether:

```
FS ──plaintext──> stunnel ──TLS──> aether inbound
```

Two valid setups:

| Topology | Config |
|---|---|
| stunnel terminates TLS (most common) | `TLS: nil`, listen on `127.0.0.1:18084`; stunnel listens publicly and proxies with TLS |
| aether terminates TLS | `TLS: &tls.Config{...}`; something must convert FreeSWITCH's plaintext into TLS |

A plaintext client hitting a TLS listener is rejected and counted in
`Stats().TLSFailures`.

### Events

`c.Subscribe(ctx)` streams the channel's events. The queue is **two-class**:
DTMF, answer, bridge and hangup events are protected, so a burst of chatter
cannot evict a digit or a hangup:

| Class | Budget | On overflow |
|---|---|---|
| critical (`DTMF`, `CHANNEL_ANSWER`, `CHANNEL_BRIDGE`, `CHANNEL_HANGUP`, `CHANNEL_HANGUP_COMPLETE`) | 256 | drop oldest critical, counted in `DroppedCritical()` |
| everything else | 64 | drop oldest, counted in `Dropped()` |

`Config.CriticalEvents` adds your own event names to the critical set. Both
counters should be zero in a healthy deployment; `DroppedCritical() > 0` means
the handler stopped reading for a long time.

### Metrics

```go
m := srv.Metrics() // Active, Accepted, Completed, Rejected, Handshake, DroppedEvt, TLSFailures
```

Pure values, no exporter dependency — bridge it to Prometheus/OpenTelemetry
yourself. Two worth alerting on: `Rejected` rising (FreeSWITCH is being
back-pressured) and `TLSFailures` rising (someone is hitting the TLS port with
plaintext, or a proxy is misconfigured).

### Capacity

Inbound is **one TCP connection per call**, so size it by file descriptors, not
by a pool:

```
peak connections ≈ inbound CPS × call duration × 1.2 (headroom)
aether fds      ≈ peak connections + ~10
```

A 50 CPS inbound load with 60 s calls peaks at ~3600 simultaneous sockets. Set
`MaxSessions` just below the fd limit (or the limit you want to defend), keep
`SessionTimeout` finite, and watch `Stats().Rejected` — a rising reject count
means FreeSWITCH is being turned away, which is the intended back-pressure.

Measured on one container (FreeSWITCH 1.11.1, synthetic protocol clients):
1000 concurrent sessions accepted and completed in 103 ms, goroutines back to
baseline. Real call concurrency is bounded by FreeSWITCH's dial rate, not by the
server.

Notes from the lab that matter in production:

- Use the **dialplan** form. The `&socket(...)` originate syntax silently drops
  the `async`/`full` flags (the first frame then reports
  `Socket-Mode: static` / `Control: single-channel`).
- `Hangup` does not close the socket, so `CHANNEL_HANGUP_COMPLETE` still
  arrives; FreeSWITCH closes when it is done.
- `MaxSessions` is背压: excess connections are closed so FreeSWITCH fails the
  call rather than the process growing without bound.

### Cluster-wide events and in-flight accounting

```go
cluster, _ := esl.NewCluster(ctx, esl.ClusterConfig{
    Nodes: []esl.Node{
        {Name: "fs1", Addr: "10.0.0.11:8021", Password: pwd, Weight: 3},
        {Name: "fs2", Addr: "10.0.0.12:8021", Password: pwd, Weight: 1},
    },
    Events: []string{"CHANNEL_CREATE", "CHANNEL_ANSWER", "DTMF", "CHANNEL_HANGUP_COMPLETE"},
    OnNodeDown: func(node string, lost []string) {
        // 这通电话随交换机一起没了，逐条写失败记录
    },
})

for ev := range cluster.Events() {          // 每帧带来源节点
    log.Printf("node=%s event=%s", ev.Node, ev.Event.Name())
}

cluster.CallsOn("fs1")      // 该节点上我发起的在途 UUID
cluster.WaitDrained(ctx, "fs1")  // 维护窗口：等存量归零
```

`Cluster.Events()` is isolated from `Call.Events()`: a slow consumer of the
aggregate stream loses events from *that* stream (DTMF and hangup are protected)
and never delays a call. The stream costs one extra connection per node and
nothing when `Events` is empty.

`Node.Weight` biases `RoundRobin` (smooth weighted) and `LeastActive`; equal
weights keep the previous placement sequence exactly. `Priority` and `HashKey`
ignore it.

### Rolling upgrades

A cluster can run mixed FreeSWITCH versions while you upgrade node by node:

```go
cluster.Drain("fs-a", true)                 // stop placing calls there
// upgrade the switch, wait for it to be healthy again
for _, n := range cluster.NodesInfo() {      // FSVersion/Ready/Draining/Active
    if n.Name == "fs-a" && n.FSVersion >= "1.12" { cluster.Drain("fs-a", false) }
}

// calls that need new behaviour can be pinned to upgraded nodes meanwhile
call, node, err := cluster.Originate(ctx, req, esl.WithMinFSVersion("1.12"))
```

`WithMinFSVersion` excludes nodes whose version could not be probed, and returns
`ErrVersionUnavailable` rather than silently landing on an old build.

Draining is not a fault: `Ready()` means "can accept a call" (false when every
node is drained), `Healthy()` means "at least one switch is alive", and a
fully-drained cluster returns `ErrAllNodesDraining` instead of pretending the
nodes are down.

Before upgrading a switch, run the compatibility harness against it:

```bash
FS_CONTAINER=your-new-fs scripts/fs-compat.sh
```

It probes the version, runs the 9 protocol checks and the 8 inbound assertions,
then tells you whether the build is usable.

## Concepts

| Type | Meaning |
|---|---|
| `Pool` | N TCP connections, round-robin, capacity = `Size × MaxCallsPerConn` |
| `Conn` | one ESL connection; owns event routing, filters, reconnect |
| `Call` | one logical call; owns its own event channel, bound by UUID |
| `Event` | parsed ESL event with case-insensitive header access (`ev.Get`) |

Events are dispatched by `Unique-ID` → `Caller-Unique-ID` → `Job-UUID`, so the
B-leg of a bridged call still lands on the right `Call`. Events that arrive
before a subscription exists are kept in a **bounded** race cache and replayed.

## Configuration

`PoolConfig` — the fields that matter operationally:

| Field | Default | Notes |
|---|---|---|
| `Size` | 4 | command connections |
| `MaxCallsPerConn` | 50 | per-connection concurrency cap |
| `EventSize` | 0 | dedicated event connections; `1` recommended under load |
| `Events` | all | whitelist of event names; narrow it at scale |
| `AcquireTimeout` | 0 (block) | bound `NewCall`; `ErrPoolFull` / `ErrUnavailable` on expiry |
| `CommandTimeout` | 15s | default deadline for commands without one |
| `ConnectTimeout` | 5s | dial + ESL handshake budget |
| `WatchdogUnhealthy` | 2m | replace a slot unusable for this long (`0` disables) |
| `WatchdogInterval` | 5s | watchdog scan period |
| `Reconnect` | 200ms→5s | exponential backoff bounds |
| `TCP.Heartbeat` | 45s/5s/3 | idle threshold / probe timeout / failures before reconnect |
| `TCP.TLSConfig` | — | retained across reconnects; never downgrades |

Sizing rule:

```
peak concurrency = call rate × call duration × safety factor
Size × MaxCallsPerConn ≥ peak concurrency × 1.3
```

| Daily calls | Peak concurrent | Suggested pool |
|---|---|---|
| < 1,000 | < 20 | `Size=2, MaxCallsPerConn=20` |
| 1k–5k | 20–100 | `Size=3, MaxCallsPerConn=40` |
| 5k–20k | 100–200 | `Size=4, MaxCallsPerConn=60` |
| 20k+ | 200+ | `Size=8, MaxCallsPerConn=80`, `EventSize=1` |

## Command builder

Every FreeSWITCH API is reachable, but the common ones have typed builders so
you never assemble protocol strings by hand:

```go
// API / bgapi
resp, _ := conn.Transport().SendCommand(ctx, esl.CmdVar.API("status"))
resp, _ = conn.Transport().SendCommand(ctx, esl.CmdVar.BGAPI("originate user/1000 &echo"))

// sendmsg with functional options
cmd := esl.CmdVar.SendMsg("uuid-1234",
    esl.CallCommand("execute"),
    esl.ExecuteApp("playback", "/tmp/beep.wav"),
    esl.EventLock(true),
)
resp, _ = conn.Transport().SendCommand(ctx, cmd)

// Conference control
_ = esl.CmdVar.ConferenceList("3000")
_ = esl.CmdVar.ConferenceBGdial("3000", "user/1001")

// Escape hatch for anything undocumented
_ = esl.CmdVar.Raw("api uuid_getvar uuid hold_music")
```

`Cmd` is a type; `CmdVar` is the ready-to-use value.

## Connection transparency

The pool guarantees that connection problems do not leak into call logic:

- `NewPool` returns a working pool even if FreeSWITCH is down, then reconnects in
  the background. Use `WaitReady(ctx)` if the process must not take traffic early.
- `NewCall` waits for a *healthy* connection instead of returning one that is
  reconnecting.
- Event subscriptions and server-side filters are replayed after a reconnect.
- Every command gets a deadline, even when the caller's context has none.
- A watchdog replaces a connection that stays unusable past `WatchdogUnhealthy`.

Errors are deliberately distinguishable:

```go
switch {
case errors.Is(err, esl.ErrPoolFull):    // capacity — backpressure, scale out
case errors.Is(err, esl.ErrUnavailable): // no healthy connection — retry
case errors.Is(err, esl.ErrPoolClosed):  // pool shut down
}
```

## Observability

```go
st := pool.Stats()
```

| Metric | Watch for |
|---|---|
| `Ready`, `ReadyConns` | `Ready=false` for >10s → FreeSWITCH unreachable |
| `EventConns`, `ReadyEventConns` | `0` → calls connect but receive no events |
| `CallsActive` | approaching `MaxCalls` → scale out |
| `Reconnects` | bursts → network or switch restarts |
| `ResubscribeFailures` | any increase → connected but not receiving events |
| `WatchdogReplacements` | any increase → transport could not self-heal |
| `CachedEvents` | bounded (connections × 1024); growing → bug |
| `EventsReceived` | `Δ / calls` shows event fan-out amplification |
| `LastError` | last dial error when nothing is ready |

## Architecture

```
                      ┌──────────── Pool ────────────┐
  Call.Originate ───► │ command conn 1..N            │ ──ESL──► FreeSWITCH
  Call.Bridge        │ (no event subscription)      │
  Call.Hangup        └──────────────────────────────┘
        ▲
        │ events (routed by UUID)
        │
  Call.Events() ◄──── ┌ event conn 1..M (EventSize) ┐ ──ESL──► FreeSWITCH
                      └──────────────────────────── ┘
```

Splitting the planes matters because FreeSWITCH delivers events **per
connection**: with N subscribed connections, every event is sent N times.

## Performance

Measured against a real FreeSWITCH 1.11.1 and real baresip SIP endpoints,
4 command connections, dedicated event plane, 10 seconds per step:

| Target | Calls | Failures | Achieved | Answer p50 | p99 | Events / call |
|---|---|---|---|---|---|---|
| 50 CPS | 500 | 0 | 49.9/s | 24ms | 28ms | 4.1 |
| 100 CPS | 1,000 | 0 | 99.9/s | 24ms | 28ms | 14.0 |
| 200 CPS | 2,000 | 0 | 199.5/s | 5ms | 25ms | 11.4 |

Long-run check (40 calls, 4 forced disconnects): goroutines 13 → 13, race cache
bounded, pool ready throughout. Details:
[watchdog and capacity](reports/watchdog-and-capacity-2026-12-01.md).

## Testing

```bash
go test ./... -race      # unit tests, no FreeSWITCH required
./scripts/live-test.sh   # live suite against a real switch
./scripts/sip-test.sh    # 24 cases with real SIP softphones
```

`scripts/baresip/` builds a softphone image on top of **your** Debian-based
FreeSWITCH image (`BASE_IMAGE` build arg / `FS_IMAGE` env) and runs N baresip
instances in one network namespace; tests drive them over FIFOs
(`/accept`, `/hangup`, `/dial`) and assert on their logs. Covered end to end:
answer / reject (`USER_BUSY`) / no-answer / early media, bridging two
softphones, recording, DTMF, event isolation, disconnect-and-recover, filter
replay, pool exhaustion and graceful shutdown.

Before a release, work through
[the pre-launch capacity checklist](reports/pre-launch-capacity-checklist.md)
(sizing formulas, load and failure drills, alert thresholds, Go/No-Go gates).

## Compatibility

版本与 FreeSWITCH 的适配关系见文首的[适配表](#版本与-freeswitch-适配表)。
Go 1.23 / 1.24 / 1.25 由 CI 矩阵覆盖；Linux 与 macOS 已实测，Windows 未验证；无 cgo。
版本差异处理与升级流程：[docs/COMPATIBILITY.md](docs/COMPATIBILITY.md)。

Verify your switch in one command — the library captures the version at connect
time (`Stats().FSVersion`) and probes the protocol behaviours it depends on:

```bash
FS_ADDR=10.0.0.11:8021 FS_PASSWORD=<pw> \
  go test ./esl/ -run TestFSCompatibility -v
```

```
FreeSWITCH 版本: 1.11.1-release+git~...   (短版本 1.11.1)
api version              PASS
api status               PASS
api create_uuid          PASS
bgapi Job-UUID           PASS
event plain ALL          PASS
event plain <list>       PASS
show channels as json    PASS
error reply (-ERR)       PASS
event header casing      PASS   keys=Unique-Id
```

## Contributing

Issues and pull requests are welcome. Before opening a PR:

```bash
gofmt -l . && go vet ./... && go test ./... -race
```

Live tests require a FreeSWITCH instance (`FS_ADDR`, or the scripts under
`scripts/`); they skip themselves when it is absent.

## License

[MIT](LICENSE) © ApocalypseJiaWei and Aether contributors.

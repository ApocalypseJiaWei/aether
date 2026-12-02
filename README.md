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

| Aether 版本 | FreeSWITCH 1.10.x | FreeSWITCH 1.11.x | FreeSWITCH ≥ 1.12 | Go |
|---|---|---|---|---|
| **v1.0.1**（最新） | 🟡 预期可用 | ✅ 已实测（1.11.1） | 🟠 未验证 | 1.23 – 1.25 |
| v1.0.0 | 🟡 预期可用 | ✅ 已实测（1.11.1） | 🟠 未验证 | 1.23 – 1.25 |
| v1.1.0（计划 2027-01-08） | 发布前回归 | 发布前回归 | 发布前回归 | 1.23 – 1.25 |
| v1.2.0（计划 2027-03-05） | 发布前回归 | 发布前回归 | 发布前回归 | 1.23 – 1.25 |

- ✅ **已实测**：真机跑了全部用例（当前 24 个功能用例 + 兼容性自检 9/9）。
- 🟡 **预期可用**：协议无已知差异，但本版本未实测——请用下面的自检命令确认。
- 🟠 **未验证**：可以跑自检，不要默认能生产。

在你自己的交换机上复验（一条命令）：

```bash
FS_ADDR=10.0.0.11:8021 FS_PASSWORD=<pw> \
  go test ./esl/ -run TestFSCompatibility -v
```

详细矩阵、版本差异处理与升级流程见 [docs/COMPATIBILITY.md](docs/COMPATIBILITY.md)；
版本节奏与上线时间节点见 [docs/RELEASE-PLAN.md](docs/RELEASE-PLAN.md)。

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

## Roadmap

| 版本 | 目标日期 | 内容 |
|---|---|---|
| v1.0.1 | 2026-12-02 | 修复 `PoolStats.EventConns/ReadyEventConns` 未赋值（issue #2） |
| v1.1.0 | 2027-01-08 | `esl.Cluster`：多节点路由、故障转移、集群健康 |
| v1.2.0 | 2027-03-05 | `inbound`：库自带呼入服务端（业务只写 handler） |
| v1.2.x | 2027-03 | 运维增强：指标导出、状态对齐辅助 |

设计、安全边界与验收标准见 [docs/ROADMAP.md](docs/ROADMAP.md)；
排期与发布门禁见 [docs/RELEASE-PLAN.md](docs/RELEASE-PLAN.md)。

## Contributing

Issues and pull requests are welcome. Before opening a PR:

```bash
gofmt -l . && go vet ./... && go test ./... -race
```

Live tests require a FreeSWITCH instance (`FS_ADDR`, or the scripts under
`scripts/`); they skip themselves when it is absent.

## License

[MIT](LICENSE) © ApocalypseJiaWei and Aether contributors.

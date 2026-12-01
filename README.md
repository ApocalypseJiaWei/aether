# Aether

**Go Event Socket Library for FreeSWITCH** — connection-pooled ESL client with pluggable transport layer.

## Why Aether?

Every FreeSWITCH integration hits the same wall: each call creates a new TCP connection. At 10K calls/day with 200 concurrent, that's 200 persistent TCP connections and 200 goroutines just to read events.

Aether flips the model: **a small pool of TCP connections, each hosting many calls**. Events are routed by UUID so each Call sees only its own events.

```
Old: Call 1 → TCP 1    Call 2 → TCP 2    ...    Call N → TCP N
Aether: Call 1 ↘                  Call 2 ↘
        Call 3 → Pool[Conn 1]     Call 4 → Pool[Conn 2]    (4-5 TCPs total)
```

## Design Philosophy

| Inspiration | Language | What We Took |
|---|---|---|
| [shimaore/esl](https://github.com/shimaore/esl) | TypeScript | Single-connection multi-call + `emit_later` race handling |
| [percipia/eslgo](https://github.com/percipia/eslgo) | Go | Three-level event dispatch (UUID → Caller-UUID → Job-UUID) |
| greenswitch | Python | Event handler registration + context manager |
| Jarvis-gin production | Go | Transport abstraction, SafeGo, semaphore governance |

## Quick Start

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

    // Create a connection pool (4 TCPs, 50 calls each = 200 concurrent max)
    pool, err := esl.NewPool(ctx, esl.PoolConfig{
        Addr:     "127.0.0.1:8021",
        Password: "ClueCon",
        Size:     4,
    })
    if err != nil {
        panic(err)
    }
    defer pool.Close()

    // Create a call (no TCP — just reserves a slot)
    call := pool.NewCall(ctx)
    defer call.Close()

    // Originate
    err = call.Originate(ctx, esl.OriginateRequest{
        Destination: "sofia/gateway/gw1/13800138000",
        CallerID:    "01012345678",
        App:         "park",
    })
    if err != nil {
        panic(err)
    }

    // Consume events
    for ev := range call.Events() {
        switch ev.Name() {
        case "CHANNEL_ANSWER":
            log.Println("call answered")
            call.Bridge(ctx, "sofia/gateway/gw2/13900139000")
            call.Set(ctx, "hangup_after_bridge", "true")
        case "CHANNEL_HANGUP_COMPLETE":
            info, _ := call.WaitForHangup(ctx)
            log.Printf("hung up: cause=%s duration=%ds", info.Cause, info.Duration)
            return
        }
    }
}
```

## Packages

| Package | Purpose |
|---|---|
| `esl` | Connection pool (`Pool`), connection (`Conn`), call lifecycle (`Call`), typed events and errors |
| `transport` | Pluggable ESL transport layer (TCP with auto-reconnect). Extensible for TLS, WebSocket, mocks |

## Call Lifecycle

```go
call := pool.NewCall(ctx)                  // Reserve a slot
call.Originate(ctx, OriginateRequest{...}) // Generate UUID, bind, dial
call.Answer(ctx)                           // Answer the call
call.Bridge(ctx, "sofia/gateway/gw/1000")  // Bridge A-leg to B-leg
call.Playback(ctx, "/sounds/beep.wav")     // Play audio
call.Set(ctx, "my_var", "my_val")          // Set channel variable
call.RecordSession(ctx, "/tmp/rec.wav")    // Start recording
call.Hangup(ctx, "NORMAL_CLEARING")        // Hang up
call.Close()                               // Release resources
```

## Event Handling

```go
// Blocking wait for specific events
ev, _ := call.WaitFor(ctx, "CHANNEL_ANSWER")
call.WaitForAnswer(ctx)                    // Convenience wrapper
info, _ := call.WaitForHangup(ctx)         // Returns HangupInfo{Cause, Duration, ...}

// Wait for any of several events
ev, _ := call.WaitForAny(ctx, "CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE")

// Channel-based consumption
for ev := range call.Events() {
    switch ev.Name() {
    case "CHANNEL_ANSWER":
        // ...
    case "CHANNEL_HANGUP_COMPLETE":
        return
    }
}
```

## Direct Conn Usage (without Pool)

```go
conn, _ := esl.Dial(ctx, esl.ConnConfig{
    Addr:     "127.0.0.1:8021",
    Password: "ClueCon",
})
defer conn.Close()

call := conn.NewCall(ctx)
uuid, _ := call.API(ctx, "status")
```

## Pool Tuning

```go
pool, _ := esl.NewPool(ctx, esl.PoolConfig{
    Addr:            "127.0.0.1:8021",
    Password:        "ClueCon",
    Size:            4,     // TCP connections (2-5 recommended)
    MaxCallsPerConn: 60,    // Calls per connection (default 50)
    Reconnect: &esl.ReconnectConfig{
        InitialDelay: 200 * time.Millisecond,
        MaxDelay:     5 * time.Second,
    },
})
```

| Daily Calls | Peak Concurrent | Recommended Pool |
|---|---|---|
| < 1000 | < 20 | Size=2, MaxCallsPerConn=20 |
| 1000 - 5000 | 20-100 | Size=3, MaxCallsPerConn=40 |
| 5000 - 20000 | 100-200 | Size=4, MaxCallsPerConn=60 |
| 20000+ | 200+ | Size=5-8, MaxCallsPerConn=80 |

## Features

- **Connection pool:** N TCP connections, round-robin distribution
- **Event routing:** UUID → Caller-Unique-ID → Job-UUID three-level dispatch
- **Race-safe:** `emit_later` cache handles events that arrive before subscription
- **Heartbeat / half-open detection:** Application-level liveness probing (`api status`) with failure counting and forced reconnect — catches a FreeSWITCH that is TCP-alive but frozen
- **Auto-reconnect:** Exponential backoff (2× per failure, jitter-free by design), bounded connect + handshake timeouts, TLS config retained across reconnects, `OnReconnect` callbacks fired off the reconnect path
- **Call lifecycle:** Originate, Bridge, Hangup, Answer, Playback, Set, RecordSession
- **Command builder:** `Cmd` — type-safe ESL commands for every FreeSWITCH API, plus `Raw()` escape hatch
- **Conference control:** `Cmd.Conference*` — 13 shortcuts for list/bg_dial/kick/mute/play/transfer/originate
- **Cross-version compatible:** `HeaderCI` case-insensitive lookup handles FS header casing drift
- **Pluggable transport:** `Transport` interface for TCP, TLS, WebSocket, mocks
- **Idempotent close:** Safe to call `Close()` multiple times
- **Context-driven:** All blocking operations respect `context.Context`
- **Zero dependencies** beyond Go stdlib

## Command Builder

Construct ESL commands without raw protocol strings:

```go
// Typed API commands
resp, _ := tr.SendCommand(ctx, Cmd.API("status"))
resp, _ := tr.SendCommand(ctx, Cmd.BGAPI("originate user/1000 &echo"))

// sendmsg with functional options
cmd := Cmd.SendMsg("uuid-1234",
    CallCommand("execute"),
    ExecuteApp("playback", "/tmp/beep.wav"),
    SendMsgBody("custom data"),
)
resp, _ = tr.SendCommand(ctx, cmd)

// Conference control
resp, _ = tr.SendCommand(ctx, Cmd.ConferenceList("3000"))
resp, _ = tr.SendCommand(ctx, Cmd.ConferenceBGdial("3000", "user/1001"))
resp, _ = tr.SendCommand(ctx, Cmd.ConferenceOriginate("3000", "loopback/1000"))

// Raw escape hatch for custom/undocumented commands
resp, _ = tr.SendCommand(ctx, Cmd.Raw("api uuid_getvar uuid hold_music"))
```

## Connection Transparency

Application code should never have to think about the ESL connection. The pool
guarantees:

- `NewPool` succeeds even when FreeSWITCH is down; connections are established
  (and re-established) in the background. Use `pool.WaitReady(ctx)` if the
  process must not take traffic before the first connection is up.
- `NewCall` waits for a *healthy* connection (bounded by `AcquireTimeout`) and
  never hands out a connection that is reconnecting.
- Event subscriptions **and** server-side filters are replayed after a
  reconnect, so the set of events your code sees does not silently change.
- Every command has a default deadline (`CommandTimeout`, 15s) even when the
  caller's context has none.

```go
pool, _ := esl.NewPool(ctx, esl.PoolConfig{
    Addr: "127.0.0.1:8021", Password: "ClueCon", Size: 4,
    MaxCallsPerConn: 60,
    AcquireTimeout:  5 * time.Second,  // NewCall gives up after this
    CommandTimeout:  15 * time.Second, // per-command safety net
})

// Optional: block until FreeSWITCH is reachable.
if err := pool.WaitReady(ctx); err != nil { /* ctx cancelled / pool closed */ }

call, err := pool.NewCall(ctx) // blocks across reconnects instead of failing
switch {
case errors.Is(err, esl.ErrPoolFull):     // all connections at capacity
case errors.Is(err, esl.ErrUnavailable):  // no healthy connection in time (retryable)
}

st := pool.Stats() // st.Ready, st.ReadyConns, st.LastError, ...
```

## Watchdog and Capacity

Two knobs matter when the pool runs for months under load:

```go
pool, _ := esl.NewPool(ctx, esl.PoolConfig{
    Addr: addr, Password: pwd,
    Size:            30,   // capacity = Size × MaxCallsPerConn
    MaxCallsPerConn: 100,
    WatchdogUnhealthy: 2 * time.Minute, // replace a slot wedged longer than this
    // Optional: split the event plane out. With N subscribed connections every
    // switch event is delivered N times; one dedicated event connection plus
    // unsubscribed command connections delivers it once.
    EventSize: 1,
    // Narrow the event subscription as well — both effects multiply.
    Events: []string{"CHANNEL_ANSWER", "CHANNEL_HANGUP_COMPLETE", "CHANNEL_BRIDGE"},
})
```

Measured on a real switch + real SIP softphone (10s per step, 4 connections):

| Target CPS | Calls | Failures | Achieved | Answer p99 | Events / call |
|---|---|---|---|---|---|
| 50 | 500 | 0 | 49.9/s | 28ms | 16.4 |
| 100 | 1000 | 0 | 99.9/s | 28ms | 14.0 |
| 200 | 2000 | 0 | 199.5/s | 25ms | 11.4 |

With `EventSize: 1` the same 50 CPS run received **4.1 events/call** instead of
113.9 (28× less), at identical throughput and latency.

Sizing rule: `peak concurrency = call rate × call duration`, so 50 CPS with
60-second calls needs `Size × MaxCallsPerConn ≥ 3000`. Watch
`Stats().EventsReceived` (it grows with connection count) and
`Stats().WatchdogReplacements` (should stay at 0).

Design notes and the capacity model: [reports/watchdog-and-capacity-2026-12-01.md](reports/watchdog-and-capacity-2026-12-01.md).
Going live? Work through [reports/pre-launch-capacity-checklist.md](reports/pre-launch-capacity-checklist.md)
(sizing formulas, config baseline, load/failure drills, alert thresholds, Go/No-Go gates).

## Liveness, Reconnect and Timeouts

TCP being open proves nothing about FreeSWITCH being able to serve events. A
frozen scheduler, a saturated event bus or a NAT half-open socket all leave the
socket in a state where reads never fail: `readLoop` blocks forever, `IsAlive()`
keeps returning `true`, and every call silently stops receiving events. OS
keepalive does not help either, because the peer still ACKs.

Aether probes at the application layer:

```go
pool, _ := esl.NewPool(ctx, esl.PoolConfig{
    Addr:     "127.0.0.1:8021",
    Password: "ClueCon",
    Size:     4,
    Reconnect: &esl.ReconnectConfig{
        InitialDelay: 200 * time.Millisecond,
        MaxDelay:     5 * time.Second,
    },
    TCP: &esl.TCPConfig{
        DialTimeout: 5 * time.Second, // bounds TCP connect + ESL auth handshake
        Heartbeat: esl.HeartbeatConfig{
            Idle:        45 * time.Second, // silence before probing
            Timeout:     5 * time.Second,  // per-probe deadline
            MaxFailures: 3,                // consecutive failures → force reconnect
        },
    },
})
```

How it behaves:

| Event | Reaction |
|---|---|
| Any inbound byte (event, reply) | Refreshes the idle clock, clears the failure streak — **no probe traffic while the connection is busy** |
| `Idle` of silence | One `api status` probe, serialized with user commands so replies cannot be mismatched |
| `MaxFailures` consecutive failures | Socket is closed, which surfaces as a read error and hands over to the reconnect backoff |
| Reconnect succeeds | `event plain ALL` is re-sent (event subscriptions are per-connection server state); failure is counted in `Stats().ResubscribeFailures` |

Defaults are on and are deliberately calmer than most articles suggest: FreeSWITCH
publishes `HEARTBEAT` every 20s, so a 10s idle threshold would generate a probe on
every single heartbeat. 45s tolerates two missed heartbeats; death is declared
within ~60s. Set `Heartbeat{Disabled: true}` to rely on TCP errors only.

`ResubscribeFailures > 0` means a connection is up but receiving no events —
alert on it. The heartbeat will keep forcing reconnects until a subscription
sticks.

## TLS (Secure ESL)

Enable TLS by setting `TCPConfig.TLSConfig`. The config is retained and reused on
every reconnect attempt, so a network blip can never silently downgrade a secure
connection to plaintext:

```go
conn, err := esl.Dial(ctx, esl.ConnConfig{
    Addr:     "freeswitch.example.com:8021",
    Password: "ClueCon",
    TCP: &esl.TCPConfig{
        TLSConfig: &tls.Config{
            InsecureSkipVerify: false, // verify real certs in production
            ServerName:         "freeswitch.example.com",
        },
    },
})
```

## Pool Full Handling

`AcquireTimeout` bounds how long `NewCall` waits for a free slot:

```go
pool, _ := esl.NewPool(ctx, esl.PoolConfig{
    Addr:           "127.0.0.1:8021",
    Password:       "ClueCon",
    Size:           4,
    AcquireTimeout: 5 * time.Second, // NewCall returns ErrPoolFull after 5s
})
```

## Design Guarantees

- **No data races:** All shared state protected by atomics or mutexes
- **No goroutine leaks:** `Close()` drains all internal goroutines
- **No panics:** All errors returned as typed error values

## Testing

```bash
# Unit tests (no FreeSWITCH needed — uses mock transport)
go test ./esl/ -v -count=1 -run 'Test(Call_Close|Hangup|Errors|PoolConfig)'

# Transport tests (mock TCP server) — includes heartbeat, TLS-reconnect,
# handshake timeout and reply-channel buffering
go test ./transport/ -v -count=1

# Liveness end-to-end: frozen FreeSWITCH → heartbeat → reconnect → resubscribe
go test ./esl/ -v -count=1 -run 'TestConn_Heartbeat' 

# Integration tests (requires FreeSWITCH; set FS_ADDR for Docker bridge)
FS_ADDR=192.168.215.2:8021 go test ./esl/ -v -count=1 -run 'TestDial_'
```

### Live softphone-style suite

`esl/live_softphone_test.go` drives real calls through a real switch: originate →
answer → set variable → playback → hangup, plus concurrency, event isolation,
server-side disconnect, remote hangup, invalid destinations, and a
freeze-while-under-load scenario. Each call uses the `null/` endpoint with
`&park`, which answers in milliseconds and is then fully controlled over ESL —
from the switch's point of view this is an established call.

```bash
# Cross-compiles, then runs the test binary inside a sidecar container that
# shares FreeSWITCH's network namespace (127.0.0.1:8021 reaches the switch,
# and `docker pause freeswitch` does not freeze the test process).
./scripts/live-test.sh

# Scale up
AETHER_LIVE_CALLS=100 AETHER_LIVE_CONNS=4 ./scripts/live-test.sh TestLive_Concurrent

# Freeze/recover under load (run the pause from another terminal)
AETHER_FREEZE_TEST=1 ./scripts/live-test.sh TestLive_FreezeDuringLoad
docker pause freeswitch; sleep 7; docker unpause freeswitch
```

Latest results and methodology: [reports/live-esl-softphone-2026-12-01.md](reports/live-esl-softphone-2026-12-01.md),
[reports/live-esl-baresip-2026-12-01.md](reports/live-esl-baresip-2026-12-01.md).

### Closed loop with a real SIP softphone (baresip)

`scripts/baresip/` builds a softphone image on top of the same FreeSWITCH image.
`scripts/sip-test.sh` runs the whole loop inside one network namespace:

```
aether (ESL) → FreeSWITCH → SIP/RTP → baresip  → CHANNEL_* events → aether
```

Three baresip instances emulate three real softphone behaviours (`auto` answers,
`manual` ignores, `early` only rings with 183); the `auto` instance registers as
extension 1000 so `user/1000` dialling works. No sound card is needed — the
`auloop` module loops audio back, so media is real (PCMU over RTP).

```bash
docker build -t aether-baresip:1 -f scripts/baresip/Dockerfile .
./scripts/sip-test.sh                                   # all SIP cases
./scripts/sip-test.sh TestLive_SIPRegisterAndDialExtension
```

Covered: REGISTER (digest), INVITE/180/183/200/ACK/BYE, auto-answer, no-answer
timeout (`NO_ANSWER`), early media (`CHANNEL_PROGRESS_MEDIA`), `user/<ext>`
dialling, 6 concurrent SIP calls.
Not covered yet: softphone-initiated hangup/reject (486), DTMF verification.

Notes for writing your own live test:
- set `AsyncOriginate: true` — the zero value drives a *synchronous* originate
  that holds the connection's write lock for the whole call.
- `loopback/9196` (echo) does not `answer`, so `CHANNEL_ANSWER` arrives only
  after ~10s; prefer `null/` or a dialplan extension that answers explicitly.

## License

MIT

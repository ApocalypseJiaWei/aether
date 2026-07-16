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
- **Auto-reconnect:** Exponential backoff with `OnReconnect` callbacks
- **Call lifecycle:** Originate, Bridge, Hangup, Answer, Playback, Set, RecordSession
- **Pluggable transport:** `Transport` interface for TCP, TLS, WebSocket, mocks
- **Idempotent close:** Safe to call `Close()` multiple times
- **Context-driven:** All blocking operations respect `context.Context`
- **Zero dependencies** beyond Go stdlib

## Design Guarantees

- **No data races:** All shared state protected by atomics or mutexes
- **No goroutine leaks:** `Close()` drains all internal goroutines
- **No panics:** All errors returned as typed error values

## Testing

```bash
# Unit tests (no FreeSWITCH needed — uses mock transport)
go test ./esl/ -v -count=1 -run 'Test(Call_Close|Hangup|Errors|PoolConfig)'

# Transport tests (mock TCP server)
go test ./transport/ -v -count=1

# Integration tests (requires FreeSWITCH on localhost:8021)
go test ./esl/ -v -count=1 -run 'TestDial_'
```

## License

MIT

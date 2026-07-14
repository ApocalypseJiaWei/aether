# Aether

**Go Event Socket Library for FreeSWITCH** — concurrent, connection-pooled ESL client with pluggable transport layer.

## Design Philosophy

Aether is a ground-up Go ESL library inspired by the best patterns from the ecosystem:

| Inspiration | Language | What We Took |
|---|---|---|
| [shimaore/esl](https://github.com/shimaore/esl) | TypeScript | Single-connection multi-call + `emit_later` race handling |
| [percipia/eslgo](https://github.com/percipia/eslgo) | Go | `callEventListener` three-level event dispatch |
| greenswitch | Python | Event handler registration + context manager |
| Our own | Go | SessionManager semaphore + SafeGo + transport abstraction |

**Core idea:** 1 TCP connection → N logical Calls, events isolated by UUID.

## Packages

| Package | Purpose |
|---|---|
| `transport` | Pluggable ESL transport layer (TCP, TLS, WS) with auto-reconnect |
| `esl` | High-level Client/Call API with event routing |

## Quick Start

```go
package main

import (
    "context"
    "time"
    "github.com/ApocalypseJiaWei/aether/esl"
)

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()

    // Dial FreeSWITCH
    client, err := esl.Dial(ctx, esl.ClientConfig{
        Addr:     "127.0.0.1:8021",
        Password: "ClueCon",
    })
    if err != nil {
        panic(err)
    }
    defer client.Close()

    // Create a call
    call := client.NewCall(ctx)
    defer call.Close()

    // Pre-generate UUID
    uuidResp, _ := call.Exec(ctx, "api create_uuid")
    call.Bind(uuidResp.Body)

    // Originate
    call.Exec(ctx, "bgapi originate user/1000 &echo")

    // Wait for answer
    ev, _ := call.WaitFor("CHANNEL_ANSWER", 30*time.Second)
    println("Answered:", ev.Get("Caller-Caller-ID-Number"))

    // Send DTMF
    call.SendMsg(ctx, map[string]string{
        "call-command":     "execute",
        "execute-app-name": "playback",
        "execute-app-arg":  "tone_stream://%(100,100,500,600)",
    }, "")
}
```

## Features

- **Concurrent:** Multiple calls share 1 TCP connection, writes serialized at the wire level
- **Event routing:** UUID → Caller-Unique-ID → Job-UUID three-level dispatch
- **Race-safe:** `emit_later` cache handles events that arrive before subscription
- **Auto-reconnect:** Exponential backoff with `OnReconnect` callbacks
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
# Unit tests with mock ESL server (no FreeSWITCH needed)
go test ./transport/ -v -count=1

# Integration tests (requires FreeSWITCH on localhost:8021)
go test ./esl/ -v -count=1
```

## License

MIT

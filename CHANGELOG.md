# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Planned

- `esl.Cluster` for multi-node FreeSWITCH deployments (routing policies,
  node failover, cluster-wide health) — v1.1.0, target 2027-01-08.
- Library-provided inbound server (`inbound.Server`, business only writes a
  handler) — v1.2.0, target 2027-03-05.

See [docs/ROADMAP.md](docs/ROADMAP.md) and [docs/RELEASE-PLAN.md](docs/RELEASE-PLAN.md).

## [1.0.1] - 2026-12-02

### Fixed

- **`PoolStats.EventConns` / `ReadyEventConns` were always zero.** The fields
  existed since the event-plane split but `Stats()` never assigned them, and
  `ConnCount` / `ReadyConns` counted event-plane connections as well, which
  contradicted their documented "command plane" meaning and produced misleading
  monitoring. `Stats()` now reports the two planes separately, and `Ready`
  requires the event plane too when the pool is split (otherwise calls would be
  handed out that can never receive events). Reported as issue #2.

### Added

- `TestPoolStatsSplitsPlanes` regression test: verifies command-plane counts,
  event-plane counts, and that `Ready` turns false when the event plane is down.

## [1.0.0] - 2026-12-01

First public release. A production-hardened ESL client for FreeSWITCH whose
central promise is that application code never has to reason about the
connection.

### Added

- **Connection pool** — `Pool` with N TCP connections carrying many concurrent
  calls, round-robin distribution, and a per-connection capacity limit
  (`Size × MaxCallsPerConn`).
- **Event routing** — three-level dispatch by `Unique-ID`, `Caller-Unique-ID`
  and `Job-UUID`, so each `Call` sees only its own events; a bounded race cache
  handles events that arrive before the subscription is registered.
- **Connection transparency**
  - `NewPool` succeeds even when FreeSWITCH is unreachable and keeps
    reconnecting in the background; `Pool.WaitReady(ctx)` when the process must
    not take traffic early.
  - `NewCall` blocks for a *healthy* connection (bounded by `AcquireTimeout`)
    instead of handing out a connection that is reconnecting.
  - Event subscriptions **and** server-side filters are replayed after a
    reconnect, so the event set your code observes does not silently change.
  - `CommandTimeout` (default 15s) bounds every command whose context has no
    deadline.
- **Liveness and recovery**
  - Application-level heartbeat (`api status` probe) that detects a switch which
    is TCP-alive but frozen; failure counting forces a reconnect.
  - Exponential-backoff reconnect with retained TLS configuration, bounded
    dial **and** handshake timeouts.
  - `WatchdogUnhealthy` — the pool replaces a slot that stays unusable past the
    threshold, for the pathological case where the transport cannot self-heal.
- **Event-plane separation** — `EventSize` moves event consumption onto
  dedicated connections. FreeSWITCH delivers events per connection, so N
  subscribed connections means N copies of every event; one event connection
  plus unsubscribed command connections delivers each event once. Measured on a
  real switch: 113.9 → 4.1 events per call at 50 CPS.
- **Command builder** — `Cmd.API`, `Cmd.BGAPI`, `Cmd.SendMsg`, `Cmd.Raw` and
  `Cmd.Conference*` helpers, plus functional `SendMsgType` options.
- **TLS** — `TCPConfig.TLSConfig`, retained across reconnects.
- **Observability** — `PoolStats` (`Ready`, `ReadyConns`, `EventConns`,
  `ReadyEventConns`, `CallsActive`, `Reconnects`, `ResubscribeFailures`,
  `WatchdogReplacements`, `CachedEvents`, `EventsReceived`, `LastError`) and
  `ConnStats`.
- **Pluggable transport** — `transport.Transport` interface with a TCP/TLS
  implementation and a compatibility shim for legacy code.
- **FreeSWITCH version awareness** — the version reported by the switch is
  captured at connect time (`Conn.FSVersion()`, `PoolStats.FSVersion`) and a
  self-check (`TestFSCompatibility`) probes every protocol behaviour the library
  relies on, so compatibility is verifiable per deployment instead of a claim.
  See [docs/COMPATIBILITY.md](docs/COMPATIBILITY.md).
- **Zero dependencies** beyond the Go standard library.

### Changed

- Backoff now doubles per failed attempt (previously 1.2×) and resets to the
  configured initial delay instead of a hard-coded 200ms.
- `OnReconnect` callbacks run off the reconnect loop and are bounded, so a
  callback that blocks can no longer wedge recovery.
- The race cache is bounded by TTL (5s) and size (1024/connection) — previously
  it grew with the number of distinct call UUIDs seen on the switch.

### Fixed

- Documentation showed `Cmd.API(...)`, which does not compile — `Cmd` is a type,
  the ready-to-use value is `CmdVar`. All command-builder examples are now
  verified to build (`CmdVar.API`, `CmdVar.BGAPI`, `CmdVar.Raw`, ...).
- **TLS downgrade on reconnect** — reconnects used a plain `net.Dial`, silently
  turning a `tcps` connection into cleartext.
- **Unbounded memory growth** in the event race cache, the main long-run leak
  for services that stay up for months.
- **Goroutine/connection leak when the pool is closed mid-dial** — a dial that
  completed after `Close` installed a connection nobody closed.
- **Lost command replies** — reply channels were unbuffered, so a response could
  be dropped in the window between the write and the `select`, leaving the
  caller to wait for its context deadline.
- `OriginateRequest.Timeout` was assigned but never sent, so the originate
  timeout had no effect; it now maps to `originate_timeout`.
- Asynchronous originate failures arrive in `Reply-Text`; they were ignored
  because only the body was inspected. `-USAGE` replies were also missed.
- Pool capacity exhaustion surfaced as a generic context timeout instead of the
  retryable `ErrPoolFull`.

### Testing

- 47 unit tests across `esl` and `transport`, all green under `-race`.
- A live "softphone lab" (`scripts/baresip/`, `scripts/sip-test.sh`) that runs
  real baresip SIP endpoints against a real FreeSWITCH in one network namespace
  and drives them over FIFOs: 24 end-to-end cases covering answer, reject
  (`USER_BUSY`), no-answer, early media, bridging, recording, DTMF, event
  isolation, disconnect/reconnect, filters, pool exhaustion and graceful
  shutdown.
- Sustained-throughput benchmark: 50 / 100 / 200 calls per second, 0 failures,
  p99 answer latency 25–32ms; goroutines flat across 40 calls and 4 forced
  disconnects.
- Engineering reports: [reports/](reports/).

[Unreleased]: https://github.com/ApocalypseJiaWei/aether/compare/v1.0.1...HEAD
[1.0.1]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.0.1
[1.0.0]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.0.0

# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Planned

- Cluster node weights and consistent hashing for `HashKey` — v1.4.0.

## [1.4.0] - 2026-12-04

### Added

- **Cluster-wide event stream (`Cluster.Events()`).** Set `ClusterConfig.Events`
  and the cluster opens one dedicated observer connection per node, tagging every
  event with its origin: what lands on fs2 is now visible even though this
  process never created that call (inbound through Kamailio included).

  The aggregate stream is isolated from call events: a slow cluster-wide consumer
  drops from *that* stream (two-class: DTMF and hangup survive, CHANNEL_STATE
  does not) and never delays a `Call`. Costs one extra TCP connection per node,
  and nothing at all when `Events` is empty.

- **In-flight accounting and lost calls (G3).** `Cluster.CallsOn(node)`,
  `Cluster.Inflight()`, `Cluster.AckLost(node)`. When a node is demoted, its
  in-flight UUIDs move to the lost set, `OnNodeDown(node, uuids)` fires and a
  synthetic `AETHER_NODE_DOWN` event carries the count and the UUID list — so a
  node failure can be written into failure records instead of being a number.

  Accounting covers calls created through the cluster; calls arriving from
  outside (inbound via Kamailio) are not in it.

- **Node weights (`Node.Weight`).** Smooth weighted round robin for `RoundRobin`
  and weighted watermarks for `LeastActive`. Equal weights keep the exact v1.3.3
  placement sequence (a test enforces it). `Priority` and `HashKey` ignore the
  weight: weighting a hash would remap keys and move live sessions.

- **`Cluster.WaitDrained(ctx, node)`** — blocks until the node has no in-flight
  calls, for maintenance windows.

### Testing

- Unit: fan-out priority and node tagging, accounting lifecycle, node-down →
  lost + callback, `WaitDrained` (empty/timeout/recovered), weight
  proportionality (3:1 → 300/100 over 400 picks, no run of 4) and the
  equal-weight sequence assertion.
- Live (HA environment, 2×FreeSWITCH 1.11.4): observers connect on both nodes and
  `CHANNEL_CREATE` arrives tagged `fs-a` / `fs-b`.

## [1.3.3] - 2026-12-04

### Fixed

- **`Cluster.Ready()` reported true while every node was draining.** Draining is
  a deliberate maintenance state, but `Ready()` only looked at health, so a
  fully-drained cluster answered "ready" while every `NewCall` failed — the
  dashboard said "all good" during exactly the window where it must not.
  `Ready()` now means *can accept a call*.
- **Draining was reported as a fault.** With every node drained, `NewCall`
  returned `ErrRouteUnavailable (nodes with it are unavailable)`, which points a
  responder at the wrong thing. It now returns the new **`ErrAllNodesDraining`**,
  and the four failure modes are distinguishable: no node declares the route /
  all nodes draining / version too old / nodes unhealthy.

### Added

- `Cluster.Healthy()` — "at least one switch is alive", ignoring draining.
  `Healthy() && !Ready()` is the maintenance-window signature: everything up,
  nothing being placed.

## [1.3.2] - 2026-12-04

### Added

- **Rolling upgrades across mixed FreeSWITCH versions.** A cluster can now be
  upgraded node by node while it keeps serving calls:

  - `Cluster.Drain(name, draining)` takes a node out of placement while keeping
    it connected and health-checked; in-flight calls finish normally.
  - `Cluster.NodesInfo()` returns per-node `FSVersion`, `Ready`, `Draining`,
    `Active` and `Routes` — the evidence that an upgrade actually landed.
  - `WithMinFSVersion("1.12")` pins a call to nodes at or above a version and
    returns `ErrVersionUnavailable` when none qualifies. Nodes whose version
    could not be probed are excluded rather than assumed to be new enough.

- `scripts/fs-compat.sh` — one command to qualify a new FreeSWITCH build:
  version probe, 9 protocol checks, 8 inbound assertions, verdict and exit code.

### Testing

- Version parsing/comparison (including full FreeSWITCH version strings and
  unknown-version-as-older), mixed-cluster placement, drain semantics, and
  `NodesInfo` reporting.
- `esl` 包的薄封装现在有**线级断言**（不依赖真实 FreeSWITCH）：`Answer` /
  `Playback` / `Bridge` / `Set` / `RecordSession` / `Hangup` 的 `sendmsg` 头，
  `api`/`bgapi` 的返回值处理，`filter`/`filter delete`，以及全部会议命令构造器。
  包覆盖率 70.5% → 80.4%。
- 会议命令语法被逐字钉死：`mute/unmute` 不带布尔参数、`ConferenceOriginate`
  走 `bgapi originate ... &conference(...)`、构造器不自带结束空行（由传输层补）。
- Inbound event replay for handlers that need a complete audit trail — v1.3.2.

## [1.3.1] - 2026-12-04

### Added

- **Two-class event queue.** DTMF, `CHANNEL_ANSWER`, `CHANNEL_BRIDGE`,
  `CHANNEL_HANGUP` and `CHANNEL_HANGUP_COMPLETE` now have their own budget
  (256), so a burst of `CHANNEL_STATE` / `CHANNEL_EXECUTE` chatter can no longer
  evict a digit or a hangup. Ordinary events keep the historical 64-slot
  drop-oldest behaviour.
- `Config.CriticalEvents` extends the critical set for application-specific
  events.
- `Call.DroppedCritical()` counts discarded critical events — it should stay at
  zero, and a non-zero value means the handler stopped reading.

### Fixed

- **Events queued at hangup were lost.** When the queue closed, the frame that
  was already popped and being delivered was dropped, which is exactly where
  `CHANNEL_HANGUP_COMPLETE` sits. Closing now flushes the in-flight frame plus
  the backlog, bounded by a short grace period so a missing reader cannot hang
  shutdown.

### Testing

- Regression test for the in-flight frame loss; a flood of 500 ordinary events
  no longer buries a DTMF; custom critical events survive a backlog; the event
  channel still closes on `Call.Close()`.
- `inbound` coverage 90.9% → 91.5%; live suite (8 assertions incl. the hangup
  tail) green.


## [1.3.0] - 2026-12-03

### Added

- **TLS listener.** `inbound.Config.TLS` plus `TLSHandshakeTimeout`; certificates
  are supplied through `tls.Config` and the library never touches disk. A
  plaintext client hitting the TLS port is rejected and counted in
  `Stats().TLSFailures`, and the handshake has its own timeout so a silent peer
  cannot pin a session slot.

  The docs spell out the encryption boundary: FreeSWITCH's `socket` application
  is plain TCP only, so a terminator (stunnel) usually fronts aether and speaks
  TLS to it.

- **`Server.Metrics()`** — one struct with `Active`, `Accepted`, `Completed`,
  `Rejected`, `Handshake`, `DroppedEvt`, `TLSFailures`. Pure values; no exporter
  dependency, consistent with `ClusterStats`.

- `Server.TLSEnabled()`.

### Testing

- Unit tests generate a self-signed certificate in memory: a TLS call runs the
  full protocol, a plaintext client is rejected and counted, and plaintext mode
  is unchanged.
- `scripts/inbound-tls-live.sh` — real FreeSWITCH call through
  plaintext → proxy → **TLS** → aether, plus the negative probe.

## [1.2.1] - 2026-12-03

### Changed

- Command errors now say **which** application and channel failed, e.g.
  `inbound: playback 6e58...: command rejected: -ERR FILE NOT FOUND`. In a busy
  server "command rejected" alone is not actionable.

### Added

- `TestConcurrentSessionsSynthetic` — drives the wire protocol directly (a real
  captured `connect` reply) to measure server capacity without FreeSWITCH's dial
  rate getting in the way: 200/500/1000 concurrent sessions, goroutines return
  to baseline.
- `scripts/inbound-soak.sh` — sustained load with periodic sampling, asserting
  goroutines and heap do not grow.

### Testing

- `inbound` statement coverage 86% → **90.5%**.
- Load: 50/100/200 real loopback calls (all completed, no dropped events) and
  1000 synthetic sessions in 103 ms.
- Soak: 30 minutes of continuous calls — **7090 calls accepted and completed,
  0 rejected, 0 dropped events**, goroutines 3 → peak 35 → back to 5, heap
  2.7 MB → 2.9 MB (flat).
- Every control method (`Answer`/`Playback`/`Bridge`/`Record`/`Hangup`/
  `Linger`/`NoLinger`) covered by a wire-level assertion.

## [1.2.0] - 2026-12-03

### Added

- **`inbound` package — the library now answers inbound calls.** FreeSWITCH's
  dialplan `socket` application dials *out* to a server the application runs, so
  each call gets its own connection already bound to one channel: no password,
  no UUID lookup, no polling. The application only writes a handler.

  ```go
  srv, _ := inbound.NewServer(inbound.Config{
      Addr: ":8084",
      MaxSessions:    2000,
      SessionTimeout: 10 * time.Minute,
      Handler: func(ctx context.Context, c *inbound.Call) {
          _ = c.Answer(ctx)
          _ = c.Playback(ctx, "ivr/welcome.wav")
          _ = c.Bridge(ctx, "sofia/gateway/queue/100")
      },
  })
  _ = srv.Serve(ctx)
  ```

  - `Call` exposes UUID, caller/callee numbers, context, channel name and every
    channel variable from the first frame; `Answer`/`Playback`/`Bridge`/
    `Hangup`/`Record`/`Execute`/`GetVar` drive it.
  - `Subscribe` streams the channel's events (`CHANNEL_ANSWER`, `DTMF`,
    `CHANNEL_HANGUP_COMPLETE`, ...). The event channel is advisory: a handler
    that stops reading drops the oldest event and the count is reported, never
    blocking the reader.
  - `MaxSessions`背压: connections beyond the cap are accepted and closed
    immediately so FreeSWITCH fails the call instead of the process growing.
  - `SessionTimeout` releases a call whose handler is stuck.
  - Works with the dialplan form `<action application="socket"
    data="10.0.0.9:8084 async full"/>`; the `async`/`full` flags are reported
    back in the first frame.

### Fixed

- Inbound event frames put their headers in the body (`text/event-plain` is a
  percent-encoded header list, `text/event-json` is JSON). The codec now merges
  them, so `Event-Name` and friends are populated.
- `Call.Hangup` no longer closes the socket immediately, so trailing events
  (`CHANNEL_HANGUP_COMPLETE`) are delivered; the socket is closed by FreeSWITCH
  or by `SessionTimeout`.

### Testing

- 21 new unit tests, including a real captured `connect` reply (9 KB, 189
  channel variables) used as the codec fixture.
- `scripts/inbound-live.sh` — end-to-end: dialplan → server → answer → DTMF →
  hangup → trailing event, 8 assertions.
- `scripts/inbound-load.sh` — 50 concurrent calls: zero lost, zero dropped
  events, goroutines return to baseline; backpressure verified with a cap of 5.

## [1.1.0] - 2026-12-03

### Added

- **`esl.Cluster` — multi-node placement and failover.** One process manages
  several FreeSWITCH nodes; each node is still an ordinary `Pool`, so
  reconnect, heartbeat, the slot watchdog and the split event plane all apply
  per node.
  - Policies: `RoundRobin` (default), `LeastActive`, `HashKey`, `Priority`.
  - `Node.Routes` + `ClusterConfig.RouteRules`: business code passes a phone
    number and never names a trunk. Longest-prefix matching resolves the route;
    nodes that do not declare it are filtered out, and an unmatched explicit
    route fails with `ErrRouteUnavailable` instead of dialling the wrong carrier.
  - `RouteGateway` / `RouteUser` / `RouteLoopback` builders for the dial string.
  - `ClusterStats`: per-node `PoolStats` plus `Placements`, `Failovers`,
    `UncertainCalls`, `RouteMismatches`.
  - `RefreshRoutes` cross-checks declared routes against `api sofia status` at
    start-up; mismatches are reported, never used for routing.

- **`ErrCallUncertain` — the no-double-dial guarantee.** An originate whose
  reply never arrives (timeout, cancellation) may already have dialled the
  customer. `Cluster.Originate` classifies that case as *unknown*, returns
  `ErrCallUncertain`, counts it in `UncertainCalls`, and **never retries on
  another node**. Only failures that provably happened before the command
  reached FreeSWITCH (write failure, closed connection) trigger a node switch.

### Testing

- 118 test functions; `policy.go` and `failover.go` at 100% statement coverage.
- `scripts/cluster-test.sh`: two FreeSWITCH containers + four softphones; six
  live cases including `UncertainDoesNotDoubleDial`, which asserts that the
  healthy node's channel count does not move when an originate goes unanswered.
- Existing 25 single-pool live cases still pass unchanged.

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

[Unreleased]: https://github.com/ApocalypseJiaWei/aether/compare/v1.4.0...HEAD
[1.4.0]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.4.0
[1.3.3]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.3.3
[1.3.2]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.3.2
[1.3.1]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.3.1
[1.3.0]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.3.0
[1.2.1]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.2.1
[1.2.0]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.2.0
[1.1.0]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.1.0
[1.0.1]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.0.1
[1.0.0]: https://github.com/ApocalypseJiaWei/aether/releases/tag/v1.0.0

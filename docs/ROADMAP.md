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

## v1.2.0 — operational polish

- Prometheus/OpenTelemetry exporter package (`esl/metrics`) for `PoolStats`.
- Call-level retry helpers that respect the failover safety boundary above.
- Optional state reconciliation helper after reconnect
  (`show channels as json` → diff against local state).

## Out of scope (by design)

- **Answering inbound calls via ESL inbound socket** — use FreeSWITCH's
  `socket` application plus a dedicated listener; Aether stays an ESL client.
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

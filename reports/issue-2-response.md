# Issue #2 回复（可直接粘贴到 GitHub）

> 该 token 没有 Issues: write 权限，无法代发。以下是准备好正文，粘贴后点 Close。

---

Fixed in **v1.0.1** (commit `e215673`) and present in the current **v1.2.0**.

## What changed in `Pool.Stats()`

- `ConnCount` / `ReadyConns` now count **command-plane slots only**.
- `EventConns` is set from `config.EventSize`; `ReadyEventConns` counts live
  event-plane connections.
- Split pools now require **both planes** to be healthy for `Ready`: a pool that
  can dial but cannot receive events would otherwise hand out calls that never
  produce an event.
- Event-plane `CachedEvents` / `EventsReceived` / `FSVersion` are merged into the
  aggregate.

Your reproduction now yields the documented values — with `Size: 2, EventSize: 1`:
`ConnCount == 2`, `EventConns == 1`, `ReadyConns <= 2`, `ReadyEventConns == 1`.

## Regression test

`TestPoolStatsSplitsPlanes` (esl/pool_internal_test.go) asserts both planes and
that `Ready` flips to false when the event plane is down:

```bash
go test ./esl/ -run TestPoolStatsSplitsPlanes -v
```

## Note for consumers

If you worked around this by deriving the event-plane size from config (as at
least one downstream service did), you can now read
`Stats().ReadyEventConns` directly.

`WaitReady` still only guarantees "at least one command connection + the event
plane usable" — the remaining connections are dialled asynchronously, so assert
steady state by polling `Stats()` rather than immediately after `WaitReady`.

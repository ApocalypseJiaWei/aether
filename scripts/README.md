# scripts/

Developer tooling for the lab and for release gates. **None of this is needed to
use the library** — it exists so that protocol and concurrency claims can be
reproduced instead of taken on faith.

Everything runs against Docker with a FreeSWITCH image and a softphone image. The
defaults are generic (`freeswitch`, `aether-baresip:1`) and every one of them can
be overridden through environment variables, so the scripts are not tied to a
particular machine.

| Script | What it proves | Key env vars |
|---|---|---|
| `docs-check.sh` | docs match code: links, identifiers, scripts, versions, no private info | — |
| `inbound-live.sh` | inbound call end-to-end: dialplan → server → answer → DTMF → hangup tail (8 assertions) | `FS_CONTAINER`, `BARESIP_IMAGE` |
| `inbound-tls-live.sh` | TLS path: FreeSWITCH → plaintext → proxy → TLS → server, plus a plaintext negative probe | `FS_CONTAINER` |
| `inbound-load.sh` | N concurrent real calls: no loss, no leak, back-pressure at `MaxSessions` | `CALLS`, `HOLD`, `MAX_SESSIONS` |
| `inbound-soak.sh` | sustained load: goroutines and heap stay flat | `DURATION`, `BATCH`, `INTERVAL` |
| `inbound-capture/main.go` | byte-level capture of FreeSWITCH's `connect` frame (used to build the test fixture) | — |
| `inbound-demo/main.go` | minimal handler used by the scripts above; also a plaintext→TLS proxy and a plaintext probe | — |
| `sip-test.sh` / `live-test.sh` | v1.0.x softphone suites (25 cases) | `FS_CONTAINER`, `FS_ADDR` |
| `cluster-test.sh` | two-node cluster: placement, failover, no double dial | — |
| `lab-up.sh` | starts the FreeSWITCH + softphone lab | — |

Requirements: Docker, Go (any 1.23+ toolchain), and a FreeSWITCH image that
exposes ESL. The scripts assume they may create and remove containers named
after the script; they clean up after themselves, including dialplan entries they
install.

## Why the scripts are in the repo

The protocol details that matter (`connect` first, event headers inside the body,
the hangup tail) were not guessable from documentation alone. Keeping the capture
tool and the assertions in-tree means the next person can re-verify them against a
different FreeSWITCH build in minutes:

```bash
FS_CONTAINER=my-fs ./scripts/inbound-live.sh
```

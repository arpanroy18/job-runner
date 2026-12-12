# jr — Tailscale-ready distributed job runner with Google Prequal

A small compute-cluster-in-a-binary: one scheduler, N workers across a Tailscale
mesh (or localhost/LAN), one CLI. Zero external dependencies — C++20, POSIX
sockets, threads. Works on both Linux and macOS.

![demo](demo.gif)

```
                                Tailscale Mesh (100.64.0.0/10 | MagicDNS)
   jr submit ──▶ ┌────────────┐ ◀── heartbeats + Assign/Kill/LogData ──┐
   jr prequal ─▶ │  scheduler │ ◀── direct async/sync Prequal probes ──┼─┐
     jr top  ──▶ │  (schedd)  │                                        │ │
                 └─────┬──────┘                                        │ │
                       │         ┌───────────┐   ┌───────────┐   ┌─────┴─┴───┐
                       └────────▶│ worker a  │   │ worker b  │   │ worker …  │
                                 │(PrequalSrv│   │(PrequalSrv│   │(PrequalSrv│
                                 │ + probe)  │   │ + probe)  │   │ + probe)  │
                                 └───────────┘   └───────────┘   └───────────┘
```

## Build

```sh
cmake -B build && cmake --build build   # or: make
ctest --test-dir build --output-on-failure   # or: make test
```

## Quick Start (Tailscale Mesh)

```sh
# 1. Inspect local Tailscale status, IPs, and peers
./jr tailscale

# 2. Start scheduler bound to the Tailscale interface with optional token auth
export JR_TOKEN="shared-secret"
./jr schedd --tailscale --tailscale-only --port 7890 --state-dir ~/.jr

# 3. Start workers on any machine in the tailnet (auto-discovers scheduler via --discover)
./jr worker --discover --tailscale
#    or explicit MagicDNS / IPv4 / IPv6:
./jr worker --addr sched-box.tail12345.ts.net:7890 --tailscale \
            --cpus 8 --mem 16G --gpus 1 --label gpu=v100

# 4. Submit jobs (workers auto-label ts.ip, ts.host, ts.os, ts.relay, ts.tag)
./jr submit --require ts.os=linux -- ./train.py --epochs 10
./jr submit --name download -- sh -c 'fetch data'
./jr submit --name train --after j-1 --require gpu=v100 --limit --mem 8G -- ./train.py

# 5. Inspect cluster, Prequal probe pool, and jobs
./jr workers       # shows Tailscale peer, RIF, median latency, probe RTT, labels
./jr prequal       # shows Prequal config, theta_rif, b_reuse, probe pool & eviction stats
./jr list          # job table
./jr info j-3      # detail incl. placement decision, exec time, output tail
./jr logs j-3 -f   # stream live output
./jr wait j-3      # block until terminal; exit code mirrors the job's
./jr cancel j-3
./jr drain w-2     # stop new assignments on w-2 (undrain to resume)
./jr stats
./jr top           # live dashboard
```

Global flags: `--addr host:port` (`[ipv6]:port` supported) or `$JR_ADDR` (default `127.0.0.1:7890`),
`--token SECRET` or `$JR_TOKEN`, `--discover [--discover-tag TAG]`.

## Scheduling: Google Prequal (NSDI '24)

Instead of static availability or CPU-utilization balancing (WRR / best-fit), `jr`
uses **Prequal** (*Probing to Reduce Queuing and Latency*, Wydrowski et al., NSDI '24)
by default.

### Worker-side (`PrequalServer`)
- Tracks exact instantaneous **requests-in-flight (RIF)** counter (incremented immediately on task arrival).
- Maintains O(1) per-RIF-bucket circular buffers of recent completed task execution latencies.
- When probed, reports exact `rif` and the **median** execution latency at (or near) the current RIF, plus a sliding-window `error_rate` for sinkhole aversion.

### Scheduler-side (`PrequalClient`)
- **Async mode** (default, `--policy prequal`): maintains a bounded probe pool (`m = 16`) updated off the critical dispatch path by a background prober thread.
- **Sync mode** (`--policy prequal-sync`): issues `d` concurrent probes per decision (default `3`), waits for quorum (`d - 1`), and applies the same HCL rule.
- **Direct + fallback probing**: probes workers over a dedicated persistent `TCP_NODELAY` probe socket (not head-of-line blocked behind log streams or 48 KB task results) and transparently falls back to the control channel if direct probing is blocked by a firewall or disabled (`--probe-port -1`).
- **Hot-Cold Lexicographic (HCL) rule**: tracks the empirical RIF distribution and classifies probes exceeding quantile `Q_RIF` (default `0.84` ≈ 2⁻⁰·²⁵) as *hot* and the rest as *cold*:
  - If all eligible probes are *hot*: pick the lowest **RIF**.
  - Otherwise: pick the *cold* probe with the lowest **effective latency** (server median + optional Tailscale probe RTT).
  - Boundary modes: `Q_RIF = 0` → pure RIF control; `Q_RIF = 1` → pure latency control; `Q_RIF = 0.999` → max-tied replicas marked hot.
- **Probe pool management**:
  - Sampling uniformly at random without replacement (avoids thundering herd).
  - Fractional `r_probe` and `r_remove` with deterministic rounding.
  - Dynamic reuse budget via Equation (1) with randomized rounding and small-cluster guard.
  - Overuse compensation (increments local RIF when reusing a probe).
  - All four removal mechanisms: overflow (oldest), reuse budget exhausted, age timeout (`--prequal-max-age-ms`), and periodic removal alternating between **oldest** and **reversed-HCL worst**.
  - Pool occupancy `< 2` falls back to uniform random selection among eligible workers.
- **Sinkhole aversion**: excludes workers whose recent non-cancelled error rate exceeds `--prequal-error-threshold` (default `0.5`) when healthy alternatives exist; idle probes continue sampling so recovered workers re-enter service.
- **Legacy modes**: `--policy bestfit` (least-free-CPU) and `--policy random` remain available for comparison.

### Key Flags

Scheduler (`jr schedd`):
- `--bind <ip|any|tailscale>` — bind interface (default: dual-stack all)
- `--tailscale` — auto-bind to local Tailscale IP (`100.64.0.0/10` or `fd7a:115c:a1e0::/48`) and enrich peer metadata
- `--tailscale-only` — reject connections from peers outside Tailscale and loopback CIDRs
- `--token SECRET` (or `$JR_TOKEN`) — require constant-time verified shared-secret handshake on all control and direct-probe connections
- `--heartbeat-timeout MS` — dead-worker timeout (default `10000` for Tailscale/DERP jitter)
- `--policy prequal|prequal-sync|bestfit|random` (default `prequal`)
- `--prequal-r-probe F` (default `3.0`), `--prequal-r-remove F` (default `1.0`)
- `--prequal-q-rif F` (default `0.8409`), `--prequal-pool-size N` (default `16`)
- `--prequal-max-age-ms N` (default `2000`), `--prequal-delta F` (default `1.0`)
- `--prequal-probe-timeout-ms N` (default `500`), `--prequal-idle-ms N` (default `500`)
- `--prequal-sync-d N` (default `3`), `--prequal-sync-wait N` (default `0` → `d-1`)
- `--prequal-net-latency 0|1` (default `1`, include Tailscale RTT in effective latency)
- `--prequal-error-threshold F` (default `0.5`)

Worker (`jr worker`):
- `--tailscale` — bind direct probe listener to local Tailscale IP
- `--probe-port N` — `0` = ephemeral (default), `-1` = control-channel probing only
- `--probe-host H` — override advertised host/IP for direct probes
- `--heartbeat-ms N` (default `2000`)
- `--no-reconnect` — exit on disconnect instead of exponential-backoff reconnect (1s..30s)
- `--no-ts-labels` — disable automatic `ts.*` labels

## Tests

```sh
# Unit tests: PrequalServer, PrequalClient (HCL, Eq.1, removals, sinkholes, sync),
#             Tailscale CIDR/JSON/discovery helpers, IPv6 addr parsing, auth
make test

# End-to-end cluster integration test:
# async Prequal, sync Prequal, control-channel probe fallback, token auth,
# --tailscale-only guard, heterogeneous routing, DAG deps, labels, reconnect
bash scripts/test_cluster.sh
```

## Design Notes

- **Wire protocol.** Length-prefixed TCP frames: `u32be len | u8 type | payload` with `\x1f` / `\x1e` delimiters. Supports optional `Auth`/`AuthAck` preamble and `ProbeReq`/`ProbeResp` messages.
- **Locking.** Dedicated async prober thread and sync dispatch loop never hold the scheduler mutex during network I/O; direct probes use persistent `TCP_NODELAY` sockets guarded per worker.
- **Persistence.** Append-only line journal (`src/sched/journal.*`) with replay and compaction.
- **Tailscale security.** Combine `--tailscale --tailscale-only` with `--token` (and Tailscale ACLs) for defense-in-depth on shared tailnets.
- **Portability.** Builds cleanly on Linux (`sysinfo`, `TCP_KEEPIDLE`, `MSG_NOSIGNAL`) and macOS (`sysctlbyname`, `TCP_KEEPALIVE`, `SO_NOSIGPIPE`).

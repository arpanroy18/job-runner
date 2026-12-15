# jr

A small distributed job runner in C++20 for running jobs across machines on a Tailscale mesh or local network. One scheduler manages the queue and tracks workers. Workers execute tasks and respond to probes. Everything runs through one binary, including the CLI.

Zero external dependencies: C++20, POSIX sockets, pthreads. Builds on Linux and macOS with CMake or `make`.

![demo](demo.gif)

```
                     Tailscale mesh or LAN
   jr submit  --> ┌────────────┐ <-- heartbeats + results --┐
   jr prequal --> │  scheduler │                            │
   jr top     --> │  (schedd)  │ <-- Prequal probes --------┼─┐
                  └─────┬──────┘                            │ │
                 assign │                                   │ │
                  ┌─────▼─────┐   ┌───────────┐   ┌─────────┴─┴─┐
                  │ worker a  │   │ worker b  │   │ worker ...  │
                  └───────────┘   └───────────┘   └─────────────┘
```

## Build and Test

```sh
cmake -B build && cmake --build build
ctest --test-dir build --output-on-failure

# or with make
make
make test
bash scripts/test_cluster.sh
```

## Usage

```sh
# inspect local Tailscale status and peers
./jr tailscale

# scheduler bound to Tailscale, accepting only Tailscale or loopback peers
export JR_TOKEN="shared-secret"
./jr schedd --tailscale --tailscale-only --port 7890 --state-dir ~/.jr

# workers (auto-discover scheduler on the tailnet)
./jr worker --discover --tailscale
./jr worker --addr sched-box.tail12345.ts.net:7890 --tailscale \
            --cpus 8 --mem 16G --gpus 1 --label gpu=v100

# submit jobs (workers auto-label ts.ip, ts.host, ts.os, ts.relay, ts.tag)
./jr submit -- ./train.py --epochs 10
./jr submit --name download -- sh -c 'fetch data'
./jr submit --name train --after j-1 --require gpu=v100 --limit --mem 8G -- ./train.py

# inspect and manage
./jr workers       # worker table with Tailscale peer, RIF, latency, RTT
./jr prequal       # probe pool, thresholds, pick and eviction counters
./jr list          # job table
./jr info j-3      # detail, placement reason, exec time, output tail
./jr logs j-3 -f   # stream live output
./jr wait j-3      # block until terminal; exit code mirrors the job
./jr cancel j-3
./jr drain w-2     # stop new assignments (undrain to resume)
./jr stats
./jr top
```

Global flags: `--addr host:port` (`[ipv6]:port` supported) or `$JR_ADDR` (default `127.0.0.1:7890`), `--token SECRET` or `$JR_TOKEN`, `--discover [--discover-tag TAG]`.

## Scheduling (Prequal)

By default, `schedd` uses Google's Prequal algorithm (NSDI '24) instead of best-fit CPU placement.

Each worker runs a small `PrequalServer` that tracks two signals:

- **RIF**: exact count of tasks currently in flight, incremented as soon as `Assign` arrives.
- **Latency**: median execution time of recent tasks that started at or near the current RIF, stored in O(1) per-RIF ring buffers.

The scheduler keeps a bounded probe pool (`m = 16`) updated by a background prober thread off the dispatch path. Probes run over a dedicated persistent `TCP_NODELAY` socket to each worker and fall back to the control channel if direct probing is blocked or disabled (`--probe-port -1`).

When placing a job across eligible workers (alive, not draining, fits CPU/mem/GPU and `--require` labels):

1. Probes are labeled `cold` or `hot` using quantile `Q_RIF` (default `0.84`) of recent RIF values.
2. If any eligible probe is `cold`, pick the `cold` worker with the lowest effective latency (server median + optional probe RTT).
3. If all eligible probes are `hot`, pick the one with the lowest RIF.
4. If fewer than 2 eligible probes are in the pool, fall back to a random eligible worker.

When a probe is reused, its local RIF is incremented immediately. Probes are evicted on pool overflow, reuse budget exhaustion (Eq. 1 with a small-cluster guard when `n <= m`), age timeout, or periodic cleanup alternating between oldest and reversed-HCL worst. Workers with high recent non-cancelled error rates are skipped when healthy workers exist.

Other policies remain available with `--policy prequal-sync`, `--policy bestfit`, and `--policy random`.

## Flags

Scheduler (`jr schedd`):

- `--bind <ip|any|tailscale>`, `--tailscale`, `--tailscale-only`
- `--token SECRET` (or `$JR_TOKEN`)
- `--heartbeat-timeout MS` (default `10000`)
- `--policy prequal|prequal-sync|bestfit|random` (default `prequal`)
- `--prequal-r-probe F` (`3.0`), `--prequal-r-remove F` (`1.0`), `--prequal-q-rif F` (`0.8409`)
- `--prequal-pool-size N` (`16`), `--prequal-max-age-ms N` (`2000`), `--prequal-delta F` (`1.0`)
- `--prequal-probe-timeout-ms N` (`500`), `--prequal-idle-ms N` (`500`)
- `--prequal-sync-d N` (`3`), `--prequal-sync-wait N` (`0` means `d - 1`)
- `--prequal-net-latency 0|1` (`1`), `--prequal-error-threshold F` (`0.5`)

Worker (`jr worker`):

- `--tailscale`, `--probe-port N` (`0` ephemeral, `-1` control channel only), `--probe-host H`
- `--heartbeat-ms N` (`2000`), `--no-reconnect`, `--no-ts-labels`
- `--cpus N`, `--mem V`, `--gpus N`, `--name S`, `--label K=V`

## Design Notes

- **Wire protocol.** Length-prefixed TCP frames: `u32be len | u8 type | payload`. Fields use `0x1f` and inner lists use `0x1e`. Supports optional `Auth`/`AuthAck` preamble and `ProbeReq`/`ProbeResp` frames. Field values cannot contain either separator byte.
- **Jobs and failures.** `--after` holds a job in `blocked` until dependencies reach `done`. Nonzero exits retry with linear backoff (`runs * 2s`) up to `--retries`. Workers silent past `--heartbeat-timeout` are marked lost and their jobs are requeued. Workers reconnect with exponential backoff (1s to 30s) when the connection drops.
- **Limits and kills.** `--limit` sets `RLIMIT_AS` on the child. Each task calls `setsid`, so `jr cancel` sends `SIGKILL` to the whole process group.
- **Journal.** Append-only text file storing `S` (submit), `T` (state transition), and `W` (id watermark) lines. Replayed on startup and compacted on clean shutdown and every ~5,000 lines.
- **Logs.** `jr logs -f` tails the worker's spool file and relays chunks through the scheduler. The last 48 KB are saved with the result for `jr info`.

## Limits

Without Tailscale or `--token`, the protocol has no encryption or authentication. Pair `--tailscale --tailscale-only` with `--token` and Tailscale ACLs on shared tailnets. `RLIMIT_AS` counts virtual address space, so mmap-heavy runtimes may need a larger `--mem` than their RSS suggests. Live `logs -f` can drop a trailing line in the race between exit and flush; the stored 48 KB tail is complete.

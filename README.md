# ProbeQ

A small distributed job runner in C++20 for running jobs across machines on a Tailscale mesh or local network. One binary runs as the scheduler, worker, or CLI. Zero external dependencies (POSIX sockets, pthreads), builds on Linux and macOS.

![demo](demo.gif)

```
   probeq submit  --> ┌────────────┐ <-- heartbeats + results --┐
   probeq prequal --> │  scheduler │                            │
   probeq top     --> │  (schedd)  │ <-- Prequal probes --------┼─┐
                  └─────┬──────┘                            │ │
                 assign │                                   │ │
                  ┌─────▼─────┐   ┌───────────┐   ┌─────────┴─┴─┐
                  │ worker a  │   │ worker b  │   │ worker ...  │
                  └───────────┘   └───────────┘   └─────────────┘
```

## Build

```sh
cmake -B build && cmake --build build   # or: make
ctest --test-dir build --output-on-failure   # or: make test
bash scripts/test_cluster.sh
```

## Usage

```sh
# Tailscale status and peers
./probeq tailscale

# scheduler
export PROBEQ_TOKEN="shared-secret"
./probeq schedd --tailscale --tailscale-only --port 7890 --state-dir ~/.probeq

# workers
./probeq worker --discover --tailscale
./probeq worker --addr sched-box.tail12345.ts.net:7890 --tailscale \
            --cpus 8 --mem 16G --gpus 1 --label gpu=v100

# submit jobs
./probeq submit -- ./train.py --epochs 10
./probeq submit --name train --after j-1 --require gpu=v100 --limit --mem 8G -- ./train.py

# inspect and manage
./probeq workers
./probeq prequal
./probeq list
./probeq info j-3
./probeq logs j-3 -f
./probeq wait j-3
./probeq cancel j-3
./probeq drain w-2     # undrain to resume
./probeq stats
./probeq top
```

Global flags: `--addr host:port` or `$PROBEQ_ADDR` (default `127.0.0.1:7890`), `--token SECRET` or `$PROBEQ_TOKEN`, `--discover [--discover-tag TAG]`.

## Scheduling

Default policy is Google's **Prequal** (NSDI '24), replacing best-fit CPU placement. Workers report their in-flight count (`RIF`) and recent median latency over lightweight probes. The scheduler keeps a small async probe pool, marks probes `cold` or `hot` by RIF quantile (`--prequal-q-rif`, default `0.84`), and picks:

- the lowest-latency `cold` worker (server median + optional probe RTT), or
- the lowest-RIF worker if all eligible probes are `hot`.

Switch policies with `--policy prequal|prequal-sync|bestfit|random`.

## Key Flags

`probeq schedd`:
- `--bind <ip|any|tailscale>`, `--tailscale`, `--tailscale-only`, `--token SECRET`
- `--heartbeat-timeout MS` (default `10000`)
- `--policy`, `--prequal-r-probe`, `--prequal-r-remove`, `--prequal-q-rif`, `--prequal-pool-size`, `--prequal-max-age-ms`, `--prequal-net-latency 0|1`, `--prequal-error-threshold`

`probeq worker`:
- `--tailscale`, `--probe-port N` (`-1` for control channel only), `--probe-host H`
- `--heartbeat-ms N` (default `2000`), `--no-reconnect`, `--no-ts-labels`
- `--cpus N`, `--mem V`, `--gpus N`, `--name S`, `--label K=V`

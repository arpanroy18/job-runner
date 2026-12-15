# jr

A small distributed job runner in C++20 for running jobs across machines on a Tailscale mesh or local network. One binary runs as the scheduler, worker, or CLI. Zero external dependencies (POSIX sockets, pthreads), builds on Linux and macOS.

![demo](demo.gif)

```
   jr submit  --> ┌────────────┐ <-- heartbeats + results --┐
   jr prequal --> │  scheduler │                            │
   jr top     --> │  (schedd)  │ <-- Prequal probes --------┼─┐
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
./jr tailscale

# scheduler
export JR_TOKEN="shared-secret"
./jr schedd --tailscale --tailscale-only --port 7890 --state-dir ~/.jr

# workers
./jr worker --discover --tailscale
./jr worker --addr sched-box.tail12345.ts.net:7890 --tailscale \
            --cpus 8 --mem 16G --gpus 1 --label gpu=v100

# submit jobs
./jr submit -- ./train.py --epochs 10
./jr submit --name train --after j-1 --require gpu=v100 --limit --mem 8G -- ./train.py

# inspect and manage
./jr workers
./jr prequal
./jr list
./jr info j-3
./jr logs j-3 -f
./jr wait j-3
./jr cancel j-3
./jr drain w-2     # undrain to resume
./jr stats
./jr top
```

Global flags: `--addr host:port` or `$JR_ADDR` (default `127.0.0.1:7890`), `--token SECRET` or `$JR_TOKEN`, `--discover [--discover-tag TAG]`.

## Scheduling

Default policy is Google's **Prequal** (NSDI '24), replacing best-fit CPU placement. Workers report their in-flight count (`RIF`) and recent median latency over lightweight probes. The scheduler keeps a small async probe pool, marks probes `cold` or `hot` by RIF quantile (`--prequal-q-rif`, default `0.84`), and picks:

- the lowest-latency `cold` worker (server median + optional probe RTT), or
- the lowest-RIF worker if all eligible probes are `hot`.

Switch policies with `--policy prequal|prequal-sync|bestfit|random`.

## Key Flags

`jr schedd`:
- `--bind <ip|any|tailscale>`, `--tailscale`, `--tailscale-only`, `--token SECRET`
- `--heartbeat-timeout MS` (default `10000`)
- `--policy`, `--prequal-r-probe`, `--prequal-r-remove`, `--prequal-q-rif`, `--prequal-pool-size`, `--prequal-max-age-ms`, `--prequal-net-latency 0|1`, `--prequal-error-threshold`

`jr worker`:
- `--tailscale`, `--probe-port N` (`-1` for control channel only), `--probe-host H`
- `--heartbeat-ms N` (default `2000`), `--no-reconnect`, `--no-ts-labels`
- `--cpus N`, `--mem V`, `--gpus N`, `--name S`, `--label K=V`

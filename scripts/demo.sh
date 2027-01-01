#!/usr/bin/env bash
# Scripted demo: boots a local cluster (schedd + 2 workers) and runs a small
# job pipeline. Used to produce demo.gif via asciinema + agg:
#   asciinema rec -c "bash scripts/demo.sh" --cols 100 --rows 30 demo.cast
#   agg demo.cast demo.gif
set -u
cd "$(dirname "$0")/.."
export PROBEQ_ADDR=127.0.0.1:7899
export PROBEQ_STATE="$(mktemp -d)/probeq"
PROBEQ=./build/probeq

say() { printf '\n\033[1m$ %s\033[0m\n' "$1"; sleep 0.9; }
run() { say "$1"; eval "$1"; sleep 1; }
runq() { printf '\n\033[1m$ %s\033[0m\n' "$1"; eval "$1"; sleep 0.4; }

$PROBEQ schedd --port 7899 >/dev/null 2>&1 &
$PROBEQ worker --cpus 2 --mem 2G --name node-a --label zone=a >/dev/null 2>&1 &
$PROBEQ worker --cpus 4 --mem 4G --gpus 1 --name node-b --label zone=b --label gpu=v100 >/dev/null 2>&1 &
sleep 1.2

run "$PROBEQ workers"
runq "$PROBEQ submit --name download -- sh -c 'sleep 4; echo data ready'"
runq "$PROBEQ submit --name preprocess --after j-1 --cpus 2 -- sh -c 'echo cleaning; sleep 1'"
runq "$PROBEQ submit --name train --after j-2 --require gpu=v100 -- sh -c 'for e in 1 2 3; do echo epoch \$e; sleep 0.7; done'"
run "$PROBEQ list"
sleep 4
run "$PROBEQ logs j-3 -f"
run "$PROBEQ wait j-3"
run "$PROBEQ stats"

kill %1 %2 %3 2>/dev/null
printf '\ndone.\n'
sleep 1

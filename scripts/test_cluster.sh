#!/usr/bin/env bash
# End-to-end cluster integration test for jr (Prequal + Tailscale-ready features).
set -euo pipefail

cd "$(dirname "$0")/.."
JR="${JR_BIN:-./build/jr}"
TMP="$(mktemp -d)"
PIDS=()

cleanup() {
    for pid in "${PIDS[@]:-}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    rm -rf "$TMP"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }
assert_contains() {
    local haystack="$1" needle="$2" msg="${3:-}"
    if [[ "$haystack" != *"$needle"* ]]; then
        echo "FAIL: $msg (missing '$needle')" >&2
        echo "--- output ---" >&2
        echo "$haystack" >&2
        exit 1
    fi
}

echo "[1/5] Testing async Prequal + token auth + --tailscale-only + DAG/labels..."
export JR_ADDR="127.0.0.1:17891"
export JR_STATE="$TMP/s1"
export JR_TOKEN="test-secret-123"

"$JR" schedd --bind 127.0.0.1 --port 17891 --tailscale-only --state-dir "$TMP/s1" \
    --policy prequal --prequal-r-probe 3 --prequal-idle-ms 150 --prequal-max-age-ms 3000 \
    >"$TMP/s1.log" 2>&1 &
PIDS+=($!)

sleep 0.4

# Unauthenticated CLI must fail.
if JR_TOKEN="wrong" "$JR" stats >/dev/null 2>&1; then
    fail "wrong token should be rejected"
fi
if JR_TOKEN="" "$JR" stats >/dev/null 2>&1; then
    fail "missing token should be rejected"
fi

# Start two workers: w1 (direct probe), w2 (control-channel probe fallback).
"$JR" worker --cpus 4 --mem 4G --name fast-node --label tier=fast --heartbeat-ms 500 \
    >"$TMP/w1.log" 2>&1 &
PIDS+=($!)
"$JR" worker --cpus 4 --mem 4G --name ctrl-node --label tier=ctrl --probe-port -1 --heartbeat-ms 500 \
    >"$TMP/w2.log" 2>&1 &
PIDS+=($!)

sleep 0.8

STATS="$("$JR" stats)"
assert_contains "$STATS" "policy: prequal" "stats policy"
assert_contains "$STATS" "workers: 2 up" "two workers up"

WORKERS="$("$JR" workers)"
assert_contains "$WORKERS" "fast-node" "worker 1 listed"
assert_contains "$WORKERS" "ctrl-node" "worker 2 listed"
assert_contains "$WORKERS" "RIF" "RIF header present"

PQ="$("$JR" prequal)"
assert_contains "$PQ" "auth: token" "prequal auth mode"
assert_contains "$PQ" "tailscale-only: yes" "prequal tailscale-only"
assert_contains "$PQ" "PROBE POOL:" "prequal probe pool table"

# Submit DAG + label constraint.
"$JR" submit --name step1 --require tier=fast -- sh -c 'echo step1-ok' >/dev/null
"$JR" submit --name step2 --after j-1 --require tier=ctrl -- sh -c 'echo step2-ok' >/dev/null
"$JR" wait j-2 >/dev/null || fail "j-2 failed"

INFO1="$("$JR" info j-1)"
assert_contains "$INFO1" "placement: prequal/" "info shows prequal placement"
assert_contains "$INFO1" "exec time:" "info shows worker exec time"
assert_contains "$INFO1" "step1-ok" "j-1 output"

INFO2="$("$JR" info j-2)"
assert_contains "$INFO2" "step2-ok" "j-2 output"

# Run a small batch and verify direct + fallback probes succeed.
for i in $(seq 1 6); do
    "$JR" submit --name "batch-$i" -- sh -c 'sleep 0.05; echo done' >/dev/null
done
for i in $(seq 3 8); do
    "$JR" wait "j-$i" >/dev/null || fail "j-$i failed"
done

PQ2="$("$JR" prequal)"
assert_contains "$PQ2" "ok=" "prequal recorded ok probes"
echo "  ok  async Prequal + token auth + --tailscale-only + probe fallback"

echo "[2/5] Testing Prequal sync mode (--policy prequal-sync)..."
export JR_ADDR="127.0.0.1:17892"
export JR_STATE="$TMP/s2"
"$JR" schedd --bind 127.0.0.1 --port 17892 --state-dir "$TMP/s2" \
    --policy prequal-sync --prequal-sync-d 2 --prequal-sync-wait 2 \
    >"$TMP/s2.log" 2>&1 &
PIDS+=($!)
sleep 0.4

"$JR" worker --cpus 2 --mem 2G --name sync-a >"$TMP/wa.log" 2>&1 &
PIDS+=($!)
"$JR" worker --cpus 2 --mem 2G --name sync-b >"$TMP/wb.log" 2>&1 &
PIDS+=($!)
sleep 0.5

"$JR" submit --name sync-job -- sh -c 'echo sync-ok' >/dev/null
"$JR" wait j-1 >/dev/null || fail "sync-job failed"
SINFO="$("$JR" info j-1)"
assert_contains "$SINFO" "prequal-sync/" "sync placement reason"
assert_contains "$SINFO" "sync-ok" "sync job output"
echo "  ok  prequal-sync mode"

echo "[3/5] Testing legacy policies (bestfit + random)..."
export JR_ADDR="127.0.0.1:17893"
export JR_STATE="$TMP/s3"
"$JR" schedd --bind 127.0.0.1 --port 17893 --state-dir "$TMP/s3" \
    --policy bestfit >"$TMP/s3.log" 2>&1 &
PIDS+=($!)
sleep 0.3
"$JR" worker --cpus 2 --mem 2G --name bf-w --no-reconnect >"$TMP/wbf.log" 2>&1 &
PIDS+=($!)
sleep 0.4
"$JR" submit -- sh -c 'echo bf-ok' >/dev/null
"$JR" wait j-1 >/dev/null || fail "bestfit job failed"
assert_contains "$("$JR" info j-1)" "placement: bestfit" "bestfit placement"
echo "  ok  legacy bestfit policy"

echo "[4/5] Testing worker auto-reconnect across scheduler restart..."
export JR_ADDR="127.0.0.1:17894"
export JR_STATE="$TMP/s4"
"$JR" schedd --bind 127.0.0.1 --port 17894 --state-dir "$TMP/s4" >"$TMP/s4a.log" 2>&1 &
S4_PID=$!
PIDS+=($S4_PID)
sleep 0.3
"$JR" worker --cpus 2 --mem 2G --name reconn-w >"$TMP/wr.log" 2>&1 &
PIDS+=($!)
sleep 0.4
kill "$S4_PID" 2>/dev/null || true
wait "$S4_PID" 2>/dev/null || true
sleep 0.3
"$JR" schedd --bind 127.0.0.1 --port 17894 --state-dir "$TMP/s4" >"$TMP/s4b.log" 2>&1 &
PIDS+=($!)
sleep 2.2
"$JR" submit -- sh -c 'echo reconn-ok' >/dev/null
"$JR" wait j-1 >/dev/null || fail "reconnected worker job failed"
assert_contains "$("$JR" info j-1)" "reconn-ok" "reconnected worker ran job"
echo "  ok  worker auto-reconnect"

echo "[5/5] Testing jr tailscale command..."
TS_OUT="$("$JR" tailscale)"
assert_contains "$TS_OUT" "tailscale" "jr tailscale outputs status"
echo "  ok  jr tailscale command"

echo "All cluster integration tests passed."

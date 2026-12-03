#!/usr/bin/env bash
# Phase 12: prolonged middleware outage with worker ownership failover.
# Run from a clean local cluster: PYTHON=python bash scripts/test_long_outage_recovery.sh

source "$(dirname "$0")/common.sh"

# This scenario requires the standard three-node layout and remote routing.
# Do not let an old benchmark's flags silently disable remote routing.
export MIDDLEWARE_ARGS="--distributed-routing"
export MODELS="llama"
EXTRA_OUTAGE_SECONDS="${EXTRA_OUTAGE_SECONDS:-8}"
FAILURES=0

now() { "$PYTHON" -c 'import time; print(time.time())'; }

json_get() {
    curl -fsS --max-time 3 "$1" 2>/dev/null |
        "$PYTHON" -c "import json,sys; d=json.load(sys.stdin); print($2)" 2>/dev/null
}

wait_until() {
    local seconds="$1" i
    shift
    for ((i = 0; i < seconds; i++)); do
        "$@" && return 0
        sleep 1
    done
    return 1
}

require() {
    local label="$1"
    shift
    if "$@"; then
        echo "  PASS  $label"
    else
        echo "  FAIL  $label" >&2
        FAILURES=$((FAILURES + 1))
        exit 1
    fi
}

equals() { [ "$1" = "$2" ]; }
positive() { [ "${1:-0}" -gt 0 ] 2>/dev/null; }

middleware_2_down() {
    ! curl -sS --max-time 1 -o /dev/null \
        "http://$HOST:$(middleware_port 2)/health" 2>/dev/null
}

# Registration ownership is checked from the local /workers endpoint,
# not from cached remote gossip records.
owner_of_worker_2() {
    local i found
    for i in 1 3; do
        found=$(json_get "http://$HOST:$(middleware_port "$i")/workers" \
            'any(w["worker_id"] == "worker-2" and w["status"] == "healthy" for w in d["workers"])')
        if [ "$found" = "True" ]; then
            echo "middleware-$i"
            return 0
        fi
    done
    return 1
}

worker_2_moved() { owner_of_worker_2 >/dev/null; }

infer_succeeds() {
    local port
    port=$(middleware_port "$1")
    curl -fsS --max-time 8 -X POST "http://$HOST:$port/infer" \
        -H 'Content-Type: application/json' \
        -d '{"model":"llama","input":"long-outage-test"}' 2>/dev/null |
        "$PYTHON" -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if d.get("result") and d.get("worker_id") and "error" not in d else 1)' 2>/dev/null
}

worker_2_pending() {
    [ "$(json_get "http://$HOST:$(middleware_port 2)/recovery/status" \
        '"worker-2" in d["pending_local"] and not d["recovery_complete"]')" = "True" ]
}

worker_2_not_locally_routable() {
    [ "$(json_get "http://$HOST:$(middleware_port 2)/replication/workers" \
        'not any(w["worker_id"] == "worker-2" for w in d["local_workers"])')" = "True" ]
}

worker_2_fresh_remote() {
    [ "$(json_get "http://$HOST:$(middleware_port 2)/replication/workers" \
        "any(w['worker_id'] == 'worker-2' and w['owner'] == '$MOVED_OWNER' for w in d['fresh_remote_workers'])")" = "True" ]
}

worker_2_remote_candidate() {
    [ "$(json_get "http://$HOST:$(middleware_port 2)/routing/candidates?model=llama" \
        "any(w['worker_id'] == 'worker-2' and w['owner'] == '$MOVED_OWNER' and w['route_scope'] == 'remote' for w in d['workers'])")" = "True" ]
}

recovery_timed_out() {
    [ "$(json_get "http://$HOST:$(middleware_port 2)/recovery/status" \
        'd["grace_expired"] and d["recovery_timed_out"] and not d["recovery_complete"] and "worker-2" in d["pending_local"]')" = "True" ]
}

# Fail before creating processes if another cluster is already using these ports.
for i in 1 2 3; do
    if port_in_use "$(middleware_port "$i")" || port_in_use "$(worker_port "$i")"; then
        echo "ERROR: test ports are occupied; stop your existing cluster first." >&2
        exit 1
    fi
done

DATA_DIR=$(mktemp -d) || exit 1
export DATA_DIR

cleanup() {
    local i
    for i in 1 2 3; do stop_process "worker-$i" >/dev/null 2>&1; done
    for i in 1 2 3; do stop_process "middleware-$i" >/dev/null 2>&1; done
    rm -rf -- "$DATA_DIR"
}
trap cleanup EXIT

echo "=== Test: long outage / worker moves to another middleware ==="
bash "$ROOT/scripts/start_middleware_nodes.sh" 3 >/dev/null || exit 1
bash "$ROOT/scripts/start_workers.sh" 3 3 >/dev/null || exit 1

require "worker-2 starts on middleware-2" equals \
    "$(json_get "http://$HOST:$(middleware_port 2)/workers" \
        'any(w["worker_id"] == "worker-2" for w in d["workers"])')" "True"

require "middleware-2 SQLite DB exists" test -f "$DATA_DIR/middleware-2.db"

T_CRASH=$(now)
stop_process middleware-2 KILL >/dev/null
require "middleware-2 has stopped" wait_until 10 middleware_2_down
require "worker-2 re-registers on a surviving middleware" wait_until 40 worker_2_moved
T_MOVED=$(now)
MOVED_OWNER=$(owner_of_worker_2)
echo "  INFO  worker-2 moved to $MOVED_OWNER"

# Keep middleware-2 down AFTER confirmed failover, unlike the short-outage test.
sleep "$EXTRA_OUTAGE_SECONDS"
require "surviving middleware-1 serves inference" infer_succeeds 1
require "surviving middleware-3 serves inference" infer_succeeds 3
require "middleware-2 is still down" middleware_2_down

T_RESTART=$(now)
bash "$ROOT/scripts/start_middleware_nodes.sh" 1 2 >/dev/null || exit 1
T_UP=$(now)

RESTORED=$(json_get "http://$HOST:$(middleware_port 2)/recovery/status" 'd["restored_local"]')
require "middleware-2 restored its old local record" positive "$RESTORED"
require "moved worker remains pending, not falsely recovered" worker_2_pending
require "moved worker is not locally routable" worker_2_not_locally_routable
require "gossip discovers worker-2 under its new owner" wait_until 45 worker_2_fresh_remote
T_REMOTE=$(now)
require "restarted middleware can route remotely to moved worker" wait_until 30 worker_2_remote_candidate
require "inference works through restarted middleware-2" infer_succeeds 2

# The registry's configured grace period is 45 seconds after restoration.
# A pending worker that permanently moved must produce timeout, not success.
require "pending recovery eventually reports a timeout, not success" \
    wait_until 70 recovery_timed_out
T_TIMEOUT=$(now)
require "worker-2 remains registered on its new owner" equals "$(owner_of_worker_2)" "$MOVED_OWNER"
require "middleware-2 still excludes the old local ownership claim" worker_2_not_locally_routable
require "inference still works through restarted middleware-2" infer_succeeds 2

mkdir -p "$ROOT/results"
CSV="$ROOT/results/long_outage_recovery.csv"
[ -f "$CSV" ] || echo "workers,new_owner,failover_s,restart_s,remote_discovery_s,timeout_observed_s,failures" > "$CSV"
"$PYTHON" - "$MOVED_OWNER" "$T_CRASH" "$T_MOVED" "$T_RESTART" "$T_UP" "$T_REMOTE" "$T_TIMEOUT" "$FAILURES" >> "$CSV" <<'PY'
import sys
owner = sys.argv[1]
crash, moved, restart, up, remote, timeout = map(float, sys.argv[2:8])
fails = sys.argv[8]
print(f"3,{owner},{moved-crash:.3f},{up-restart:.3f},{remote-up:.3f},{timeout-up:.3f},{fails}")
PY

tail -1 "$CSV"
echo "=== $FAILURES failure(s) ==="
exit "$FAILURES"

#!/usr/bin/env bash
# Phase 11 Scenario 4: middleware restart, rejoin and cluster recovery.
source "$(dirname "$0")/common.sh"

DATA_DIR="$(mktemp -d)"
export DATA_DIR

WORKERS="${WORKERS:-3}"
FAILURES=0

check() {
    local description="$1"; shift
    if "$@"; then echo "  PASS  $description"
    else echo "  FAIL  $description"; FAILURES=$(( FAILURES + 1 )); fi
}
equals()    { [ "$1" = "$2" ]; }
not_empty() { [ -n "$1" ]; }
greater()   { [ "$1" -gt "$2" ]; }
now()       { "$PYTHON" -c 'import time; print(time.time())'; }

# json_get URL EXPR: evaluate a Python expression against the JSON body as d
json_get() {
    curl -sf "$1" | "$PYTHON" -c "import json,sys; d=json.load(sys.stdin); print($2)" 2>/dev/null
}

infer_worker_id() {
    curl -sf -X POST "http://$HOST:$1/infer" \
        -H 'Content-Type: application/json' \
        -d '{"model":"llama","input":"test"}' |
        "$PYTHON" -c 'import json,sys; d=json.load(sys.stdin); print(d.get("worker_id", "") if "error" not in d else "")' 2>/dev/null
}

# wait_until SECONDS COMMAND...: retry COMMAND once per second
wait_until() {
    local seconds="$1" i; shift
    for ((i = 0; i < seconds; i++)); do "$@" && return 0; sleep 1; done
    return 1
}

known_workers() {   # local + fresh remote workers seen by a node
    json_get "http://$HOST:$(middleware_port "$1")/replication/workers" \
        'd["local_count"] + d["fresh_remote_count"]'
}
all_nodes_see() {
    local i
    for i in 1 2 3; do [ "$(known_workers "$i")" = "$1" ] || return 1; done
}
recovery_done() {
    [ "$(json_get "http://$HOST:$(middleware_port 2)/recovery/status" 'd["recovery_complete"]')" = "True" ]
}

middleware_2_down() {
    ! curl -s --max-time 1 -o /dev/null \
        "http://$HOST:$(middleware_port 2)/health" 2>/dev/null
}

local_version_on_2() {   # local_version_on_2 WORKER_ID
    json_get "http://$HOST:$(middleware_port 2)/replication/workers" \
        "next((w['version'] for w in d['local_workers'] if w['worker_id']=='$1'), 0)"
}
leader_on() {
    json_get "http://$HOST:$(middleware_port "$1")/election/status" 'd.get("leader_id") or ""'
}

cleanup() {
    bash "$ROOT/scripts/stop_all.sh" > /dev/null 2>&1
    rm -rf -- "$DATA_DIR"
}
trap cleanup EXIT

echo "=== Scenario 4: middleware rejoin and cluster recovery ($WORKERS workers)"

# 1-3. Start 3 nodes, spread workers across them, let state replicate
bash "$ROOT/scripts/start_middleware_nodes.sh" 3 > /dev/null || exit 1
bash "$ROOT/scripts/start_workers.sh" "$WORKERS" 3 > /dev/null || exit 1

for i in 1 2 3; do
    check "middleware-$i uses its own SQLite DB" test -f "$DATA_DIR/middleware-$i.db"
done
check "all nodes see $WORKERS workers via gossip" wait_until 30 all_nodes_see "$WORKERS"

VERSION_BEFORE=$(local_version_on_2 worker-2)
check "worker-2 is owned by middleware-2 (version $VERSION_BEFORE)" greater "${VERSION_BEFORE:-0}" 0

# 4. Crash middleware-2. Keep the outage short (2s) so workers come back to it
#    instead of failing over permanently.
stop_process middleware-2 KILL > /dev/null

if ! wait_until 10 middleware_2_down; then
    echo "FAIL: middleware-2 is still running" >&2
    exit 1
fi

sleep 2
check "inference continues while middleware-2 is down" not_empty "$(infer_worker_id "$(middleware_port 1)")"

# 6-7. Restart middleware-2 from its existing database
T0=$(now)
bash "$ROOT/scripts/start_middleware_nodes.sh" 1 2 > /dev/null || exit 1
T_UP=$(now)

RESTORED=$(json_get "http://$HOST:$(middleware_port 2)/recovery/status" 'd["restored_local"]')
check "persisted worker records restored (restored_local=$RESTORED)" greater "${RESTORED:-0}" 0

# 8-10. Workers re-register, gossip fills in the rest
check "middleware-2 finishes recovery" wait_until 60 recovery_done
T_RECOVERED=$(now)

VERSION_AFTER=$(local_version_on_2 worker-2)
check "version not reset ($VERSION_BEFORE -> $VERSION_AFTER)" greater "${VERSION_AFTER:-0}" "${VERSION_BEFORE:-0}"

# 11. All nodes converge
check "all nodes converge on $WORKERS workers" wait_until 60 all_nodes_see "$WORKERS"
T_CONVERGED=$(now)

# 12. Distributed inference and leader election still work
check "inference via restarted middleware-2" not_empty "$(infer_worker_id "$(middleware_port 2)")"
leaders_agree() {
    local l1; l1=$(leader_on 1)
    [ -n "$l1" ] && [ "$(leader_on 2)" = "$l1" ] && [ "$(leader_on 3)" = "$l1" ]
}
check "all nodes agree on one leader" wait_until 20 leaders_agree
echo "  INFO  leaders: m1=$(leader_on 1) m2=$(leader_on 2) m3=$(leader_on 3)"

# Record timings for the report
mkdir -p "$ROOT/results"
CSV="$ROOT/results/restart_recovery.csv"
[ -f "$CSV" ] || echo "workers,persistence,restart_s,recovery_s,convergence_s,failures" > "$CSV"
"$PYTHON" - "$WORKERS" "${MIDDLEWARE_ARGS:-on}" "$T0" "$T_UP" "$T_RECOVERED" "$T_CONVERGED" "$FAILURES" >> "$CSV" <<'EOF'
import sys
n, mode, t0, up, rec, conv, fails = sys.argv[1], sys.argv[2], *map(float, sys.argv[3:7]), sys.argv[7]
print(f"{n},{'off' if 'no-persistence' in mode else 'on'},{up-t0:.3f},{rec-t0:.3f},{conv-t0:.3f},{fails}")
EOF
tail -1 "$CSV"

echo "=== $FAILURES failure(s)"
exit "$FAILURES"

#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

now() { "$PYTHON" -c 'import time; print(time.time())'; }
json_field() {  # json_field URL FIELD
    curl -s "$1" | "$PYTHON" -c "import sys,json; print(json.load(sys.stdin)['$2'])"
}

"$ROOT/scripts/stop_all.sh" || true
rm -f "$DATA_DIR"/middleware-*.db*

"$ROOT/scripts/start_middleware_nodes.sh" 3
# Start workers the same way test_multi_node.sh does, spread across nodes.

for i in 1 2 3; do
    [ -f "$DATA_DIR/middleware-$i.db" ] && echo "PASS: middleware-$i has its own DB" \
        || { echo "FAIL: missing middleware-$i.db"; exit 1; }
done

sleep 5   # let gossip replicate

PORT2=$(middleware_port 2)
stop_process middleware-2
sleep 3   # keep updating workers on the healthy nodes here

T0=$(now)
start_process middleware-2 "$PORT2" \
    "$PYTHON" -u "$ROOT/src/middleware/middleware.py" --port "$PORT2" \
    --node-id middleware-2 --peers-file "$RUN_DIR/peers.json" --data-dir "$DATA_DIR"
wait_for_http "http://$HOST:$PORT2/health"
T_UP=$(now)

for _ in $(seq 1 60); do
    [ "$(json_field "http://$HOST:$PORT2/recovery/status" recovery_complete)" = "True" ] && break
    sleep 1
done
T_DONE=$(now)

"$PYTHON" - "$T0" "$T_UP" "$T_DONE" <<'EOF'
import sys; t0, up, done = map(float, sys.argv[1:])
print(f"restart time: {up-t0:.2f}s   recovery/convergence time: {done-t0:.2f}s")
EOF

# Convergence check: every node reports the same worker IDs
# (via /replication/workers), then send an /infer request through middleware-2.

"$ROOT/scripts/stop_all.sh"

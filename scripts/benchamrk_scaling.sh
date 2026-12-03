source "$(dirname "$0")/common.sh"
for workers in 3 6 12; do
  for conc in 1 6 12 24; do
    for policy in round_robin least_loaded capacity_aware; do
      MIDDLEWARE_ARGS="--routing-policy $policy --no-persistence" \
        bash "$ROOT/scripts/start_middleware_nodes.sh" 1 >/dev/null
      bash "$ROOT/scripts/start_workers.sh" "$workers" 1 >/dev/null
      sleep 3   # let heartbeats arrive
      "$PYTHON" "$ROOT/tests/benchmark_routing.py" --policy "$policy" --model llama \
        --scenario "w${workers}_c${conc}" --count 120 --concurrency "$conc" \
        --output-dir "$ROOT/docs/benchmark-results/routing"
      bash "$ROOT/scripts/stop_all.sh" >/dev/null
    done
  done
done
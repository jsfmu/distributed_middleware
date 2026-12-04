
#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/common.sh"

# ------------------------------------------------------------
# Benchmark configuration
# Override these through environment variables.
# ------------------------------------------------------------

WORKER_COUNTS="${WORKER_COUNTS:-3 6 12}"
CLIENT_COUNTS="${CLIENT_COUNTS:-1 6 12 24}"
POLICIES="${POLICIES:-round_robin least_loaded capacity_aware}"

TRIALS="${TRIALS:-5}"
REQUESTS="${REQUESTS:-300}"
REQUEST_TIMEOUT="${REQUEST_TIMEOUT:-15}"
READY_TIMEOUT="${READY_TIMEOUT:-60}"
WARMUP_REQUESTS="${WARMUP_REQUESTS:-12}"

MODEL="${MODEL:-llama}"
MIDDLEWARE_NODES="${MIDDLEWARE_NODES:-1}"
PERSISTENCE="${PERSISTENCE:-off}"

# These scaling measurements are made against middleware-1.
BENCHMARK_URL="http://$HOST:$(middleware_port 1)"

# Use a separate results directory for each execution.
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)_$$"
OUTPUT_DIR="${OUTPUT_DIR:-$ROOT/docs/benchmark-results/routing/$RUN_ID}"

mkdir -p "$OUTPUT_DIR"

# ------------------------------------------------------------
# Validation
# ------------------------------------------------------------

require_positive_integer() {
    local name="$1"
    local value="$2"

    if ! [[ "$value" =~ ^[0-9]+$ ]] || (( value < 1 )); then
        echo "[ERROR] $name must be a positive integer: $value" >&2
        exit 1
    fi
}

require_positive_integer TRIALS "$TRIALS"
require_positive_integer REQUESTS "$REQUESTS"
require_positive_integer READY_TIMEOUT "$READY_TIMEOUT"
require_positive_integer MIDDLEWARE_NODES "$MIDDLEWARE_NODES"

if [[ "$PERSISTENCE" != "on" && "$PERSISTENCE" != "off" ]]; then
    echo "[ERROR] PERSISTENCE must be on or off" >&2
    exit 1
fi

# ------------------------------------------------------------
# Cleanup and error handling
# ------------------------------------------------------------

cleanup() {
    local code=$?

    trap - EXIT ERR INT TERM

    echo
    echo "[CLEANUP] Stopping benchmark processes"
    bash "$ROOT/scripts/stop_all.sh" || true

    if (( code == 0 )); then
        echo "[COMPLETE] All benchmark configurations finished"
        echo "[RESULTS] $OUTPUT_DIR"
    else
        echo "[FAILED] Benchmark exited with status $code" >&2
        echo "[RESULTS] Partial results: $OUTPUT_DIR" >&2
    fi
}

trap cleanup EXIT

trap 'echo "[ERROR] Failure near line $LINENO" >&2' ERR
trap 'exit 130' INT
trap 'exit 143' TERM

# ------------------------------------------------------------
# Verify workers have registered and are healthy
# ------------------------------------------------------------

wait_for_workers() {
    local expected="$1"
    local deadline=$(( SECONDS + READY_TIMEOUT ))

    echo "[WAIT] Waiting for $expected healthy workers"

    while (( SECONDS < deadline )); do
        if "$PYTHON" - "$BENCHMARK_URL/workers" "$expected" "$MODEL" <<'PY'
import sys
import requests

url = sys.argv[1]
expected = int(sys.argv[2])
model = sys.argv[3]

try:
    response = requests.get(url, timeout=2)
    response.raise_for_status()
    payload = response.json()

    workers = payload.get("workers", [])
    healthy = [
        worker for worker in workers
        if worker.get("status") == "healthy"
        and model in worker.get("models", [])
    ]

    sys.exit(0 if len(healthy) == expected else 1)

except (requests.RequestException, ValueError, TypeError):
    sys.exit(1)
PY
        then
            echo "[READY] $expected healthy workers registered"
            return 0
        fi

        sleep 1
    done

    echo "[ERROR] Workers did not become ready" >&2
    curl -fsS "$BENCHMARK_URL/workers" || true
    return 1
}

# ------------------------------------------------------------
# Start a clean environment for each trial
# ------------------------------------------------------------

start_environment() {
    local workers="$1"
    local policy="$2"

    echo "[SETUP] workers=$workers policy=$policy"

    # Remove processes left by the preceding trial.
    bash "$ROOT/scripts/stop_all.sh" >/dev/null

    if [[ "$PERSISTENCE" == "on" ]]; then
        MIDDLEWARE_ARGS="--routing-policy $policy" \
            bash "$ROOT/scripts/start_middleware_nodes.sh" \
            "$MIDDLEWARE_NODES" >/dev/null
    else
        MIDDLEWARE_ARGS="--routing-policy $policy --no-persistence" \
            bash "$ROOT/scripts/start_middleware_nodes.sh" \
            "$MIDDLEWARE_NODES" >/dev/null
    fi

    MODELS="$MODEL" \
        bash "$ROOT/scripts/start_workers.sh" \
        "$workers" "$MIDDLEWARE_NODES" >/dev/null

    wait_for_workers "$workers"
}

# ------------------------------------------------------------
# Warm-up
# ------------------------------------------------------------

warmup() {
    local concurrency="$1"
    local warmup_concurrency="$concurrency"

    if (( WARMUP_REQUESTS == 0 )); then
        return 0
    fi

    if (( warmup_concurrency > WARMUP_REQUESTS )); then
        warmup_concurrency="$WARMUP_REQUESTS"
    fi

    echo "[WARMUP] requests=$WARMUP_REQUESTS"

    "$PYTHON" - "$BENCHMARK_URL" "$MODEL" \
        "$WARMUP_REQUESTS" "$warmup_concurrency" \
        "$REQUEST_TIMEOUT" <<'PY'
import sys
from concurrent.futures import ThreadPoolExecutor
import requests

url = sys.argv[1]
model = sys.argv[2]
count = int(sys.argv[3])
concurrency = int(sys.argv[4])
timeout = float(sys.argv[5])

def send(index):
    try:
        response = requests.post(
            f"{url}/infer",
            json={
                "model": model,
                "input": f"warmup request {index}"
            },
            timeout=timeout,
        )
        data = response.json()
        return response.ok and isinstance(data, dict) and bool(data.get("worker_id"))
    except (requests.RequestException, ValueError):
        return False

with ThreadPoolExecutor(max_workers=concurrency) as executor:
    successes = sum(executor.map(send, range(count)))

print(f"[WARMUP] successful={successes}/{count}")

if successes == 0:
    raise SystemExit("Warm-up failed: no successful inference requests")
PY
}

# ------------------------------------------------------------
# Print configuration
# ------------------------------------------------------------

echo "============================================================"
echo "DISTRIBUTED MIDDLEWARE SCALABILITY BENCHMARK"
echo "============================================================"
echo "Workers:          $WORKER_COUNTS"
echo "Clients:          $CLIENT_COUNTS"
echo "Policies:         $POLICIES"
echo "Trials:           $TRIALS"
echo "Requests/trial:   $REQUESTS"
echo "Warm-up requests: $WARMUP_REQUESTS"
echo "Middleware nodes: $MIDDLEWARE_NODES"
echo "Persistence:      $PERSISTENCE"
echo "Model:            $MODEL"
echo "Results:          $OUTPUT_DIR"
echo "============================================================"

# ------------------------------------------------------------
# Benchmark execution
# ------------------------------------------------------------

total=0
completed=0

for workers in $WORKER_COUNTS; do
    require_positive_integer workers "$workers"

    for concurrency in $CLIENT_COUNTS; do
        require_positive_integer concurrency "$concurrency"

        for policy in $POLICIES; do
            for ((trial = 1; trial <= TRIALS; trial++)); do
                total=$((total + 1))

                scenario="w${workers}_c${concurrency}"

                echo
                echo "------------------------------------------------------------"
                echo "[TEST] scenario=$scenario policy=$policy trial=$trial"
                echo "------------------------------------------------------------"

                start_environment "$workers" "$policy"
                warmup "$concurrency"

                "$PYTHON" "$ROOT/tests/benchmark_routing.py" \
                    --url "$BENCHMARK_URL" \
                    --policy "$policy" \
                    --model "$MODEL" \
                    --scenario "$scenario" \
                    --count "$REQUESTS" \
                    --concurrency "$concurrency" \
                    --trial "$trial" \
                    --timeout "$REQUEST_TIMEOUT" \
                    --output-dir "$OUTPUT_DIR"

                # Validate that the trial wrote a complete raw CSV.
                "$PYTHON" - "$OUTPUT_DIR" "$scenario" "$policy" \
                    "$trial" "$REQUESTS" <<'PY'
import csv
import sys
from pathlib import Path

directory = Path(sys.argv[1])
scenario = sys.argv[2]
policy = sys.argv[3]
trial = int(sys.argv[4])
expected = int(sys.argv[5])

path = directory / f"{scenario}_{policy}_trial{trial}.csv"

if not path.exists():
    raise SystemExit(f"[ERROR] Missing result file: {path}")

with path.open(newline="", encoding="utf-8") as file:
    rows = list(csv.DictReader(file))

if len(rows) != expected:
    raise SystemExit(
        f"[ERROR] Expected {expected} requests, "
        f"found {len(rows)} in {path}"
    )

ids = [int(row["request_id"]) for row in rows]
if sorted(ids) != list(range(expected)):
    raise SystemExit("[ERROR] Missing or duplicate request IDs")

print(f"[VALIDATED] {len(rows)} request records")
PY

                completed=$((completed + 1))
                echo "[PROGRESS] $completed completed configurations"
            done
        done
    done
done

echo
echo "[SUCCESS] Completed $completed/$total configurations"
echo "[SUMMARY] $OUTPUT_DIR/summary.csv"

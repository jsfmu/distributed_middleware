#!/usr/bin/env bash
set -euo pipefail

export PYTHON=python
export MIDDLEWARE_ARGS="--distributed-routing --routing-policy round_robin"

check_leader() {
    EXPECTED="$1" PORTS="$2" python - <<'PY'
import os
import time
import requests

expected = os.environ["EXPECTED"]
ports = os.environ["PORTS"].split()
deadline = time.monotonic() + 45
last = None

while time.monotonic() < deadline:
    try:
        states = [
            requests.get(
                f"http://127.0.0.1:{port}/election/status",
                timeout=2
            ).json()
            for port in ports
        ]

        if all(
            s["phase"] == "active"
            and s["leader_id"] == expected
            for s in states
        ):
            for s in states:
                print(
                    f"PASS {s['node_id']}: "
                    f"leader={s['leader_id']} "
                    f"role={s['role']} "
                    f"term={s['term']}"
                )
            break

        last = states

    except requests.RequestException as exc:
        last = str(exc)

    time.sleep(1)
else:
    raise SystemExit(
        f"FAIL: Did not converge on {expected}. Last state: {last}"
    )
PY
}

PYTHON=python bash scripts/stop_all.sh
trap 'PYTHON=python bash scripts/stop_all.sh' EXIT

echo "=== Start cluster ==="
PYTHON=python bash scripts/start_middleware_nodes.sh 3
PYTHON=python bash scripts/start_workers.sh 3 3

echo "=== Verify initial leader ==="
check_leader middleware-3 "8000 8001 8002"

echo "=== Test leader announcement ==="
python - <<'PY'
import requests

base = "http://127.0.0.1:8000"
state = requests.get(base + "/election/status").json()

message = {
    "sender_id": "middleware-2",
    "leader_id": "middleware-3",
    "term": state["term"] + 1
}

response = requests.post(
    base + "/election/announce",
    json=message
)

assert response.status_code == 200, response.text
assert response.json()["result"] == "accepted"

duplicate = requests.post(
    base + "/election/announce",
    json=message
)

assert duplicate.json()["result"] == "duplicate"
print("PASS: Announcement accepted and duplicate handled")
PY

echo "=== Kill current leader ==="
PYTHON=python bash -c \
    'source scripts/common.sh; stop_process middleware-3'

echo "=== Verify new leader ==="
check_leader middleware-2 "8000 8001"

echo "=== Verify failure detection and coordination ==="
python - <<'PY'
import requests

for port in (8000, 8001):
    peers = requests.get(
        f"http://127.0.0.1:{port}/peers"
    ).json()["peers"]

    failed = next(
        p for p in peers
        if p["node_id"] == "middleware-3"
    )

    assert failed["status"] == "unavailable"

leader = requests.get(
    "http://127.0.0.1:8001/election/coordination"
)

assert leader.status_code == 200, leader.text

print("PASS: Failure detected and replacement coordinates")
PY

echo "=== Verify inference still works ==="
python - <<'PY'
import requests

response = requests.post(
    "http://127.0.0.1:8000/infer",
    json={
        "model": "llama",
        "input": "leader failure recovery test"
    },
    timeout=10
)

assert response.status_code == 200, response.text
assert response.json().get("worker_id")

print(
    "PASS: Inference continues through",
    response.json()["worker_id"]
)
PY

echo "=== Restart original leader ==="
PYTHON=python bash scripts/start_middleware_nodes.sh 1 3

echo "=== Verify recovery ==="
check_leader middleware-3 "8000 8001 8002"

echo "ALL LEADER ELECTION CHECKS PASSED"

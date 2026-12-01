
"""Measure peer detection, advisory leader replacement, and inference continuity."""

import argparse
import csv
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]

NODES = {
    "middleware-1": "http://127.0.0.1:8000",
    "middleware-2": "http://127.0.0.1:8001",
    "middleware-3": "http://127.0.0.1:8002",
}

SURVIVORS = ("middleware-1", "middleware-2")
FAILED = "middleware-3"
REPLACEMENT = "middleware-2"

COLUMNS = (
    "trial", "timestamp_utc", "failed_node", "replacement_leader",
    "peer_detection_seconds", "leader_replacement_seconds",
    "first_success_seconds", "post_election_success_seconds",
    "coordination_seconds", "inference_requests", "inference_failures",
    "peer_detected", "leader_replaced", "service_available",
)


def get_json(node, path):
    response = requests.get(NODES[node] + path, timeout=2)
    response.raise_for_status()
    return response.json()


def send_inference():
    response = requests.post(
        NODES["middleware-1"] + "/infer",
        json={
            "model": "llama",
            "input": "leader-failure-benchmark",
        },
        timeout=8,
    )
    payload = response.json()
    return response.ok and bool(payload.get("worker_id"))


def observe_survivors():
    elections = {}
    peers = {}

    for node in SURVIVORS:
        elections[node] = get_json(node, "/election/status")
        peers[node] = {
            peer["node_id"]: peer["status"]
            for peer in get_json(node, "/peers")["peers"]
        }

    return elections, peers


def wait_for_baseline(seconds):
    deadline = time.monotonic() + seconds
    last = "not ready"

    while time.monotonic() < deadline:
        try:
            get_json(FAILED, "/health")
            elections, peers = observe_survivors()

            ready = all(
                elections[node]["phase"] == "active"
                and elections[node]["leader_id"] == FAILED
                and peers[node].get(FAILED) == "healthy"
                for node in SURVIVORS
            )

            if ready and send_inference():
                print(
                    "Baseline: middleware-3 elected, "
                    "peers healthy, inference working"
                )
                return

            last = f"election={elections}, peers={peers}"

        except (requests.RequestException, KeyError, ValueError) as exc:
            last = str(exc)

        time.sleep(0.5)

    raise RuntimeError(f"Cluster not ready: {last}")


def crash_leader():
    if sys.platform == "win32":
        query = subprocess.run(
            [
                "powershell.exe", "-NoProfile", "-Command",
                "Get-NetTCPConnection -LocalPort 8002 -State Listen | "
                "Select-Object -ExpandProperty OwningProcess -Unique",
            ],
            capture_output=True,
            text=True,
            check=True,
        )

        pids = set(query.stdout.split())

        if len(pids) != 1:
            raise RuntimeError(
                f"Expected one process on port 8002: {pids}"
            )

        pid = int(pids.pop())

        command = subprocess.run(
            [
                "powershell.exe", "-NoProfile", "-Command",
                f'Get-CimInstance Win32_Process -Filter "ProcessId = {pid}" | '
                "Select-Object -ExpandProperty CommandLine",
            ],
            capture_output=True,
            text=True,
            check=True,
        ).stdout

        if not (
            "middleware.py" in command.lower()
            and re.search(
                r"--node-id\s+['\"]?middleware-3(?=['\"\s]|$)",
                command,
            )
            and re.search(
                r"--port\s+['\"]?8002(?=['\"\s]|$)",
                command,
            )
        ):
            raise RuntimeError(
                f"Refusing to stop unrelated PID {pid}: {command}"
            )

        print(f"Crashing {FAILED} (Windows PID {pid})")
        started = time.perf_counter()

        subprocess.run(
            ["taskkill.exe", "/PID", str(pid), "/T", "/F"],
            check=True,
        )

        (ROOT / "run" / "middleware-3.pid").unlink(
            missing_ok=True
        )

    else:
        print(f"Crashing {FAILED}")
        started = time.perf_counter()

        subprocess.run(
            [
                "bash", "-c",
                "source scripts/common.sh; "
                "stop_process middleware-3 KILL",
            ],
            cwd=ROOT,
            check=True,
        )

    deadline = time.perf_counter() + 5

    while time.perf_counter() < deadline:
        try:
            get_json(FAILED, "/health")
        except requests.RequestException:
            return started

        time.sleep(0.1)

    raise RuntimeError(
        "middleware-3 is still reachable after termination"
    )


def benchmark(args):
    wait_for_baseline(args.startup_timeout)
    started = crash_leader()

    detected = None
    elected = None
    first_success = None
    post_election = None
    coordinated = None

    requests_sent = 0
    failures = 0
    deadline = started + args.timeout

    while time.perf_counter() < deadline:
        try:
            elections, peers = observe_survivors()
            now = time.perf_counter() - started

            if detected is None and all(
                peers[node].get(FAILED) == "unavailable"
                for node in SURVIVORS
            ):
                detected = now
                print(
                    f"Both survivors detected failure: "
                    f"{detected:.3f} s"
                )

            if elected is None and all(
                elections[node]["phase"] == "active"
                and elections[node]["leader_id"] == REPLACEMENT
                and elections[node]["leader_healthy"]
                for node in SURVIVORS
            ):
                elected = now
                print(
                    f"Replacement leader converged: "
                    f"{elected:.3f} s"
                )

        except (requests.RequestException, KeyError, ValueError):
            pass

        if elected is not None and coordinated is None:
            try:
                response = requests.get(
                    NODES[REPLACEMENT] + "/election/coordination",
                    timeout=2,
                )

                if (
                    response.ok
                    and response.json().get("leader_id") == REPLACEMENT
                ):
                    coordinated = time.perf_counter() - started
                    print(
                        f"Leader coordination available: "
                        f"{coordinated:.3f} s"
                    )

            except (requests.RequestException, ValueError):
                pass

        requests_sent += 1

        try:
            good = send_inference()
        except (requests.RequestException, ValueError):
            good = False

        now = time.perf_counter() - started

        if good:
            if first_success is None:
                first_success = now
                print(
                    f"First successful inference: "
                    f"{first_success:.3f} s"
                )

            if elected is not None and post_election is None:
                post_election = now
        else:
            failures += 1

        if all(
            value is not None
            for value in (
                detected,
                elected,
                coordinated,
                post_election,
            )
        ):
            break

        time.sleep(args.poll_interval)

    result = {
        "trial": args.trial,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "failed_node": FAILED,
        "replacement_leader": REPLACEMENT,
        "peer_detection_seconds": detected,
        "leader_replacement_seconds": elected,
        "first_success_seconds": first_success,
        "post_election_success_seconds": post_election,
        "coordination_seconds": coordinated,
        "inference_requests": requests_sent,
        "inference_failures": failures,
        "peer_detected": detected is not None,
        "leader_replaced": elected is not None,
        "service_available": post_election is not None,
    }

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)

    write_header = (
        not output.exists()
        or output.stat().st_size == 0
    )

    with output.open(
        "a", newline="", encoding="utf-8"
    ) as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=COLUMNS,
        )

        if write_header:
            writer.writeheader()

        writer.writerow(result)

    print("\nResults:")

    for key, value in result.items():
        print(f"  {key}: {value}")

    print(f"Saved to {output}")

    return all(
        value is not None
        for value in (
            detected,
            elected,
            coordinated,
            post_election,
        )
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument("--trial", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=45)
    parser.add_argument(
        "--startup-timeout",
        type=float,
        default=45,
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=0.2,
    )
    parser.add_argument(
        "--output",
        default="results/fault_tolerance/leader_failures.csv",
    )

    args = parser.parse_args()

    if min(
        args.timeout,
        args.startup_timeout,
        args.poll_interval,
    ) <= 0:
        parser.error("Timeout values must be positive")

    if not benchmark(args):
        raise SystemExit(
            "Benchmark incomplete: "
            "inspect output and middleware logs"
        )


if __name__ == "__main__":
    main()

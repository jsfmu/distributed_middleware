"""Benchmark worker-crash detection and inference continuity."""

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

COLUMNS = (
    "trial", "timestamp_utc", "failed_worker", "survivor_worker",
    "detection_seconds", "first_success_seconds",
    "confirmed_retry_seconds", "post_detection_success_seconds",
    "inference_requests", "inference_failures", "detected", "service_available"
)


def worker_map(base_url):
    response = requests.get(f"{base_url}/workers", timeout=3)
    response.raise_for_status()
    return {w["worker_id"]: w for w in response.json()["workers"]}


def worker_listening(worker):
    try:
        requests.get(
            f"http://{worker['host']}:{worker['port']}/health",
            timeout=0.5
        )
        return True
    except requests.RequestException:
        return False


def stop_worker(worker_id, worker):
    """Terminate the worker using its actual listening process."""

    if not re.fullmatch(r"worker-[1-9][0-9]*", worker_id):
        raise ValueError("Invalid worker ID")

    if sys.platform == "win32":
        port = int(worker["port"])

        # Find the native Windows PID listening on the worker port.
        result = subprocess.run(
            [
                "powershell.exe",
                "-NoProfile",
                "-Command",
                (
                    f"Get-NetTCPConnection -LocalPort {port} "
                    "-State Listen | "
                    "Select-Object -ExpandProperty OwningProcess -Unique"
                )
            ],
            capture_output=True,
            text=True,
            check=True
        )

        pids = set(result.stdout.split())

        if len(pids) != 1:
            raise RuntimeError(
                f"Expected one worker process on port {port}, "
                f"found {pids}"
            )

        pid = int(pids.pop())

        # Verify the process belongs to the intended worker.
        result = subprocess.run(
            [
                "powershell.exe",
                "-NoProfile",
                "-Command",
                (
                    "Get-CimInstance Win32_Process "
                    f'-Filter "ProcessId = {pid}" | '
                    "Select-Object -ExpandProperty CommandLine"
                )
            ],
            capture_output=True,
            text=True,
            check=True
        )

        command = result.stdout

        if (
            "worker.py" not in command.lower()
            or not re.search(
                r"--id\s+['\"]?"
                + re.escape(worker_id)
                + r"(?=['\"\s]|$)",
                command
            )
        ):
            raise RuntimeError(
                f"PID {pid} does not match {worker_id}: {command}"
            )

        print(f"Killing {worker_id}, Windows PID {pid}")

        crash_started = time.perf_counter()

        subprocess.run(
            ["taskkill.exe", "/PID", str(pid), "/T", "/F"],
            check=True
        )

        (ROOT / "run" / f"{worker_id}.pid").unlink(
            missing_ok=True
        )

        return crash_started

    # Linux / macOS
    crash_started = time.perf_counter()

    subprocess.run(
        [
            "bash", "-c",
            'source scripts/common.sh; stop_process "$1" KILL',
            "bash", worker_id
        ],
        cwd=ROOT,
        check=True
    )

    return crash_started


def benchmark(args):
    base = args.middleware_url.rstrip("/")
    workers = worker_map(base)

    for worker_id in (args.failed_worker, args.survivor_worker):
        if worker_id not in workers:
            raise RuntimeError(f"{worker_id} is not registered")

        if workers[worker_id]["status"] != "healthy":
            raise RuntimeError(f"{worker_id} must be healthy")

        if args.model not in workers[worker_id].get("models", []):
            raise RuntimeError(f"{worker_id} does not support {args.model}")

        if not worker_listening(workers[worker_id]):
            raise RuntimeError(f"{worker_id} is not responding")

    baseline = requests.post(
        f"{base}/infer",
        json={"model": args.model, "input": "baseline"},
        timeout=8
    )
    baseline.raise_for_status()
    print("Baseline inference:", baseline.json().get("worker_id"))

    print(f"Crashing {args.failed_worker} ...", flush=True)
    crash_started = stop_worker(
        args.failed_worker,
        workers[args.failed_worker]
    )

    # Verify the worker actually stopped.
    offline_deadline = time.perf_counter() + 5

    while worker_listening(workers[args.failed_worker]):
        if time.perf_counter() >= offline_deadline:
            raise RuntimeError(
                "Worker is still reachable after kill command"
            )
        time.sleep(0.1)

    detected = None
    first_success = None
    confirmed_retry = None
    post_detection_success = None
    inference_requests = 0
    inference_failures = 0

    deadline = crash_started + args.timeout

    while time.perf_counter() < deadline:
        current = worker_map(base)

        if (
            detected is None
            and current.get(args.failed_worker, {}).get("status")
            == "unavailable"
        ):
            detected = time.perf_counter() - crash_started
            print(f"Failure detected: {detected:.3f} s", flush=True)

        inference_requests += 1

        try:
            response = requests.post(
                f"{base}/infer",
                json={
                    "model": args.model,
                    "input": "failure-benchmark"
                },
                timeout=8
            )

            payload = response.json()
            good = (
                response.ok
                and payload.get("worker_id") == args.survivor_worker
            )

            elapsed = time.perf_counter() - crash_started

            if good:
                if first_success is None:
                    first_success = elapsed
                    print(
                        f"First surviving-worker response: "
                        f"{elapsed:.3f} s"
                    )

                attempts = int(
                    response.headers.get("X-Routing-Attempts", "1")
                )

                if attempts > 1 and confirmed_retry is None:
                    confirmed_retry = elapsed
                    print(
                        f"Confirmed retry: {elapsed:.3f} s "
                        f"({attempts} attempts)"
                    )

                if detected is not None and post_detection_success is None:
                    post_detection_success = elapsed
            else:
                inference_failures += 1

        except (requests.RequestException, ValueError) as exc:
            inference_failures += 1
            print(f"Inference probe failed: {exc}")

        if detected is not None and post_detection_success is not None:
            break

        time.sleep(args.poll_interval)

    row = {
        "trial": args.trial,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "failed_worker": args.failed_worker,
        "survivor_worker": args.survivor_worker,
        "detection_seconds": detected,
        "first_success_seconds": first_success,
        "confirmed_retry_seconds": confirmed_retry,
        "post_detection_success_seconds": post_detection_success,
        "inference_requests": inference_requests,
        "inference_failures": inference_failures,
        "detected": detected is not None,
        "service_available": post_detection_success is not None,
    }

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)

    write_header = (
        not output.exists() or output.stat().st_size == 0
    )

    with output.open("a", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=COLUMNS)

        if write_header:
            writer.writeheader()

        writer.writerow(row)

    print("\nResults:")

    for key, value in row.items():
        print(f"  {key}: {value}")

    print(f"Saved to {output}")

    return detected is not None and post_detection_success is not None


def main():
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--middleware-url",
        default="http://127.0.0.1:8000"
    )
    parser.add_argument("--failed-worker", default="worker-1")
    parser.add_argument("--survivor-worker", default="worker-2")
    parser.add_argument("--model", default="llama")
    parser.add_argument("--trial", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=45)
    parser.add_argument("--poll-interval", type=float, default=0.2)
    parser.add_argument(
        "--output",
        default="results/fault_tolerance/worker_failures.csv"
    )

    args = parser.parse_args()

    if args.failed_worker == args.survivor_worker:
        parser.error("failed and survivor workers must differ")

    if args.timeout <= 0 or args.poll_interval <= 0:
        parser.error("timeout and poll interval must be positive")

    if not benchmark(args):
        raise SystemExit(
            "Benchmark incomplete: detection or service "
            "availability not observed"
        )


if __name__ == "__main__":
    main()
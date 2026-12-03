
"""Run repeated worker-crash benchmarks with automatic worker restarts."""

import argparse
import csv
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from benchmark_failure_scenarios import (
    benchmark,
    worker_listening,
    worker_map,
)

ROOT = Path(__file__).resolve().parents[1]

METRICS = (
    "detection_seconds",
    "first_success_seconds",
    "confirmed_retry_seconds",
    "post_detection_success_seconds",
)


def wait_until_ready(base, failed_id, survivor_id, model, timeout):
    """Require both workers to be healthy before a trial."""
    deadline = time.monotonic() + timeout
    last_error = "not ready"

    while time.monotonic() < deadline:
        try:
            workers = worker_map(base)

            for worker_id in (failed_id, survivor_id):
                worker = workers[worker_id]

                if worker["status"] != "healthy":
                    raise RuntimeError(
                        f"{worker_id} status is {worker['status']}"
                    )

                if model not in worker.get("models", []):
                    raise RuntimeError(
                        f"{worker_id} does not support {model}"
                    )

                if not worker_listening(worker):
                    raise RuntimeError(
                        f"{worker_id} is not reachable"
                    )

            return workers

        except Exception as exc:
            last_error = str(exc)

        time.sleep(0.25)

    raise RuntimeError(
        f"Workers not ready within {timeout}s: {last_error}"
    )


def restart_worker(args, saved_worker):
    """Restart only the crashed worker, preserving the survivor."""

    if worker_listening(saved_worker):
        raise RuntimeError(
            "Cannot restart: worker port is already occupied"
        )

    parsed = urlparse(args.middleware_url)

    if parsed.hostname not in ("127.0.0.1", "localhost"):
        raise RuntimeError(
            "This benchmark supports local middleware only"
        )

    worker_host = saved_worker["host"]

    if worker_host not in ("127.0.0.1", "localhost"):
        raise RuntimeError(
            "This benchmark supports local workers only"
        )

    command = [
        sys.executable,
        "-u",
        str(ROOT / "src" / "worker" / "worker.py"),
        "--id", args.failed_worker,
        "--host", worker_host,
        "--port", str(saved_worker["port"]),
        "--models", ",".join(saved_worker["models"]),
        "--middleware", f"{parsed.hostname}:{parsed.port or 8000}",
        "--heartbeat-interval", str(args.heartbeat_interval),
    ]

    log_path = ROOT / "logs" / (
        f"{args.failed_worker}-benchmark.log"
    )

    log_path.parent.mkdir(parents=True, exist_ok=True)

    with log_path.open("a", encoding="utf-8") as log:
        log.write(
            "\n--- RESTART "
            f"{datetime.now(timezone.utc).isoformat()} ---\n"
        )
        log.flush()

        process = subprocess.Popen(
            command,
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
        )

    print(
        f"Restarted {args.failed_worker} "
        f"(PID {process.pid})",
        flush=True,
    )

    try:
        wait_until_ready(
            args.middleware_url,
            args.failed_worker,
            args.survivor_worker,
            args.model,
            args.startup_timeout,
        )

        if process.poll() is not None:
            raise RuntimeError(
                f"Worker exited: {process.returncode}"
            )

        time.sleep(args.settle_seconds)

    except Exception as exc:
        raise RuntimeError(
            f"Restart failed. Inspect {log_path}: {exc}"
        ) from exc


def percentile(values, percent):
    """Calculate interpolated sample percentile."""

    values = sorted(values)

    if len(values) == 1:
        return values[0]

    index = (len(values) - 1) * percent / 100
    low = int(index)

    return values[low] + (
        values[min(low + 1, len(values) - 1)]
        - values[low]
    ) * (index - low)


def summarize(rows, output_path):
    """Generate aggregate benchmark statistics."""

    columns = (
        "metric", "samples", "mean", "p95", "min", "max"
    )

    with output_path.open(
        "w", newline="", encoding="utf-8"
    ) as handle:

        writer = csv.DictWriter(
            handle,
            fieldnames=columns,
        )
        writer.writeheader()

        for metric in METRICS:
            samples = [
                float(row[metric])
                for row in rows
                if row.get(metric)
            ]

            if not samples:
                continue

            result = {
                "metric": metric,
                "samples": len(samples),
                "mean": round(statistics.mean(samples), 4),
                "p95": round(percentile(samples, 95), 4),
                "min": round(min(samples), 4),
                "max": round(max(samples), 4),
            }

            writer.writerow(result)

            print(
                f"{metric}: "
                f"mean={result['mean']:.3f}s "
                f"p95={result['p95']:.3f}s "
                f"({len(samples)} trials)"
            )

    requests = sum(
        int(row["inference_requests"])
        for row in rows
    )

    failures = sum(
        int(row["inference_failures"])
        for row in rows
    )

    if requests:
        print(
            f"Inference probes: {requests}; "
            f"failures: {failures}; "
            f"failure rate: {100 * failures / requests:.2f}%"
        )

    print(f"Summary: {output_path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument(
        "--middleware-url",
        default="http://127.0.0.1:8000",
    )
    parser.add_argument(
        "--failed-worker",
        default="worker-1",
    )
    parser.add_argument(
        "--survivor-worker",
        default="worker-2",
    )
    parser.add_argument("--model", default="llama")
    parser.add_argument("--timeout", type=float, default=45)
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=0.2,
    )
    parser.add_argument(
        "--heartbeat-interval",
        type=float,
        default=2,
    )
    parser.add_argument(
        "--startup-timeout",
        type=float,
        default=20,
    )
    parser.add_argument(
        "--settle-seconds",
        type=float,
        default=3,
    )
    parser.add_argument(
        "--output-dir",
        default="results/fault_tolerance",
    )

    args = parser.parse_args()

    if args.trials < 1:
        parser.error("trials must be >= 1")

    if args.failed_worker == args.survivor_worker:
        parser.error("Worker IDs must be different")

    if min(
        args.timeout,
        args.poll_interval,
        args.heartbeat_interval,
        args.startup_timeout,
    ) <= 0 or args.settle_seconds < 0:
        parser.error("Invalid timeout or interval")

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    run_id = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    trial_path = output_dir / (
        f"worker_failure_trials_{run_id}.csv"
    )

    summary_path = output_dir / (
        f"worker_failure_summary_{run_id}.csv"
    )

    saved_worker = wait_until_ready(
        args.middleware_url,
        args.failed_worker,
        args.survivor_worker,
        args.model,
        args.startup_timeout,
    )[args.failed_worker]

    successes = 0

    try:
        for number in range(1, args.trials + 1):
            print(
                f"\n=== Trial {number}/{args.trials} ===",
                flush=True,
            )

            wait_until_ready(
                args.middleware_url,
                args.failed_worker,
                args.survivor_worker,
                args.model,
                args.startup_timeout,
            )

            args.trial = number
            args.output = str(trial_path)

            if not benchmark(args):
                raise RuntimeError(
                    f"Trial {number} did not complete"
                )

            successes += 1

            if number < args.trials:
                restart_worker(args, saved_worker)

    finally:
        if trial_path.exists():
            with trial_path.open(
                newline="", encoding="utf-8"
            ) as handle:
                rows = list(csv.DictReader(handle))

            if rows:
                print("\n=== Aggregate Results ===")
                summarize(rows, summary_path)

        print(
            f"\nCompleted trials: "
            f"{successes}/{args.trials}"
        )
        print(f"Raw results: {trial_path}")
        print(
            "The last crashed worker remains stopped."
        )


if __name__ == "__main__":
    main()

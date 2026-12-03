"""Benchmark recovery performance dimensions."""

import argparse
import csv
import socket
import statistics
import subprocess
import sys
import tempfile
import time

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "middleware"))

from persistence import PersistentRegistryStore
from registry import VersionedWorkerRegistry

NODE = "benchmark-recovery-node"
MODEL = "llama"
OUTPUT = ROOT / "results" / "fault_tolerance"


def worker(i):
    return {
        "worker_id": f"bench-worker-{i}",
        "host": "127.0.0.1",
        "port": 9200 + i,
        "models": [MODEL],
        "status": "healthy",
        "active_requests": 0,
        "capacity": 4,
        "cpu_load_1m": 0.0,
        "hardware": {},
        "last_heartbeat": float(i),
    }


def register_payload(i):
    w = worker(i)

    return {
        k: w[k]
        for k in (
            "worker_id", "host", "port",
            "models", "capacity", "hardware"
        )
    }


def heartbeat_payload(i):
    return {
        "worker_id": f"bench-worker-{i}",
        "active_requests": 1,
        "capacity": 4,
        "cpu_load_1m": 0.1,
    }


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def api(base, path, payload=None):
    if payload is None:
        response = requests.get(base + path, timeout=15)
    else:
        response = requests.post(
            base + path, json=payload, timeout=15
        )

    response.raise_for_status()
    return response.json()


@contextmanager
def middleware(db_dir, persistence, label):
    port = free_port()
    base = f"http://127.0.0.1:{port}"

    command = [
        sys.executable,
        "-u",
        str(ROOT / "src/middleware/middleware.py"),
        "--host", "127.0.0.1",
        "--port", str(port),
        "--node-id", NODE,
    ]

    if persistence:
        command += ["--data-dir", str(db_dir)]
    else:
        command += ["--no-persistence"]

    log_dir = OUTPUT / "recovery_logs"
    log_dir.mkdir(parents=True, exist_ok=True)

    log_file = log_dir / f"{label}.log"

    with log_file.open("w", encoding="utf-8") as log:
        started = time.perf_counter()

        process = subprocess.Popen(
            command,
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
        )

        try:
            deadline = started + 20
            startup_s = None

            while time.perf_counter() < deadline:
                if process.poll() is not None:
                    break

                try:
                    response = requests.get(
                        base + "/health", timeout=0.5
                    )

                    if response.ok:
                        data = response.json()

                        if data.get("node_id") == NODE:
                            startup_s = time.perf_counter() - started
                            break

                except (requests.RequestException, ValueError):
                    pass

                time.sleep(0.05)

            if startup_s is None:
                raise RuntimeError(
                    f"Middleware failed to start. Check {log_file}"
                )

            yield base, startup_s

        finally:
            if process.poll() is None:
                process.terminate()

                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def seed_database(directory, count):
    store = PersistentRegistryStore(
        directory / f"{NODE}.db", NODE
    )

    registry = VersionedWorkerRegistry(
        NODE, persistence_store=store
    )

    registry.sync_local_workers([
        worker(i) for i in range(1, count + 1)
    ])


def save_csv(filename, rows):
    if not rows:
        return

    OUTPUT.mkdir(parents=True, exist_ok=True)

    path = OUTPUT / filename

    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    print(f"Saved: {path}")


def benchmark_startup(tmp, trials):
    rows = []

    print("\n=== SQLite startup comparison ===")

    for trial in range(1, trials + 1):
        modes = ["memory", "sqlite_empty"]

        if trial % 2 == 0:
            modes.reverse()

        for mode in modes:
            directory = tmp / f"startup-{trial}-{mode}"
            directory.mkdir()

            with middleware(
                directory,
                persistence=(mode == "sqlite_empty"),
                label=f"startup-{trial}-{mode}",
            ) as (base, startup_s):

                rows.append({
                    "trial": trial,
                    "mode": mode,
                    "startup_s": round(startup_s, 4),
                })

                print(
                    f"Trial {trial}, {mode}: {startup_s:.3f}s"
                )

    save_csv("startup_comparison.csv", rows)


def benchmark_scaling(tmp, trials, counts):
    rows = []

    print("\n=== Recovery worker-count scaling ===")

    for count in counts:
        for trial in range(1, trials + 1):
            directory = tmp / f"scaling-{count}-{trial}"
            directory.mkdir()

            seed_database(directory, count)

            with middleware(
                directory,
                persistence=True,
                label=f"scaling-{count}-{trial}",
            ) as (base, startup_s):

                status = api(base, "/recovery/status")

                if status["restored_local"] != count:
                    raise RuntimeError(
                        "Persisted worker count is incorrect"
                    )

                if len(status["pending_local"]) != count:
                    raise RuntimeError(
                        "Restored workers were not marked pending"
                    )

                started = time.perf_counter()

                for i in range(1, count + 1):
                    api(
                        base,
                        "/register",
                        register_payload(i),
                    )

                registration_s = time.perf_counter() - started

                status = api(base, "/recovery/status")

                if not status["recovery_complete"]:
                    raise RuntimeError("Recovery did not complete")

                routing = api(
                    base,
                    f"/routing/candidates?model={MODEL}",
                )

                if routing["local_count"] != count:
                    raise RuntimeError(
                        "Recovered workers are missing from routing"
                    )

                eligible_s = time.perf_counter() - started

                rows.append({
                    "trial": trial,
                    "workers": count,
                    "startup_s": round(startup_s, 4),
                    "registration_s": round(registration_s, 4),
                    "registry_eligible_s": round(eligible_s, 4),
                    "local_count": routing["local_count"],
                    "complete": True,
                })

                print(
                    f"Workers={count}, trial={trial}: "
                    f"startup={startup_s:.3f}s, "
                    f"registration={registration_s:.3f}s, "
                    f"eligible={eligible_s:.3f}s"
                )

    save_csv("recovery_worker_scaling.csv", rows)


def benchmark_concurrency(tmp, trials, count):
    rows = []

    print("\n=== Concurrent registration and heartbeat updates ===")

    for trial in range(1, trials + 1):
        for mode in ("sequential", "concurrent"):
            directory = tmp / f"concurrency-{trial}-{mode}"
            directory.mkdir()

            with middleware(
                directory,
                persistence=True,
                label=f"concurrency-{trial}-{mode}",
            ) as (base, _):

                phases = [
                    ("registration", "/register", register_payload),
                    ("heartbeat", "/heartbeat", heartbeat_payload),
                ]

                for phase, path, payload_fn in phases:
                    started = time.perf_counter()

                    if mode == "sequential":
                        for i in range(1, count + 1):
                            api(base, path, payload_fn(i))

                    else:
                        with ThreadPoolExecutor(
                            max_workers=min(8, count)
                        ) as executor:

                            futures = [
                                executor.submit(
                                    api, base, path, payload_fn(i)
                                )
                                for i in range(1, count + 1)
                            ]

                            for future in futures:
                                future.result()

                    elapsed = time.perf_counter() - started

                    snapshot = api(base, "/replication/workers")

                    if snapshot["local_count"] != count:
                        raise RuntimeError(
                            "Worker update was lost"
                        )

                    throughput = count / elapsed

                    rows.append({
                        "trial": trial,
                        "mode": mode,
                        "phase": phase,
                        "workers": count,
                        "elapsed_s": round(elapsed, 4),
                        "operations_s": round(throughput, 3),
                        "successes": count,
                        "failures": 0,
                    })

                    print(
                        f"{phase}, {mode}, trial={trial}: "
                        f"{throughput:.2f} ops/s"
                    )

    save_csv("concurrent_updates.csv", rows)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--trials", type=int, default=3)

    parser.add_argument(
        "--workers",
        default="1,3,5",
        help="Comma-separated worker counts",
    )

    parser.add_argument(
        "--concurrent-workers",
        type=int,
        default=10,
    )

    args = parser.parse_args()

    counts = [int(x) for x in args.workers.split(",")]

    if args.trials < 1 or args.concurrent_workers < 1:
        parser.error("Trial and worker counts must be positive")

    if not counts or min(counts) < 1:
        parser.error("Worker counts must be positive")

    if max(counts + [args.concurrent_workers]) > 100:
        parser.error("Maximum supported worker count is 100")

    with tempfile.TemporaryDirectory() as temporary:
        tmp = Path(temporary)

        benchmark_startup(tmp, args.trials)

        benchmark_scaling(
            tmp,
            args.trials,
            counts,
        )

        benchmark_concurrency(
            tmp,
            args.trials,
            args.concurrent_workers,
        )

    print("\n=== All recovery benchmarks completed ===")


if __name__ == "__main__":
    main()
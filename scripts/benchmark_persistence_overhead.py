
"""Compare registry mutation latency with and without SQLite persistence."""

import argparse
import csv
import statistics
import sys
import tempfile
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "middleware"))

from persistence import PersistentRegistryStore
from registry import VersionedWorkerRegistry


OPERATIONS = (
    "local_update",
    "remote_update",
    "worker_deletion",
    "worker_reregistration",
    "sqlite_save",
    "sqlite_load",
)


def worker(number):
    return {
        "worker_id": f"worker-{number}",
        "host": "127.0.0.1",
        "port": 9100 + number,
        "models": ["llama"],
        "status": "healthy",
        "active_requests": 0,
        "capacity": 4,
        "cpu_load_1m": 0.2,
        "hardware": {"cpu_cores": 4},
    }


def percentile(values, percentage):
    ordered = sorted(values)

    if len(ordered) == 1:
        return ordered[0]

    position = (len(ordered) - 1) * percentage / 100
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower

    return (
        ordered[lower]
        + (ordered[upper] - ordered[lower]) * fraction
    )


def measure(samples, trial, mode, operation, fn, collect):
    start = time.perf_counter_ns()
    result = fn()
    elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000

    if collect:
        samples.append({
            "trial": trial,
            "mode": mode,
            "operation": operation,
            "latency_ms": elapsed_ms,
        })

    return result


def run_trial(args, trial, enabled, temp_dir, samples):
    mode = "sqlite" if enabled else "memory"

    store = (
        PersistentRegistryStore(
            temp_dir / f"trial-{trial}.db",
            "middleware-1"
        )
        if enabled else None
    )

    registry = VersionedWorkerRegistry(
        "middleware-1",
        persistence_store=store
    )

    workers = [
        worker(number)
        for number in range(1, args.workers + 1)
    ]

    registry.sync_local_workers(workers)

    total = args.warmup + args.operations

    # 1. Local worker updates
    for i in range(total):
        workers[0]["last_heartbeat"] = i + 1

        measure(
            samples, trial, mode, "local_update",
            lambda: registry.sync_local_workers(workers),
            i >= args.warmup,
        )

    # 2. Accepted remote updates
    for i in range(total):
        remote = {
            **worker(99),
            "worker_id": "remote-worker",
            "owner": "middleware-2",
            "version": i + 1,
            "deleted": False,
        }

        outcome = measure(
            samples, trial, mode, "remote_update",
            lambda: registry.apply_remote(remote),
            i >= args.warmup,
        )

        if outcome not in ("added", "updated"):
            raise RuntimeError(
                f"Unexpected replication outcome: {outcome}"
            )

    # 3. Worker deletion and re-registration
    # Each iteration creates a tombstone, then restores
    # the deleted worker with a newer local version.
    for i in range(total):
        collect = i >= args.warmup

        measure(
            samples, trial, mode, "worker_deletion",
            lambda: registry.sync_local_workers(workers[:-1]),
            collect,
        )

        measure(
            samples, trial, mode, "worker_reregistration",
            lambda: registry.sync_local_workers(workers),
            collect,
        )

    # 4. Direct SQLite snapshot operations
    if enabled:
        snapshot = registry.export_persistent_state()

        for i in range(total):
            collect = i >= args.warmup

            measure(
                samples, trial, mode, "sqlite_save",
                lambda: store.save_snapshot(snapshot),
                collect,
            )

            loaded = measure(
                samples, trial, mode, "sqlite_load",
                store.load_snapshot,
                collect,
            )

            if loaded != snapshot:
                raise RuntimeError("SQLite snapshot mismatch")

        if store.load_snapshot() != registry.export_persistent_state():
            raise RuntimeError(
                "Persistent and in-memory registry states differ"
            )

    print(f"  {mode}: complete")


def write_csv(path, rows, columns):
    with path.open(
        "w", newline="", encoding="utf-8"
    ) as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def summarize(samples, path):
    grouped = defaultdict(list)

    for sample in samples:
        key = (sample["operation"], sample["mode"])
        grouped[key].append(sample["latency_ms"])

    summary = []
    means = {}

    for operation in OPERATIONS:
        for mode in ("memory", "sqlite"):
            values = grouped.get((operation, mode))

            if not values:
                continue

            mean_ms = statistics.mean(values)
            means[(operation, mode)] = mean_ms

            summary.append({
                "operation": operation,
                "mode": mode,
                "samples": len(values),
                "mean_ms": round(mean_ms, 5),
                "median_ms": round(statistics.median(values), 5),
                "p95_ms": round(percentile(values, 95), 5),
                "p99_ms": round(percentile(values, 99), 5),
                "min_ms": round(min(values), 5),
                "max_ms": round(max(values), 5),
                "throughput_ops_s": round(1000 / mean_ms, 2),
            })

    write_csv(
        path,
        summary,
        (
            "operation", "mode", "samples", "mean_ms",
            "median_ms", "p95_ms", "p99_ms",
            "min_ms", "max_ms", "throughput_ops_s",
        ),
    )

    print("\n=== Persistence Overhead Summary ===")
    print(
        f"{'Operation':<25} {'Memory (ms)':>12} "
        f"{'SQLite (ms)':>12} {'Slowdown':>10}"
    )

    for operation in OPERATIONS:
        memory = means.get((operation, "memory"))
        sqlite = means.get((operation, "sqlite"))

        if sqlite is None:
            continue

        if memory is None:
            print(
                f"{operation:<25} {'N/A':>12} "
                f"{sqlite:>12.4f} {'N/A':>10}"
            )
        else:
            print(
                f"{operation:<25} {memory:>12.4f} "
                f"{sqlite:>12.4f} "
                f"{sqlite / memory:>9.2f}x"
            )

    print(f"\nSummary saved to {path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--operations", type=int, default=50)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument(
        "--output-dir",
        default="results/fault_tolerance",
    )

    args = parser.parse_args()

    if (
        args.trials < 1
        or args.operations < 1
        or args.workers < 2
        or args.warmup < 0
    ):
        parser.error("Invalid benchmark parameters")

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    raw_path = output_dir / f"persistence_raw_{timestamp}.csv"
    summary_path = output_dir / f"persistence_summary_{timestamp}.csv"

    samples = []

    # All databases are temporary and removed afterward.
    with tempfile.TemporaryDirectory() as directory:
        temp_dir = Path(directory)

        for trial in range(1, args.trials + 1):
            print(f"\n=== Trial {trial}/{args.trials} ===")

            # Alternate order to reduce systematic bias.
            order = (
                (False, True)
                if trial % 2 else (True, False)
            )

            for enabled in order:
                run_trial(
                    args, trial, enabled,
                    temp_dir, samples,
                )

    write_csv(
        raw_path,
        samples,
        ("trial", "mode", "operation", "latency_ms"),
    )

    summarize(samples, summary_path)
    print(f"Raw results saved to {raw_path}")


if __name__ == "__main__":
    main()

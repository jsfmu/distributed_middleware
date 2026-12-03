
"""Benchmark gossip convergence, tombstones, and stale-update rejection."""

import argparse
import csv
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests

NODES = {
    "middleware-1": "http://127.0.0.1:8000",
    "middleware-2": "http://127.0.0.1:8001",
    "middleware-3": "http://127.0.0.1:8002",
}

WATCHERS = ("middleware-2", "middleware-3")

COLUMNS = (
    "trial", "timestamp_utc",
    "registration_mw2_s", "registration_mw3_s",
    "registration_convergence_s",
    "synthetic_live_mw2_s", "synthetic_live_mw3_s",
    "synthetic_live_convergence_s",
    "tombstone_mw2_s", "tombstone_mw3_s",
    "tombstone_convergence_s", "stale_rejected", "passed",
)


def request_json(node, path, method="GET", payload=None):
    url = NODES[node] + path

    if method == "POST":
        response = requests.post(url, json=payload, timeout=3)
    else:
        response = requests.get(url, timeout=3)

    response.raise_for_status()
    return response.json()


def find_record(snapshot, section, owner, worker_id):
    return next(
        (
            item for item in snapshot.get(section, [])
            if item.get("owner") == owner
            and item.get("worker_id") == worker_id
        ),
        None
    )


def wait_cluster(timeout):
    deadline = time.monotonic() + timeout
    last_error = "not ready"

    while time.monotonic() < deadline:
        try:
            for node in NODES:
                health = request_json(node, "/health")

                if health.get("status") != "healthy":
                    raise RuntimeError(f"{node}: unhealthy")

                peers = request_json(node, "/peers")["peers"]
                statuses = {
                    peer["node_id"]: peer["status"]
                    for peer in peers
                }

                for other in NODES:
                    if other != node and statuses.get(other) != "healthy":
                        raise RuntimeError(
                            f"{node}: peers={statuses}"
                        )

            return

        except (
            requests.RequestException,
            KeyError,
            ValueError,
            RuntimeError
        ) as exc:
            last_error = str(exc)

        time.sleep(0.5)

    raise RuntimeError(
        f"Three-node cluster is not ready: {last_error}"
    )


def wait_convergence(
    started, owner, worker_id, section,
    version, timeout, interval
):
    seen = {}
    deadline = time.perf_counter() + timeout
    last_error = None

    while time.perf_counter() < deadline:
        for node in WATCHERS:
            if node in seen:
                continue

            try:
                snapshot = request_json(
                    node, "/replication/workers"
                )

                record = find_record(
                    snapshot, section, owner, worker_id
                )

                valid = (
                    record is not None
                    and record.get("version", -1) >= version
                )

                if section == "tombstones":
                    live = find_record(
                        snapshot, "remote_workers",
                        owner, worker_id
                    )
                    valid = valid and live is None

                if valid:
                    seen[node] = time.perf_counter() - started

                    print(
                        f"  {node}: {seen[node]:.3f}s "
                        f"(v{record['version']})"
                    )

            except (
                requests.RequestException,
                KeyError,
                ValueError
            ) as exc:
                last_error = str(exc)

        if len(seen) == len(WATCHERS):
            return seen

        time.sleep(interval)

    raise RuntimeError(
        f"Timed out waiting for {section} on "
        f"{set(WATCHERS) - set(seen)}; "
        f"last_error={last_error}"
    )


def inject(record):
    """Inject controlled versioned gossip into middleware-1."""
    return request_json(
        "middleware-1",
        "/gossip",
        "POST",
        {
            "sender_id": "middleware-2",
            "workers": [record]
        }
    )


def run(args):
    wait_cluster(args.startup_timeout)

    suffix = uuid.uuid4().hex[:10]
    worker_id = f"bench-register-{suffix}"
    synthetic_id = f"bench-version-{suffix}"

    print("Cluster ready: 3 nodes and healthy peers")

    # Experiment 1: real owner-side registration.
    # No actual worker process is started for this test record.

    print("\n1. Owner-generated registration propagation")

    started = time.perf_counter()

    request_json(
        "middleware-1",
        "/register",
        "POST",
        {
            "worker_id": worker_id,
            "host": "127.0.0.1",
            "port": 9198,
            "models": ["benchmark-gossip-only"]
        }
    )

    source = request_json(
        "middleware-1", "/replication/workers"
    )

    record = find_record(
        source, "local_workers",
        "middleware-1", worker_id
    )

    if record is None:
        raise RuntimeError(
            "Registration did not create a versioned record"
        )

    registered = wait_convergence(
        started,
        "middleware-1",
        worker_id,
        "remote_workers",
        record["version"],
        args.timeout,
        args.poll_interval
    )

    # Experiment 2: synthetic remote state.
    # This is a controlled replication test, not an
    # owner-generated worker update.

    print("\n2. Synthetic versioned gossip propagation")

    synthetic = {
        "owner": "benchmark-owner",
        "worker_id": synthetic_id,
        "version": 7,
        "deleted": False,
        "host": "127.0.0.1",
        "port": 9199,
        "models": ["benchmark-gossip-only"],
        "status": "healthy",
        "active_requests": 0,
        "capacity": None,
        "cpu_load_1m": None,
        "hardware": {}
    }

    started = time.perf_counter()
    inject(synthetic)

    live = wait_convergence(
        started,
        "benchmark-owner",
        synthetic_id,
        "remote_workers",
        7,
        args.timeout,
        args.poll_interval
    )

    # Experiment 3: propagate a newer tombstone.

    print("\n3. Synthetic tombstone propagation")

    tombstone = {
        "owner": "benchmark-owner",
        "worker_id": synthetic_id,
        "version": 8,
        "deleted": True
    }

    started = time.perf_counter()
    inject(tombstone)

    deleted = wait_convergence(
        started,
        "benchmark-owner",
        synthetic_id,
        "tombstones",
        8,
        args.timeout,
        args.poll_interval
    )

    # Experiment 4: an older live record must not
    # resurrect a deleted worker.

    print("\n4. Stale resurrection rejection")

    inject(synthetic)
    time.sleep(args.poll_interval)

    stale_rejected = True

    for node in NODES:
        state = request_json(
            node, "/replication/workers"
        )

        tomb = find_record(
            state,
            "tombstones",
            "benchmark-owner",
            synthetic_id
        )

        live_record = find_record(
            state,
            "remote_workers",
            "benchmark-owner",
            synthetic_id
        )

        if (
            tomb is None
            or tomb["version"] != 8
            or live_record is not None
        ):
            stale_rejected = False

    print(
        "  Older live record rejected on all 3 nodes: "
        f"{stale_rejected}"
    )

    row = {
        "trial": args.trial,
        "timestamp_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "registration_mw2_s": round(
            registered["middleware-2"], 4
        ),
        "registration_mw3_s": round(
            registered["middleware-3"], 4
        ),
        "registration_convergence_s": round(
            max(registered.values()), 4
        ),
        "synthetic_live_mw2_s": round(
            live["middleware-2"], 4
        ),
        "synthetic_live_mw3_s": round(
            live["middleware-3"], 4
        ),
        "synthetic_live_convergence_s": round(
            max(live.values()), 4
        ),
        "tombstone_mw2_s": round(
            deleted["middleware-2"], 4
        ),
        "tombstone_mw3_s": round(
            deleted["middleware-3"], 4
        ),
        "tombstone_convergence_s": round(
            max(deleted.values()), 4
        ),
        "stale_rejected": stale_rejected,
        "passed": stale_rejected
    }

    output = Path(args.output)
    output.parent.mkdir(
        parents=True, exist_ok=True
    )

    write_header = (
        not output.exists()
        or output.stat().st_size == 0
    )

    with output.open(
        "a", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file, fieldnames=COLUMNS
        )

        if write_header:
            writer.writeheader()

        writer.writerow(row)

    print("\nResults:")

    for key, value in row.items():
        print(f"  {key}: {value}")

    print(f"Saved to {output}")

    if not stale_rejected:
        raise SystemExit(
            "Stale resurrection was not rejected"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--trial", type=int, default=1
    )
    parser.add_argument(
        "--timeout", type=float, default=25
    )
    parser.add_argument(
        "--startup-timeout", type=float, default=30
    )
    parser.add_argument(
        "--poll-interval", type=float, default=0.2
    )
    parser.add_argument(
        "--output",
        default="results/fault_tolerance/gossip_convergence.csv"
    )

    args = parser.parse_args()

    if min(
        args.timeout,
        args.startup_timeout,
        args.poll_interval
    ) <= 0:
        parser.error(
            "Timeouts and polling interval must be positive"
        )

    run(args)


if __name__ == "__main__":
    main()

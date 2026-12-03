import csv
import re
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "docs" / "benchmark-results" / "routing" / "summary.csv"
OUT = ROOT / "docs" / "figures"

POLICIES = ["round_robin", "least_loaded", "capacity_aware"]
FIXED_CLIENTS = 12   # used by the throughput-vs-workers chart
FIXED_WORKERS = 6    # used by the latency and load-distribution charts


def read_rows():
    with DATA.open(newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        # scenario looks like "w6_c12" -> 6 workers, 12 clients
        match = re.fullmatch(r"w(\d+)_c(\d+)", r["scenario"])
        r["workers"], r["clients"] = int(match[1]), int(match[2])
    return rows


def series(rows, policy, x_field, y_field, **fixed):
    """Mean of y_field over trials, for each x value, for one policy."""
    groups = defaultdict(list)
    for r in rows:
        if r["policy"] == policy and all(r[k] == v for k, v in fixed.items()):
            groups[r[x_field]].append(float(r[y_field]))
    xs = sorted(groups)
    return xs, [statistics.mean(groups[x]) for x in xs]


def save(name, fig):
    OUT.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(OUT / name, dpi=190, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {OUT / name}")


def style(ax, ylabel):
    ax.set_ylabel(ylabel)
    ax.grid(axis="y", alpha=0.2)
    ax.set_axisbelow(True)


def throughput_vs_workers(rows):
    fig, ax = plt.subplots(figsize=(9, 5))
    for policy in POLICIES:
        xs, ys = series(rows, policy, "workers", "throughput_rps",
                        clients=FIXED_CLIENTS)
        ax.plot(xs, ys, marker="o", label=policy)
    ax.set_xlabel("Workers")
    ax.set_title(f"Throughput vs. number of workers ({FIXED_CLIENTS} clients)")
    style(ax, "Throughput (req/s)")
    ax.legend()
    save("routing_throughput_vs_workers.png", fig)


def latency_vs_clients(rows):
    fig, axes = plt.subplots(1, 2, figsize=(12, 5), sharey=True)
    for ax, field, label in [
        (axes[0], "p95_latency_ms", "P95"),
        (axes[1], "p99_latency_ms", "P99"),
    ]:
        for policy in POLICIES:
            xs, ys = series(rows, policy, "clients", field,
                            workers=FIXED_WORKERS)
            ax.plot(xs, ys, marker="o", label=policy)
        ax.set_xlabel("Concurrent clients")
        ax.set_title(f"{label} latency ({FIXED_WORKERS} workers)")
        style(ax, "Latency (ms)")
    axes[0].legend()
    save("routing_latency_vs_clients.png", fig)


def parse_distribution(text):
    # "worker-1=40, worker-2=40" -> {"worker-1": 40, "worker-2": 40}
    counts = {}
    for part in text.split(","):
        if "=" in part:
            name, count = part.strip().split("=")
            counts[name] = int(count)
    return counts


def load_distribution(rows):
    workers = [f"worker-{i}" for i in range(1, FIXED_WORKERS + 1)]
    width = 0.8 / len(POLICIES)
    fig, ax = plt.subplots(figsize=(10, 5))

    for i, policy in enumerate(POLICIES):
        runs = [r for r in rows if r["policy"] == policy
                and r["workers"] == FIXED_WORKERS
                and r["clients"] == FIXED_CLIENTS]
        if not runs:
            continue
        # Percent of requests each worker served, averaged over trials
        shares = [
            statistics.mean(
                parse_distribution(r["worker_distribution"]).get(w, 0)
                / max(1, int(r["successful"])) * 100
                for r in runs
            )
            for w in workers
        ]
        offset = (i - (len(POLICIES) - 1) / 2) * width
        ax.bar([j + offset for j in range(len(workers))], shares, width,
               label=policy)

    ax.axhline(100 / FIXED_WORKERS, color="gray", linestyle="--",
               linewidth=1, label="Even share")
    ax.set_xticks(range(len(workers)))
    ax.set_xticklabels(workers)
    ax.set_title(f"Requests per worker ({FIXED_WORKERS} workers, "
                 f"{FIXED_CLIENTS} clients)")
    style(ax, "Share of requests (%)")
    ax.legend()
    save("routing_load_distribution.png", fig)


def main():
    rows = read_rows()
    throughput_vs_workers(rows)
    latency_vs_clients(rows)
    load_distribution(rows)


if __name__ == "__main__":
    main()

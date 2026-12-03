"""Generate Phase 12 fault-tolerance benchmark figures."""

import csv
import statistics
from pathlib import Path

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "docs" / "benchmark-results"
RESULTS = ROOT / "results" / "fault_tolerance"
OUT = ROOT / "docs" / "figures"


def read_csv(path):
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def save(name, fig):
    OUT.mkdir(parents=True, exist_ok=True)

    fig.tight_layout()
    fig.savefig(OUT / name, dpi=190, bbox_inches="tight")
    plt.close(fig)

    print(f"Saved {OUT / name}")


def style(ax, ylabel="Seconds"):
    ax.set_ylabel(ylabel)
    ax.grid(axis="y", alpha=0.2)
    ax.set_axisbelow(True)


def short_outage():
    rows = read_csv(DATA / "restart_recovery_5_trials.csv")
    xs = range(1, len(rows) + 1)

    fig, ax = plt.subplots(figsize=(9, 5))

    for field, label in [
        ("restart_s", "Middleware restart"),
        ("recovery_s", "Recovery completion"),
        ("convergence_s", "Cluster convergence"),
    ]:
        ax.plot(
            xs,
            [float(r[field]) for r in rows],
            marker="o",
            label=label,
        )

    ax.set_xticks(list(xs))
    ax.set_xlabel("Trial")
    ax.set_title("Short-outage recovery")
    style(ax)
    ax.legend()

    save("short_outage_trials.png", fig)


def long_outage():
    rows = read_csv(DATA / "long_outage_recovery_5_trials.csv")
    xs = range(1, len(rows) + 1)

    fig, ax = plt.subplots(figsize=(9, 5))

    for field, label in [
        ("failover_s", "Worker failover"),
        ("restart_s", "Middleware restart"),
        ("remote_discovery_s", "Remote discovery"),
    ]:
        ax.plot(
            xs,
            [float(r[field]) for r in rows],
            marker="o",
            label=label,
        )

    ax.set_xticks(list(xs))
    ax.set_xlabel("Trial")
    ax.set_title("Long-outage recovery")
    style(ax)
    ax.legend()

    save("long_outage_trials.png", fig)


def short_timeline():
    rows = read_csv(DATA / "restart_recovery_5_trials.csv")

    restart = statistics.mean(
        float(r["restart_s"]) for r in rows
    )
    recovery = statistics.mean(
        float(r["recovery_s"]) for r in rows
    )
    convergence = statistics.mean(
        float(r["convergence_s"]) for r in rows
    )

    stages = [
        ("Middleware startup", 0, restart),
        ("Worker recovery", restart, recovery - restart),
        ("Cluster convergence", recovery, convergence - recovery),
    ]

    fig, ax = plt.subplots(figsize=(9, 4))

    for i, (label, start, duration) in enumerate(stages):
        ax.barh(
            0,
            duration,
            left=start,
            height=0.4,
            label=label,
        )

    ax.set_yticks([])
    ax.set_xlabel("Seconds from restart trigger")
    ax.set_title("Average short-outage recovery timeline")
    ax.legend(loc="upper center")
    ax.set_ylim(-0.5, 1.1)

    save("short_outage_timeline.png", fig)


def restart_comparison():
    short = read_csv(DATA / "restart_recovery_5_trials.csv")
    long = read_csv(DATA / "long_outage_recovery_5_trials.csv")

    groups = [
        [float(r["restart_s"]) for r in short],
        [float(r["restart_s"]) for r in long],
    ]

    means = [statistics.mean(g) for g in groups]
    deviations = [statistics.stdev(g) for g in groups]

    fig, ax = plt.subplots(figsize=(8, 5))

    ax.bar(
        ["Short outage", "Long outage"],
        means,
        yerr=deviations,
        capsize=5,
    )

    ax.set_title("Middleware restart time (mean and sample SD)")
    style(ax)

    save("restart_comparison.png", fig)


def historical_summaries():
    # Published five-trial aggregate measurements.
    # These are NOT reconstructed individual trial results.

    fig, ax = plt.subplots(figsize=(9, 5))

    labels = ["Registration", "Versioned update", "Tombstone"]
    means = [3.623, 2.446, 3.733]
    p95 = [6.199, 3.202, 6.468]

    xs = range(len(labels))

    ax.bar(
        [x - 0.18 for x in xs],
        means,
        width=0.36,
        label="Mean",
    )

    ax.bar(
        [x + 0.18 for x in xs],
        p95,
        width=0.36,
        label="P95",
    )

    ax.set_xticks(list(xs), labels)
    ax.set_title("Gossip convergence")
    style(ax)
    ax.legend()

    save("gossip_convergence.png", fig)

    fig, ax = plt.subplots(figsize=(9, 5))

    labels = [
        "Peer detects leader failure",
        "Replacement leader active",
        "First observed inference success",
        "Coordination available",
    ]

    values = [3.613, 4.626, 2.658, 4.633]

    ax.barh(labels, values)
    ax.set_xlabel("Seconds from leader crash")
    ax.set_title("Leader failure and replacement")
    ax.invert_yaxis()

    save("leader_failure_milestones.png", fig)


def additional_benchmarks():
    startup_file = RESULTS / "startup_comparison.csv"

    if startup_file.exists():
        rows = read_csv(startup_file)

        modes = ["memory", "sqlite_empty"]
        means = [
            statistics.mean(
                float(r["startup_s"])
                for r in rows if r["mode"] == mode
            )
            for mode in modes
        ]

        fig, ax = plt.subplots(figsize=(8, 5))

        ax.bar(["No persistence", "SQLite enabled"], means)
        ax.set_title("Middleware startup comparison")
        style(ax)

        save("persistence_startup_comparison.png", fig)

    scaling_file = RESULTS / "recovery_worker_scaling.csv"

    if scaling_file.exists():
        rows = read_csv(scaling_file)

        counts = sorted({
            int(r["workers"]) for r in rows
        })

        fig, ax = plt.subplots(figsize=(9, 5))

        for field, label in [
            ("startup_s", "Middleware startup"),
            ("registration_s", "Re-registration"),
            ("registry_eligible_s", "Routing eligibility"),
        ]:
            means = [
                statistics.mean(
                    float(r[field])
                    for r in rows
                    if int(r["workers"]) == count
                )
                for count in counts
            ]

            ax.plot(counts, means, marker="o", label=label)

        ax.set_xticks(counts)
        ax.set_xlabel("Worker count")
        ax.set_title("Recovery scaling with worker count")
        style(ax)
        ax.legend()

        save("recovery_worker_scaling.png", fig)

    concurrency_file = RESULTS / "concurrent_updates.csv"

    if concurrency_file.exists():
        rows = read_csv(concurrency_file)

        phases = ["registration", "heartbeat"]
        modes = ["sequential", "concurrent"]

        fig, ax = plt.subplots(figsize=(9, 5))

        for offset, mode in [
            (-0.18, "sequential"),
            (0.18, "concurrent"),
        ]:
            values = [
                statistics.mean(
                    float(r["operations_s"])
                    for r in rows
                    if r["phase"] == phase and r["mode"] == mode
                )
                for phase in phases
            ]

            ax.bar(
                [i + offset for i in range(len(phases))],
                values,
                width=0.36,
                label=mode.title(),
            )

        ax.set_xticks(
            list(range(len(phases))),
            ["Registration", "Heartbeat"],
        )

        ax.set_title("Sequential vs concurrent registry updates")
        style(ax, "Operations per second")
        ax.legend()

        save("concurrent_registry_updates.png", fig)


def main():
    short_outage()
    long_outage()
    short_timeline()
    restart_comparison()
    historical_summaries()
    additional_benchmarks()

    print("\nAll available figures generated.")


if __name__ == "__main__":
    main()
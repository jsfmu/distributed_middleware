
import argparse
import csv
import math
import re
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt


ROOT = Path(__file__).resolve().parents[1]

POLICIES = [
    "round_robin",
    "least_loaded",
    "capacity_aware",
    "power_of_two",
    "adaptive",
]

REQUIRED_COLUMNS = {
    "scenario",
    "policy",
    "trial",
    "requests",
    "successful",
    "failed",
    "throughput_rps",
    "mean_latency_ms",
    "p95_latency_ms",
    "p99_latency_ms",
    "worker_distribution",
}


# ------------------------------------------------------------
# CSV loading and validation
# ------------------------------------------------------------

def load_rows(path):
    if not path.is_file():
        raise FileNotFoundError(f"Summary CSV not found: {path}")

    with path.open(newline="", encoding="utf-8") as file:
        reader = csv.DictReader(file)

        missing = REQUIRED_COLUMNS - set(reader.fieldnames or [])
        if missing:
            raise ValueError(
                f"Missing CSV columns: {sorted(missing)}"
            )

        raw_rows = list(reader)

    if not raw_rows:
        raise ValueError("Summary CSV contains no data")

    rows = []
    seen = set()

    for line_number, raw in enumerate(raw_rows, start=2):
        try:
            match = re.fullmatch(
                r"w(\d+)_c(\d+)",
                raw["scenario"]
            )

            if not match:
                raise ValueError("Invalid scenario format")

            workers = int(match.group(1))
            clients = int(match.group(2))

            policy = raw["policy"]

            if policy not in POLICIES:
                # Other policies can be benchmarked separately.
                continue

            trial = int(raw["trial"])
            requests = int(raw["requests"])
            successful = int(raw["successful"])
            failed = int(raw["failed"])

            if requests <= 0 or workers <= 0 or clients <= 0:
                raise ValueError("Counts must be positive")

            if trial <= 0:
                raise ValueError("Trial must be positive")

            if successful < 0 or failed < 0:
                raise ValueError("Invalid request counts")

            if successful + failed != requests:
                raise ValueError(
                    "Successful + failed does not equal requests"
                )

            key = (workers, clients, policy, trial)

            if key in seen:
                raise ValueError(
                    f"Duplicate configuration/trial: {key}"
                )

            seen.add(key)

            row = {
                **raw,
                "workers": workers,
                "clients": clients,
                "trial": trial,
                "requests": requests,
                "successful": successful,
                "failed": failed,
                "failure_rate": 100 * failed / requests,
            }

            for field in [
                "throughput_rps",
                "mean_latency_ms",
                "p95_latency_ms",
                "p99_latency_ms",
            ]:
                value = raw[field]

                if value == "":
                    if successful == 0 and field != "throughput_rps":
                        row[field] = None
                        continue
                    raise ValueError(f"Missing value: {field}")

                number = float(value)

                if not math.isfinite(number) or number < 0:
                    raise ValueError(
                        f"Invalid numeric value for {field}"
                    )

                row[field] = number

            rows.append(row)

        except (ValueError, TypeError, KeyError) as exc:
            raise ValueError(
                f"Invalid CSV row at line {line_number}: {exc}"
            ) from exc

    if not rows:
        raise ValueError("No supported routing-policy rows found")

    return rows


# ------------------------------------------------------------
# Statistical calculations
# ------------------------------------------------------------

def mean_and_ci(values):
    """
    Return mean and approximate 95% confidence interval
    using 1.96 * sample standard error.

    For small trial counts, treat this as an approximate
    variability indicator rather than an exact interval.
    """
    if not values:
        return None, None

    mean = statistics.mean(values)

    if len(values) < 2:
        return mean, 0.0

    standard_error = (
        statistics.stdev(values) / math.sqrt(len(values))
    )

    return mean, 1.96 * standard_error


def aggregate(rows, policy, x_field, y_field, **fixed):
    groups = defaultdict(list)

    for row in rows:
        if row["policy"] != policy:
            continue

        if any(row[key] != value for key, value in fixed.items()):
            continue

        value = row[y_field]

        if value is not None:
            groups[row[x_field]].append(value)

    xs = sorted(groups)

    means = []
    errors = []

    for x in xs:
        mean, error = mean_and_ci(groups[x])
        means.append(mean)
        errors.append(error)

    return xs, means, errors


# ------------------------------------------------------------
# Plot helpers
# ------------------------------------------------------------

def save(fig, output_dir, name):
    output_dir.mkdir(parents=True, exist_ok=True)

    path = output_dir / name

    fig.tight_layout()
    fig.savefig(path, dpi=200, bbox_inches="tight")
    plt.close(fig)

    print(f"[SAVED] {path}")


def style(ax, ylabel):
    ax.set_ylabel(ylabel)
    ax.grid(axis="y", alpha=0.25)
    ax.set_axisbelow(True)


def plot_metric(
    rows,
    output_dir,
    filename,
    title,
    x_field,
    y_field,
    xlabel,
    ylabel,
    fixed,
):
    fig, ax = plt.subplots(figsize=(9, 5))

    plotted = False

    for policy in POLICIES:
        xs, means, errors = aggregate(
            rows,
            policy,
            x_field,
            y_field,
            **fixed
        )

        if not xs:
            continue

        ax.errorbar(
            xs,
            means,
            yerr=errors,
            marker="o",
            capsize=4,
            linewidth=2,
            label=policy.replace("_", " "),
        )

        plotted = True

    if not plotted:
        plt.close(fig)
        print(f"[SKIPPED] No matching data: {filename}")
        return

    ax.set_title(title)
    ax.set_xlabel(xlabel)

    style(ax, ylabel)
    ax.legend()

    save(fig, output_dir, filename)


# ------------------------------------------------------------
# Worker request distribution
# ------------------------------------------------------------

def parse_distribution(text):
    counts = {}

    if not text.strip():
        return counts

    for part in text.split(","):
        if "=" not in part:
            raise ValueError(
                f"Invalid worker distribution entry: {part}"
            )

        name, count = part.strip().split("=", 1)

        if name in counts:
            raise ValueError(f"Duplicate worker: {name}")

        value = int(count)

        if value < 0:
            raise ValueError("Negative worker request count")

        counts[name] = value

    return counts


def plot_request_distribution(
    rows,
    output_dir,
    fixed_workers,
    fixed_clients,
):
    workers = [
        f"worker-{i}"
        for i in range(1, fixed_workers + 1)
    ]

    width = 0.8 / len(POLICIES)

    fig, ax = plt.subplots(figsize=(10, 5))
    plotted = False

    for policy_index, policy in enumerate(POLICIES):
        trials = [
            row for row in rows
            if row["policy"] == policy
            and row["workers"] == fixed_workers
            and row["clients"] == fixed_clients
        ]

        if not trials:
            continue

        shares_by_worker = defaultdict(list)

        for trial in trials:
            if trial["successful"] == 0:
                continue

            counts = parse_distribution(
                trial["worker_distribution"]
            )

            if sum(counts.values()) != trial["successful"]:
                raise ValueError(
                    "Worker distribution does not match "
                    f"successful requests: {policy}, "
                    f"trial {trial['trial']}"
                )

            unexpected = set(counts) - set(workers)

            if unexpected:
                raise ValueError(
                    f"Unexpected worker IDs: {unexpected}"
                )

            for worker in workers:
                share = (
                    counts.get(worker, 0)
                    / trial["successful"]
                    * 100
                )

                shares_by_worker[worker].append(share)

        if not shares_by_worker:
            continue

        means = []
        errors = []

        for worker in workers:
            mean, error = mean_and_ci(
                shares_by_worker[worker]
            )
            means.append(mean)
            errors.append(error)

        offset = (
            policy_index - (len(POLICIES) - 1) / 2
        ) * width

        positions = [
            index + offset
            for index in range(len(workers))
        ]

        ax.bar(
            positions,
            means,
            width,
            yerr=errors,
            capsize=3,
            label=policy.replace("_", " "),
        )

        plotted = True

    if not plotted:
        plt.close(fig)
        print("[SKIPPED] No worker distribution data")
        return

    ax.axhline(
        100 / fixed_workers,
        color="gray",
        linestyle="--",
        linewidth=1,
        label="Even distribution",
    )

    ax.set_xticks(range(len(workers)))
    ax.set_xticklabels(workers)

    ax.set_title(
        "Request Distribution by Worker "
        f"({fixed_workers} workers, {fixed_clients} clients)"
    )

    style(ax, "Share of successful requests (%)")
    ax.legend()

    save(
        fig,
        output_dir,
        "routing_request_distribution.png",
    )


# ------------------------------------------------------------
# Coverage report
# ------------------------------------------------------------

def report_coverage(rows):
    print("\n[BENCHMARK COVERAGE]")

    groups = defaultdict(set)

    for row in rows:
        key = (
            row["workers"],
            row["clients"],
            row["policy"]
        )
        groups[key].add(row["trial"])

    trial_counts = [len(trials) for trials in groups.values()]

    print(f"Configurations: {len(groups)}")
    print(f"Rows: {len(rows)}")
    print(f"Minimum trials/configuration: {min(trial_counts)}")
    print(f"Maximum trials/configuration: {max(trial_counts)}")

    if min(trial_counts) != max(trial_counts):
        print("[WARNING] Unequal trial counts")

    if min(trial_counts) < 3:
        print(
            "[WARNING] Fewer than 3 trials for "
            "at least one configuration"
        )


# ------------------------------------------------------------
# Main
# ------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Plot middleware routing benchmark results"
    )

    parser.add_argument(
        "--input",
        type=Path,
        default=(
            ROOT
            / "docs"
            / "benchmark-results"
            / "routing"
            / "summary.csv"
        ),
        help="Path to benchmark summary.csv",
    )

    parser.add_argument(
        "--output-dir",
        type=Path,
        default=ROOT / "docs" / "figures",
    )

    parser.add_argument(
        "--fixed-clients",
        type=int,
        default=12,
    )

    parser.add_argument(
        "--fixed-workers",
        type=int,
        default=6,
    )

    args = parser.parse_args()

    if args.fixed_workers < 1 or args.fixed_clients < 1:
        parser.error("Fixed counts must be positive")

    rows = load_rows(args.input)
    report_coverage(rows)

    # Throughput versus worker count
    plot_metric(
        rows,
        args.output_dir,
        "routing_throughput_vs_workers.png",
        f"Throughput vs Workers ({args.fixed_clients} Clients)",
        "workers",
        "throughput_rps",
        "Number of workers",
        "Successful requests/second",
        {"clients": args.fixed_clients},
    )

    # Average latency versus concurrent clients
    plot_metric(
        rows,
        args.output_dir,
        "routing_mean_latency_vs_clients.png",
        f"Mean Latency ({args.fixed_workers} Workers)",
        "clients",
        "mean_latency_ms",
        "Concurrent clients",
        "Mean successful-request latency (ms)",
        {"workers": args.fixed_workers},
    )

    # P95 latency versus concurrent clients
    plot_metric(
        rows,
        args.output_dir,
        "routing_p95_latency_vs_clients.png",
        f"Mean Per-Trial P95 ({args.fixed_workers} Workers)",
        "clients",
        "p95_latency_ms",
        "Concurrent clients",
        "Mean per-trial P95 latency (ms)",
        {"workers": args.fixed_workers},
    )

    # P99 latency versus concurrent clients
    plot_metric(
        rows,
        args.output_dir,
        "routing_p99_latency_vs_clients.png",
        f"Mean Per-Trial P99 ({args.fixed_workers} Workers)",
        "clients",
        "p99_latency_ms",
        "Concurrent clients",
        "Mean per-trial P99 latency (ms)",
        {"workers": args.fixed_workers},
    )

    # Request failure rate
    plot_metric(
        rows,
        args.output_dir,
        "routing_failure_rate_vs_clients.png",
        f"Request Failure Rate ({args.fixed_workers} Workers)",
        "clients",
        "failure_rate",
        "Concurrent clients",
        "Failed requests (%)",
        {"workers": args.fixed_workers},
    )

    # Worker request distribution
    plot_request_distribution(
        rows,
        args.output_dir,
        args.fixed_workers,
        args.fixed_clients,
    )

    print("\n[COMPLETE] Performance plots generated")


if __name__ == "__main__":
    main()

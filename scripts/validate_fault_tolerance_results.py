"""Validate published five-trial recovery CSVs and calculate statistics."""

import csv
import math
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

FILES = {
    "short": (
        ROOT / "docs/benchmark-results/restart_recovery_5_trials.csv",
        ("restart_s", "recovery_s", "convergence_s"),
    ),
    "long": (
        ROOT / "docs/benchmark-results/long_outage_recovery_5_trials.csv",
        (
            "failover_s",
            "restart_s",
            "remote_discovery_s",
            "timeout_observed_s",
        ),
    ),
}


def validate(name, filename, fields):
    data = filename.read_bytes()

    if b"\x1b" in data or b"\x07" in data:
        raise ValueError(f"{name}: terminal escape characters found")

    with filename.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        missing = set(fields + ("failures",)) - set(reader.fieldnames or [])

        if missing:
            raise ValueError(f"{name}: missing columns {missing}")

        rows = list(reader)

    if len(rows) != 5:
        raise ValueError(f"{name}: expected 5 trials, found {len(rows)}")

    for trial, row in enumerate(rows, 1):
        for field in fields:
            value = float(row[field])

            if not math.isfinite(value) or value < 0:
                raise ValueError(f"{name} trial {trial}: invalid {field}")

        if int(row["failures"]) != 0:
            raise ValueError(f"{name} trial {trial}: failed assertions")

        if name == "short":
            restart = float(row["restart_s"])
            recovery = float(row["recovery_s"])
            convergence = float(row["convergence_s"])

            if not restart <= recovery <= convergence:
                raise ValueError("Invalid recovery event ordering")

        if name == "long":
            timeout = float(row["timeout_observed_s"])

            if not 40 <= timeout <= 60:
                raise ValueError("Unexpected recovery timeout")

    print(f"\n{name.upper()}: 5 valid trials, 0 failures")

    for field in fields:
        values = [float(row[field]) for row in rows]

        print(
            f"{field}: "
            f"mean={statistics.mean(values):.3f}s, "
            f"std={statistics.stdev(values):.3f}s, "
            f"min={min(values):.3f}s, "
            f"max={max(values):.3f}s"
        )


def main():
    for name, (filename, fields) in FILES.items():
        validate(name, filename, fields)

    print("\nPASS: benchmark CSVs are internally consistent")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError) as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        sys.exit(1)
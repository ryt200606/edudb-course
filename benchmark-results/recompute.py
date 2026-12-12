"""Recalculate the Chapter 4 timing tables from the two numeric CSV files."""
import csv
import hashlib
import math
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
HASHES = {
    "samples.csv": "48647467461a91a0226b71a6bd767476767cb028f5cce3601f1abf7e84123b6d",
    "commits.csv": "d39bd808a66e628009bd0f3a6f33b208e7cb37afcbd877ed123bd321c646c2ce",
}
PLATFORMS = {1: "Windows", 2: "WSL2"}
SIZES = (1000, 10000, 100000)
CONTROL, SINGLE, GROUP = 40, 41, 48
# Case order follows the report tables for 100,000 rows.
DETAIL = {
    2: "Point (warm)",
    4: "Range (warm)",
    6: "Correlated (warm)",
    8: "Hash join (warm)",
    1: "Point (reopened)",
    9: "One update",
    10: "Append 1,000",
    11: "Restart / query",
}


def read_csv(name):
    path = HERE / name
    if hashlib.sha256(path.read_bytes()).hexdigest() != HASHES[name]:
        raise ValueError(f"{name}: SHA-256 mismatch")
    with path.open(encoding="ascii", newline="") as data:
        for row in csv.DictReader(data):
            yield {k: float(v) if "." in v else int(v) for k, v in row.items() if v}


def load():
    groups = defaultdict(list)
    durations = defaultdict(list)
    for record in read_csv("commits.csv"):
        durations[record["sample_id"]].append(record["commit_ms"])
    for index, row in enumerate(read_csv("samples.csv"), 1):
        if row["id"] != index:
            raise ValueError(f"Unexpected sample ID at row {index}")
        case = row["case_id"]
        if case >= 12:
            timings = durations.pop(index, [])
            if len(timings) != row["commits"] or len(timings) != 8 * 2 ** (case - 12):
                raise ValueError(f"Unexpected commit count in sample {index}")
            row["commit_ms"] = timings
            row["tps"] = 1000 * row["commits"] / row["elapsed_ms"]
            row["per_sync"] = row["commits"] / row["wal_syncs"]
        groups[row["platform"], row["rows"], row["variant"], case].append(row)
    if durations:
        raise ValueError("Unmatched commit timings")
    expected = {
        (platform, size, variant, case)
        for platform in PLATFORMS for size in SIZES
        for variant in (CONTROL, SINGLE, GROUP) for case in range(1, 16)
        if variant != SINGLE or case >= 12
    }
    if set(groups) != expected:
        raise ValueError("Unexpected or missing measurement group")
    for key, rows in groups.items():
        n = 30 if key[-1] <= 8 else 7
        if sorted(r["repeat"] for r in rows) != list(range(1, n + 1)):
            raise ValueError(f"Incomplete repetitions for {key}")
    return groups


def p95(values):
    """Nearest rank, using a one-based ceiling before conversion to a list index."""
    values = sorted(values)
    return values[math.ceil(95 * len(values) / 100) - 1]


def middle(rows, field):
    return median(r[field] for r in rows)


def shown(number):
    return format(number, ",.1f" if number >= 100 else ",.2f")


def time_pair(rows):
    elapsed = [r["elapsed_ms"] for r in rows]
    return f"{shown(median(elapsed))} / {shown(p95(elapsed))}"


def print_tables(samples):
    n = sum(len(group) for group in samples.values())
    commits = sum(len(r.get("commit_ms", [])) for group in samples.values() for r in group)
    print(f"Measurement counts verified: {n:,} samples, {commits:,} individual commits.")
    print("\nPoint (reopened) and correlated predicates (warm), median / P95 in ms")
    print("OS        Rows  |       Point 4.0       |       Point 4.1       | Index pages |"
          "    Correlated 4.0     |    Correlated 4.1")
    for os_id, name in PLATFORMS.items():
        for size in SIZES:
            a, b = [samples[os_id, size, version, 1] for version in (CONTROL, GROUP)]
            x, y = [samples[os_id, size, version, 6] for version in (CONTROL, GROUP)]
            pages = f"{middle(a, 'index_pages'):,.0f} / {middle(b, 'index_pages'):,.0f}"
            print(f"{name:7} {size:7,} | {time_pair(a):>21} | {time_pair(b):>21} |"
                  f" {pages:>11} | {time_pair(x):>21} | {time_pair(y):>21}")

    for os_id, name in PLATFORMS.items():
        print(f"\n{name} / 100,000 rows / median and P95 in ms")
        print("Case              |  n |           4.0           |           4.1           | 4.1/4.0")
        for case, label in DETAIL.items():
            a, b = [samples[os_id, 100000, version, case] for version in (CONTROL, GROUP)]
            ratio = middle(b, "elapsed_ms") / middle(a, "elapsed_ms")
            print(f"{label:17} | {len(a):2d} | {time_pair(a):>23} | {time_pair(b):>23} | {ratio:.3f}")

        print(f"\n{name} / 100,000 rows / 4.1 commits")
        print("Clients | Sync mode | Median TPS | Commit P95 (ms) | Transactions/sync")
        for case in range(12, 16):
            for mode, label in ((SINGLE, "single"), (GROUP, "group-8")):
                runs = samples[os_id, 100000, mode, case]
                # Pool individual transaction latencies, not the seven run durations.
                tail = p95(t for run in runs for t in run["commit_ms"])
                print(f"{2 ** (case - 12):7} | {label:9} | {middle(runs, 'tps'):10.2f} |"
                      f" {tail:15.2f} | {middle(runs, 'per_sync'):17.2f}")

        join, update, append = [samples[os_id, 100000, GROUP, case] for case in (8, 9, 10)]
        print(f"Hash join: {middle(join, 'temp_write_bytes'):,.0f} temporary bytes written.")
        print(f"Update: {middle(update, 'dirty_pages')} dirty pages,"
              f" {middle(update, 'wal_write_bytes'):,} WAL bytes written.")
        rate = median(1000 * r["inserted_rows"] / r["elapsed_ms"] for r in append)
        print(f"Append: {rate:.1f} rows/s, {middle(append, 'growth_bytes'):,} bytes of growth.")


if __name__ == "__main__":
    try:
        print_tables(load())
    except (OSError, ValueError, KeyError, csv.Error) as error:
        sys.exit(f"Cannot verify the measurement files: {error}")

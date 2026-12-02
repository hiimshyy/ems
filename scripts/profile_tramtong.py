"""Profile the trust-annotated tram-tong overnight CSV before choosing anomaly thresholds.

Stdlib only, matches project policy. Reports: row count, timespan, sample cadence,
trust/delivery/frame_type distribution, and the number of numeric cells per metric.
Measured values, and statistics of them such as median, MAD, min, max or mean,
are never printed (AGENTS.md). ``--max-rows`` is required: a CSV with more data
rows stops with an error.

Usage: python scripts/profile_tramtong.py data/tram-tong-20261028-29-overnight-trust.csv --max-rows 100000
"""
from __future__ import annotations

import argparse
import collections
import csv
import statistics
import sys
from datetime import datetime


TRUST_COLS = ("delivery", "trust", "frame_type", "seconds_since_full_frame")


def parse_ts(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def robust(values: list[float]) -> tuple[float, float, float, float, float]:
    center = statistics.median(values)
    mad = statistics.median(abs(v - center) for v in values)
    return center, 1.4826 * mad, min(values), max(values), statistics.mean(values)


def main(path: str, max_rows: int) -> int:
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or max_rows < 1:
        raise ValueError("max_rows must be a positive integer")
    n = 0
    first = last = None
    delivery = collections.Counter()
    trust = collections.Counter()
    frame_type = collections.Counter()
    intervals_ms: list[float] = []
    prev_ts: datetime | None = None
    metric_cols: list[str] = []
    numeric = collections.Counter()

    with open(path, encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        fields = reader.fieldnames or []
        metric_cols = [c for c in fields if c not in TRUST_COLS and c != "timestamp"]
        for row in reader:
            n += 1
            if n > max_rows:
                raise ValueError(f"CSV holds more than max_rows={max_rows} data rows")
            ts = parse_ts(row["timestamp"])
            if first is None:
                first = ts
            last = ts
            if prev_ts is not None:
                intervals_ms.append((ts - prev_ts).total_seconds() * 1000.0)
            prev_ts = ts
            if "delivery" in row:
                delivery[row["delivery"]] += 1
            if "trust" in row:
                trust[row["trust"]] += 1
            if "frame_type" in row:
                frame_type[row["frame_type"]] += 1
            for c in metric_cols:
                try:
                    float(row[c])
                except (TypeError, ValueError):
                    continue
                numeric[c] += 1

    print(f"rows: {n}")
    print(f"first: {first}")
    print(f"last: {last}")
    if first and last:
        print(f"span: {(last - first)}")
    if intervals_ms:
        c, sc, lo, hi, mean = robust(intervals_ms)
        print(f"interval_ms median={c:.2f} scaledMAD={sc:.2f} min={lo:.2f} max={hi:.2f} mean={mean:.2f}")
        gaps = [i for i in intervals_ms if i > 10 * c]
        print(f"interval gaps (>10x median): count={len(gaps)} max_gap_ms={max(intervals_ms):.1f}")
    print(f"delivery: {dict(delivery)}")
    print(f"trust: {dict(trust)}")
    print(f"frame_type: {dict(frame_type)}")
    print("--- numeric cells per metric (measured values are not printed) ---")
    for c in metric_cols:
        print(f"{c}: {numeric[c]}")
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Profile a tram-tong CSV without printing measured values")
    parser.add_argument("path", nargs="?", default="data/tram-tong-20261028-29-overnight-trust.csv")
    parser.add_argument("--max-rows", type=int, required=True,
                        help="stop with an error when the CSV holds more data rows than this")
    args = parser.parse_args()
    sys.exit(main(args.path, args.max_rows))

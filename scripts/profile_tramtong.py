"""Profile the trust-annotated tram-tong overnight CSV before choosing anomaly thresholds.

Stdlib only, matches project policy. Reports: row count, timespan, sample cadence,
trust/delivery/frame_type distribution, and per-metric robust center/scale (median, MAD)
plus min/max so thresholds can be set from the data, not guessed.

Usage: python scripts/profile_tramtong.py data/tram-tong-20261028-29-overnight-trust.csv
"""
from __future__ import annotations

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


def main(path: str) -> int:
    n = 0
    first = last = None
    delivery = collections.Counter()
    trust = collections.Counter()
    frame_type = collections.Counter()
    intervals_ms: list[float] = []
    prev_ts: datetime | None = None
    metric_cols: list[str] = []
    samples: dict[str, list[float]] = {}

    with open(path, encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        fields = reader.fieldnames or []
        metric_cols = [c for c in fields if c not in TRUST_COLS and c != "timestamp"]
        for c in metric_cols:
            samples[c] = []
        for row in reader:
            n += 1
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
                    samples[c].append(float(row[c]))
                except (TypeError, ValueError):
                    pass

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
    print("--- metric robust stats (median | scaledMAD | min | max | mean) ---")
    for c in metric_cols:
        vals = samples[c]
        if not vals:
            print(f"{c}: no numeric values")
            continue
        center, scale, lo, hi, mean = robust(vals)
        print(f"{c}: {center:.4g} | {scale:.4g} | {lo:.4g} | {hi:.4g} | {mean:.4g}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "data/tram-tong-20261028-29-overnight-trust.csv"))

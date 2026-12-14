"""Visualize three Tram Tong days at three data-loss levels (off-device only).

Reads the flat metric CSV from ``decode_tram_tong_csv.py`` and draws one stacked
panel per chosen day: the chosen metric against time-of-day, with every data gap
(no message for longer than ``--gap-seconds``) shaded, plus the uncovered head
and tail of the day. The figure makes the loss levels visible at a glance.

This is exploration tooling under scripts/, not part of the stdlib-only core
engine. It plots measured values, so the PNG is written under build/ (gitignored)
and must not be committed or shared.

Usage:
    python scripts/plot_data_loss.py build/tram-tong-20261028-1207.csv \
        --out build/data-loss-3days.png \
        --days 2026-11-14 2026-11-16 2026-11-26 \
        --metric total_active_power_kw
"""

from __future__ import annotations

import argparse
import csv
import math
from datetime import datetime, timezone

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def _parse_ts(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)


def load_day(path: str, day: str, metric: str, max_rows: int):
    """Return (hours, values, gaps, cover_fraction) for one UTC day."""
    hours: list[float] = []
    values: list[float] = []
    stamps: list[datetime] = []
    count = 0
    with open(path, encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if metric not in (reader.fieldnames or []):
            raise KeyError(f"metric {metric!r} not in CSV columns")
        for row in reader:
            count += 1
            if count > max_rows:
                raise ValueError(f"CSV holds more than max_rows={max_rows} rows")
            ts_text = row["timestamp"]
            if not ts_text.startswith(day):
                continue
            ts = _parse_ts(ts_text)
            hour = ts.hour + ts.minute / 60 + ts.second / 3600 + ts.microsecond / 3.6e9
            raw = row.get(metric, "")
            hours.append(hour)
            values.append(float(raw) if raw not in ("", None) else math.nan)
            stamps.append(ts)
    return hours, values, stamps


def gap_spans(stamps, hours, gap_seconds: float):
    """Hour-of-day (start, end) spans with no data longer than gap_seconds."""
    spans: list[tuple[float, float]] = []
    if not stamps:
        return [(0.0, 24.0)], 0.0
    if hours[0] > gap_seconds / 3600:
        spans.append((0.0, hours[0]))
    for (s0, h0), (s1, h1) in zip(zip(stamps, hours), zip(stamps[1:], hours[1:])):
        if (s1 - s0).total_seconds() > gap_seconds:
            spans.append((h0, h1))
    if hours[-1] < 24.0 - gap_seconds / 3600:
        spans.append((hours[-1], 24.0))
    covered = 24.0 - sum(end - start for start, end in spans)
    return spans, max(covered / 24.0, 0.0)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", help="flat metric CSV from decode_tram_tong_csv.py")
    parser.add_argument("--out", required=True, help="PNG output path (keep under build/)")
    parser.add_argument("--days", nargs=3, required=True,
                        help="three UTC dates YYYY-MM-DD, low/medium/high loss")
    parser.add_argument("--metric", default="total_active_power_kw")
    parser.add_argument("--gap-seconds", type=float, default=60.0)
    parser.add_argument("--max-rows", type=int, default=2_000_000)
    args = parser.parse_args()

    fig, axes = plt.subplots(3, 1, figsize=(13, 9), sharex=True)
    for ax, day in zip(axes, args.days):
        hours, values, stamps = load_day(args.csv, day, args.metric, args.max_rows)
        spans, cover = gap_spans(stamps, hours, args.gap_seconds)
        # Break the line across gaps with a NaN so a no-data span is never drawn
        # as a straight interpolating ramp.
        ph: list[float] = []
        pv: list[float] = []
        for index, (hour, value) in enumerate(zip(hours, values)):
            if index and (stamps[index] - stamps[index - 1]).total_seconds() > args.gap_seconds:
                ph.append((hours[index - 1] + hour) / 2)
                pv.append(math.nan)
            ph.append(hour)
            pv.append(value)
        ax.plot(ph, pv, lw=0.5, color="#1f4e79")
        for start, end in spans:
            ax.axvspan(start, end, color="#d62728", alpha=0.18, lw=0)
        ax.set_title(f"{day}   cover={cover*100:.1f}%   gaps={len(spans)}   points={len(hours)}",
                     fontsize=11, loc="left")
        ax.set_ylabel(args.metric, fontsize=8)
        ax.grid(True, alpha=0.25)
        ax.margins(x=0)
    axes[-1].set_xlabel("time of day (UTC hours)")
    axes[-1].set_xticks(range(0, 25, 2))
    fig.suptitle(f"Tram Tong — {args.metric} across three data-loss levels "
                 f"(red = no data > {args.gap_seconds:.0f}s)", fontsize=13)
    fig.tight_layout(rect=(0, 0, 1, 0.98))
    fig.savefig(args.out, dpi=130)
    print(f"saved {args.out}  days={args.days}  metric={args.metric}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

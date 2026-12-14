"""Overlay the median/MAD baseline and its anomalies on chosen Tram Tong days.

Runs the committed detector (``tramtong_anomaly.analyze_metric``) over the whole
series of one metric, so each reading keeps its true causal history (including
across midnight), then draws the selected days:

  - the measured value,
  - the rolling baseline median (the "normal" level),
  - the decision band ``median +/- score_threshold * scale``; a reading outside
    it is an anomaly, so the band is exactly the detector's boundary,
  - anomalies coloured by severity,
  - data gaps (no message for longer than ``--gap-seconds``) shaded.

The band is absent while the baseline warms up (``insufficient_data``) after the
start of the data and after every gap reset.

Two PNGs are written: ``<prefix>-day.png`` (full days) and ``<prefix>-zoom.png``
(a window around each day's strongest anomaly). Exploration tooling only, not
part of the stdlib-only core engine. The figures show measured values, so keep
them under build/ (gitignored) and do not commit or share them. Stdout shows
counts and paths only.

Usage:
    python scripts/plot_baseline_overlay.py build/tram-tong-20261028-1207.csv \
        --metric total_active_power_kw \
        --days 2026-11-14 2026-11-16 2026-11-26 \
        --out-prefix build/baseline-overlay-active-power
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.patches import Patch

from ems_ai.tramtong_anomaly import (
    BASELINE_METRICS,
    THRESHOLD_RULES,
    _baseline_config,
    analyze_metric,
    read_all,
)


SCORABLE = [m for m in BASELINE_METRICS if m not in THRESHOLD_RULES]
UTC = timezone.utc
SEV_COLOR = {"medium": "#ff7f0e", "high": "#d62728"}


def detect_rows(path: str, metric: str, max_rows: int):
    """(timestamp, value, median, scale, status, severity, score) per reading."""
    series, _ = read_all(path, [metric], max_rows=max_rows)
    observations = series[metric]
    value_at = {
        o.timestamp: o.value
        for o in observations
        if o.quality == "valid" and o.value is not None
    }
    rows = []
    for d in analyze_metric(observations, metric):
        ev = d.evidence
        rows.append((
            d.timestamp, value_at.get(d.timestamp), ev.get("baseline_median"),
            ev.get("scale"), d.status, d.severity, d.score,
        ))
    return rows


def day_slice(rows, day: str):
    start = datetime.fromisoformat(day).replace(tzinfo=UTC)
    end = start + timedelta(days=1)
    return [r for r in rows if start <= r[0] < end], start, end


def _num(values):
    return np.array([np.nan if v is None else float(v) for v in values], dtype=float)


def gap_spans(times: list[datetime], start: datetime, end: datetime, gap_s: float):
    spans = []
    if not times:
        return [(start, end)]
    if (times[0] - start).total_seconds() > gap_s:
        spans.append((start, times[0]))
    for a, b in zip(times, times[1:]):
        if (b - a).total_seconds() > gap_s:
            spans.append((a, b))
    if (end - times[-1]).total_seconds() > gap_s:
        spans.append((times[-1], end))
    return spans


def draw(ax, sel, threshold: float, gap_s: float, start: datetime, end: datetime):
    """Draw one panel; return summary counts for its title."""
    times = [r[0] for r in sel]
    x = mdates.date2num(times) if times else np.array([])
    value, median, scale = _num(r[1] for r in sel), _num(r[2] for r in sel), _num(r[3] for r in sel)

    # Insert a NaN at every gap so no-data spans are never drawn as a ramp.
    if len(x) > 1:
        breaks = np.where(np.diff(x) * 86400 > gap_s)[0] + 1
        mid = (x[breaks - 1] + x[breaks]) / 2
        xl = np.insert(x, breaks, mid)
        vl = np.insert(value, breaks, np.nan)
        ml = np.insert(median, breaks, np.nan)
        sl = np.insert(scale, breaks, np.nan)
    else:
        xl, vl, ml, sl = x, value, median, scale

    lo, hi = ml - threshold * sl, ml + threshold * sl
    ax.fill_between(xl, lo, hi, where=~np.isnan(lo), color="#f2b134", alpha=0.25, lw=0)
    ax.plot(xl, vl, lw=0.5, color="#1f4e79")
    ax.plot(xl, ml, lw=0.9, color="#e07b00")

    counts = {"medium": 0, "high": 0}
    for sev, color in SEV_COLOR.items():
        mask = np.array([r[4] == "anomaly" and r[5] == sev for r in sel], dtype=bool)
        counts[sev] = int(mask.sum())
        if mask.any():
            ax.scatter(x[mask], value[mask], s=7, color=color, zorder=3, lw=0)

    for a, b in gap_spans(times, start, end, gap_s):
        ax.axvspan(mdates.date2num(a), mdates.date2num(b), color="#7f7f7f", alpha=0.18, lw=0)

    finite = value[np.isfinite(value)]
    if finite.size:
        pad = 0.08 * max(float(finite.max() - finite.min()), 1e-6)
        ax.set_ylim(float(finite.min()) - pad, float(finite.max()) + pad)
    ax.set_xlim(mdates.date2num(start), mdates.date2num(end))
    ax.grid(True, alpha=0.25)
    warmup = sum(1 for r in sel if r[4] == "insufficient_data")
    return counts, warmup, len(sel)


def legend_handles(threshold: float):
    from matplotlib.lines import Line2D
    return [
        Line2D([], [], color="#1f4e79", lw=1, label="value"),
        Line2D([], [], color="#e07b00", lw=1.2, label="baseline median"),
        Patch(color="#f2b134", alpha=0.35, label=f"median ± {threshold:g}·scale (decision band)"),
        Line2D([], [], marker="o", ls="", color=SEV_COLOR["medium"], label="anomaly medium"),
        Line2D([], [], marker="o", ls="", color=SEV_COLOR["high"], label="anomaly high"),
        Patch(color="#7f7f7f", alpha=0.3, label="no data"),
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv")
    parser.add_argument("--metric", required=True, choices=SCORABLE)
    parser.add_argument("--days", nargs="+", required=True, help="UTC dates YYYY-MM-DD")
    parser.add_argument("--out-prefix", required=True, help="keep under build/")
    parser.add_argument("--gap-seconds", type=float, default=60.0)
    parser.add_argument("--zoom-minutes", type=float, default=10.0,
                        help="half-width of the zoom window around the top anomaly")
    parser.add_argument("--max-rows", type=int, default=2_000_000)
    args = parser.parse_args()

    threshold = _baseline_config(BASELINE_METRICS[args.metric]).score_threshold
    rows = detect_rows(args.csv, args.metric, args.max_rows)
    fmt = mdates.DateFormatter("%H:%M", tz=UTC)

    # Full-day figure.
    fig, axes = plt.subplots(len(args.days), 1, figsize=(14, 3.3 * len(args.days)), squeeze=False)
    tops = []
    for ax, day in zip(axes[:, 0], args.days):
        sel, start, end = day_slice(rows, day)
        counts, warmup, n = draw(ax, sel, threshold, args.gap_seconds, start, end)
        ax.set_title(f"{day}   readings={n}   anomalies: medium={counts['medium']} "
                     f"high={counts['high']}   warm-up={warmup}", loc="left", fontsize=10)
        ax.set_ylabel(args.metric, fontsize=8)
        ax.xaxis.set_major_formatter(fmt)
        anomalies = [r for r in sel if r[4] == "anomaly"]
        tops.append((day, max(anomalies, key=lambda r: r[6] or 0.0) if anomalies else None))
        print(f"{day}: readings={n} medium={counts['medium']} high={counts['high']} warm_up={warmup}")
    axes[-1, 0].set_xlabel("time of day (UTC)")
    axes[0, 0].legend(handles=legend_handles(threshold), loc="upper right", fontsize=7, ncol=3)
    fig.suptitle(f"Tram Tong — {args.metric}: baseline median/MAD and anomalies", fontsize=13)
    fig.tight_layout(rect=(0, 0, 1, 0.97))
    day_path = f"{args.out_prefix}-day.png"
    fig.savefig(day_path, dpi=120)
    plt.close(fig)

    # Zoom figure around each day's strongest anomaly.
    half = timedelta(minutes=args.zoom_minutes)
    fig, axes = plt.subplots(len(tops), 1, figsize=(14, 3.3 * len(tops)), squeeze=False)
    for ax, (day, top) in zip(axes[:, 0], tops):
        if top is None:
            ax.text(0.5, 0.5, f"{day}: no anomaly", ha="center", va="center", transform=ax.transAxes)
            ax.set_axis_off()
            continue
        start, end = top[0] - half, top[0] + half
        sel = [r for r in rows if start <= r[0] < end]
        counts, warmup, n = draw(ax, sel, threshold, args.gap_seconds, start, end)
        ax.axvline(mdates.date2num(top[0]), color="#d62728", lw=0.8, ls="--")
        ax.set_title(f"{day}  zoom ±{args.zoom_minutes:g} min around strongest anomaly "
                     f"{top[0].strftime('%H:%M:%S')} (score={top[6]:.1f}, sev={top[5]})   "
                     f"medium={counts['medium']} high={counts['high']}", loc="left", fontsize=10)
        ax.set_ylabel(args.metric, fontsize=8)
        ax.xaxis.set_major_formatter(fmt)
    axes[-1, 0].set_xlabel("time (UTC)")
    axes[0, 0].legend(handles=legend_handles(threshold), loc="upper right", fontsize=7, ncol=3)
    fig.suptitle(f"Tram Tong — {args.metric}: zoom on strongest anomaly per day", fontsize=13)
    fig.tight_layout(rect=(0, 0, 1, 0.97))
    zoom_path = f"{args.out_prefix}-zoom.png"
    fig.savefig(zoom_path, dpi=120)
    plt.close(fig)

    print(f"saved {day_path}\nsaved {zoom_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

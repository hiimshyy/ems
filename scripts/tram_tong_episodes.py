"""Collapse per-reading Tram Tong anomalies into ranked system episodes.

The detectors in ``tramtong_anomaly`` score each high-rate reading, so one real
event spanning seconds or minutes produces many adjacent anomalies on several
metrics. This script groups them, in two levels, into the short event list an
operator can actually triage:

  1. Per metric: consecutive anomalies no more than ``--merge-gap`` seconds
     apart become one per-metric run (peak score, severity, count, window).
  2. System level: per-metric runs whose windows overlap or sit within
     ``--merge-gap`` of each other merge into one episode that names every
     metric involved.

``--merge-gap`` is a reporting/grouping choice, not an engineering threshold or
a detector parameter; it never changes what counts as anomalous, only how
anomalies are bundled for reading. Episodes are ranked by peak baseline/threshold
score. No measured value is printed (AGENTS.md): only timestamps, counts,
severities and dimensionless scores.

These episodes are provisional, rule-generated groupings. Only independently
reviewed labels count for evaluation (DECISIONS.md).

Usage:
    python scripts/tram_tong_episodes.py build/tram-tong-20261028-1207.csv \
        --max-rows 1000000 --merge-gap 300 --max-report 40
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass, field
from datetime import datetime

from ems_ai.tramtong_anomaly import (
    BASELINE_METRICS,
    THRESHOLD_RULES,
    analyze_metric,
    read_all,
)


_SEVERITY_RANK = {"none": 0, "low": 1, "medium": 2, "high": 3}
_RANK_SEVERITY = {rank: name for name, rank in _SEVERITY_RANK.items()}


@dataclass
class MetricRun:
    """One metric's consecutive anomalies grouped within the merge gap."""

    metric: str
    start: datetime
    end: datetime
    count: int = 0
    peak_score: float = 0.0
    peak_rank: int = 0
    event_types: set[str] = field(default_factory=set)


@dataclass
class Episode:
    """Overlapping per-metric runs read as one system-level event."""

    start: datetime
    end: datetime
    runs: list[MetricRun] = field(default_factory=list)

    @property
    def peak_score(self) -> float:
        return max(run.peak_score for run in self.runs)

    @property
    def peak_rank(self) -> int:
        return max(run.peak_rank for run in self.runs)

    @property
    def total_count(self) -> int:
        return sum(run.count for run in self.runs)

    @property
    def metrics(self) -> list[str]:
        return sorted({run.metric for run in self.runs})


def _metric_runs(metric: str, detections, merge_gap: float) -> list[MetricRun]:
    runs: list[MetricRun] = []
    current: MetricRun | None = None
    for det in detections:
        if det.status != "anomaly":
            continue
        score = det.score or 0.0
        rank = _SEVERITY_RANK.get(det.severity, 0)
        if current is not None and (det.timestamp - current.end).total_seconds() <= merge_gap:
            current.end = det.timestamp
            current.count += 1
            current.peak_score = max(current.peak_score, score)
            current.peak_rank = max(current.peak_rank, rank)
            current.event_types.add(det.event_type)
        else:
            current = MetricRun(
                metric=metric, start=det.timestamp, end=det.timestamp,
                count=1, peak_score=score, peak_rank=rank,
                event_types={det.event_type},
            )
            runs.append(current)
    return runs


def _merge_episodes(runs: list[MetricRun], merge_gap: float) -> list[Episode]:
    episodes: list[Episode] = []
    for run in sorted(runs, key=lambda r: r.start):
        if episodes and (run.start - episodes[-1].end).total_seconds() <= merge_gap:
            episode = episodes[-1]
            episode.runs.append(run)
            if run.end > episode.end:
                episode.end = run.end
        else:
            episodes.append(Episode(start=run.start, end=run.end, runs=[run]))
    return episodes


def _fmt_episode(index: int, episode: Episode) -> str:
    duration = (episode.end - episode.start).total_seconds()
    severity = _RANK_SEVERITY[episode.peak_rank]
    header = (
        f"[{index}] {episode.start.isoformat()} -> {episode.end.isoformat()} "
        f"({duration:.0f}s)  peak_score={episode.peak_score:.2f} sev={severity} "
        f"readings={episode.total_count} metrics={len(episode.metrics)}"
    )
    lines = [header]
    for run in sorted(episode.runs, key=lambda r: r.peak_score, reverse=True):
        types = ",".join(sorted(run.event_types))
        lines.append(
            f"      {run.metric}: peak={run.peak_score:.2f} "
            f"sev={_RANK_SEVERITY[run.peak_rank]} readings={run.count} [{types}]"
        )
    return "\n".join(lines)


def run(path: str, *, max_rows: int, merge_gap: float, max_report: int) -> int:
    if merge_gap < 0:
        raise ValueError("merge-gap must be nonnegative")
    metrics = list(THRESHOLD_RULES) + [m for m in BASELINE_METRICS if m not in THRESHOLD_RULES]
    series, _ = read_all(path, metrics, max_rows=max_rows)

    all_runs: list[MetricRun] = []
    per_metric_runs: dict[str, int] = {}
    for metric in metrics:
        runs = _metric_runs(metric, analyze_metric(series[metric], metric), merge_gap)
        per_metric_runs[metric] = len(runs)
        all_runs.extend(runs)

    episodes = _merge_episodes(all_runs, merge_gap)
    episodes.sort(key=lambda e: (e.peak_rank, e.peak_score), reverse=True)

    print(f"# Tram Tong anomaly episodes\nsource: {path}")
    print(f"merge_gap_seconds: {merge_gap:.0f}  (grouping choice, not a detector threshold)\n")
    print(f"system_episodes: {len(episodes)}  per_metric_runs: {sum(per_metric_runs.values())}")
    print(f"per_metric_run_counts: {per_metric_runs}\n")
    for index, episode in enumerate(episodes[:max_report], start=1):
        print(_fmt_episode(index, episode))
    if len(episodes) > max_report:
        print(f"\n... {len(episodes) - max_report} more episodes")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Rank Tram Tong anomaly episodes")
    parser.add_argument("path", help="flat metric CSV produced by decode_tram_tong_csv.py")
    parser.add_argument("--max-rows", type=int, required=True,
                        help="stop with an error when the CSV holds more data rows than this")
    parser.add_argument("--merge-gap", type=float, default=300.0,
                        help="seconds; anomalies no farther apart merge into one episode")
    parser.add_argument("--max-report", type=int, default=40,
                        help="top episodes to print, ranked by severity then peak score")
    args = parser.parse_args(argv)
    return run(args.path, max_rows=args.max_rows, merge_gap=args.merge_gap,
               max_report=args.max_report)


if __name__ == "__main__":
    sys.exit(main())

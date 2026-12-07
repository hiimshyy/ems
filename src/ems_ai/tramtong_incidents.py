"""Group anomaly detections into episodes and incidents (S5) with stable keys.

An operator looks at an *incident*, not at a detection:

1. Episode: anomaly detections of one metric whose windows overlap or lie within
   ``episode_gap_seconds`` of each other.
2. Incident: episodes of different metrics of the same meter whose windows
   overlap or lie within ``incident_gap_seconds`` (power, current and apparent
   power usually move together when the load changes). Merging is transitive.

``data_quality`` and ``insufficient_data`` detections never join an incident;
they are reported on their own (``ems-dq-event-v1``).

``event_key`` is a SHA-256 over source, meter, event type, the UTC start of the
first bucket of the incident and the rule-set id. It does not depend on a report
id, so running the same data again gives the same keys. Lifecycle for a finite
snapshot: ``open`` while the last detection is closer than
``episode_gap_seconds`` to the end of the data, ``close`` after that. Running
again with different results is handled by ``diff_events``: the same key with a
changed content is ``update`` while it was open; a closed or vanished incident
is ``retract``ed and, if it still exists, re-issued with the next revision.

Evidence carries measured values for the event file (allowed there); nothing in
this module prints them.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
import json
from typing import Iterable, Mapping, Sequence

from .bucket_detector import MetricDetection
from .pipeline_config import GroupingConfig, SEVERITIES
from .tram_tong_map import REGISTERS


SEVERITY_RANK = {name: rank for rank, name in enumerate(SEVERITIES, start=1)}
UNITS = {name: unit for _, name, unit in REGISTERS}

LIFECYCLE_OPEN = "open"
LIFECYCLE_UPDATE = "update"
LIFECYCLE_CLOSE = "close"
LIFECYCLE_RETRACT = "retract"


@dataclass(frozen=True)
class Episode:
    metric: str
    window_start: datetime
    window_end: datetime
    severity: str
    score: float
    event_type: str
    n_detections: int
    peak: Mapping[str, object]


@dataclass(frozen=True)
class Incident:
    event_key: str
    event_type: str
    window_start: datetime
    window_end: datetime
    severity: str
    score: float
    metrics: tuple[str, ...]
    episodes: tuple[Episode, ...]
    n_detections: int
    peak: Mapping[str, object]
    reportable: bool
    lifecycle: str
    content_sha256: str


def _iso(ts: datetime) -> str:
    return ts.isoformat().replace("+00:00", "Z")


def _peak(item: MetricDetection) -> dict[str, object]:
    evidence = item.detection.evidence
    peak: dict[str, object] = {
        "metric": item.metric,
        "observed": evidence.get("observed"),
        "baseline_median": evidence.get("baseline_median"),
        "unit": UNITS.get(item.metric),
    }
    if "direction" in evidence:
        peak["direction"] = evidence["direction"]
    if "unchanged_seconds" in evidence:
        peak["unchanged_seconds"] = evidence["unchanged_seconds"]
    return peak


def _better(a: MetricDetection, b: MetricDetection) -> MetricDetection:
    """The stronger of two detections: higher severity, then score, then the earlier one."""
    ka = (SEVERITY_RANK[a.detection.severity], a.detection.score or 0.0)
    kb = (SEVERITY_RANK[b.detection.severity], b.detection.score or 0.0)
    return b if kb > ka else a


def build_episodes(detections: Iterable[MetricDetection], gap_seconds: float) -> list[Episode]:
    """Episodes per metric from ``anomaly`` detections only."""
    by_metric: dict[str, list[MetricDetection]] = {}
    for item in detections:
        if item.detection.status != "anomaly":
            continue
        by_metric.setdefault(item.metric, []).append(item)
    gap = timedelta(seconds=gap_seconds)
    episodes: list[Episode] = []
    for metric in sorted(by_metric):
        items = sorted(by_metric[metric], key=lambda i: (i.detection.window_start, i.bucket_index))
        group: list[MetricDetection] = []
        end: datetime | None = None
        for item in items:
            if group and end is not None and item.detection.window_start - end > gap:
                episodes.append(_episode(metric, group))
                group, end = [], None
            group.append(item)
            end = item.detection.window_end if end is None else max(end, item.detection.window_end)
        if group:
            episodes.append(_episode(metric, group))
    return episodes


def _episode(metric: str, group: Sequence[MetricDetection]) -> Episode:
    peak = group[0]
    for item in group[1:]:
        peak = _better(peak, item)
    return Episode(
        metric=metric,
        window_start=min(i.detection.window_start for i in group),
        window_end=max(i.detection.window_end for i in group),
        severity=peak.detection.severity,
        score=peak.detection.score or 0.0,
        event_type=peak.detection.event_type,
        n_detections=len(group),
        peak=_peak(peak),
    )


def event_key(cfg: GroupingConfig, event_type: str, window_start: datetime) -> str:
    text = "|".join((cfg.source_id, cfg.meter_id, event_type, _iso(window_start), cfg.ruleset_id))
    return sha256(text.encode("utf-8")).hexdigest()


def _content_hash(core: Mapping[str, object]) -> str:
    canonical = json.dumps(core, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return sha256(canonical.encode("utf-8")).hexdigest()


def group_incidents(
    detections: Iterable[MetricDetection],
    cfg: GroupingConfig,
    *,
    data_end: datetime,
) -> list[Incident]:
    """Group anomaly detections into incidents; ``data_end`` is the end of the last bucket seen."""
    episodes = sorted(build_episodes(detections, cfg.episode_gap_seconds),
                      key=lambda e: (e.window_start, e.metric))
    gap = timedelta(seconds=cfg.incident_gap_seconds)
    clusters: list[list[Episode]] = []
    cluster_end: datetime | None = None
    for episode in episodes:
        if clusters and cluster_end is not None and episode.window_start - cluster_end <= gap:
            clusters[-1].append(episode)
            cluster_end = max(cluster_end, episode.window_end)
        else:
            clusters.append([episode])
            cluster_end = episode.window_end
    return [_incident(cluster, cfg, data_end) for cluster in clusters]


def _incident(cluster: Sequence[Episode], cfg: GroupingConfig, data_end: datetime) -> Incident:
    first = min(cluster, key=lambda e: (e.window_start, e.metric))
    peak = max(cluster, key=lambda e: (SEVERITY_RANK[e.severity], e.score, -e.window_start.timestamp()))
    start = min(e.window_start for e in cluster)
    end = max(e.window_end for e in cluster)
    metrics = tuple(sorted({e.metric for e in cluster}))
    severity = peak.severity
    closed = (data_end - end).total_seconds() > cfg.episode_gap_seconds
    core = {
        "event_type": first.event_type, "window_start": _iso(start), "window_end": _iso(end),
        "severity": severity, "score": peak.score, "metrics": list(metrics),
        "n_detections": sum(e.n_detections for e in cluster),
        "peak": dict(peak.peak),
    }
    return Incident(
        event_key=event_key(cfg, first.event_type, start),
        event_type=first.event_type,
        window_start=start, window_end=end, severity=severity, score=peak.score,
        metrics=metrics, episodes=tuple(cluster), n_detections=core["n_detections"],  # type: ignore[arg-type]
        peak=peak.peak,
        reportable=SEVERITY_RANK[severity] >= SEVERITY_RANK[cfg.report_min_severity],
        lifecycle=LIFECYCLE_CLOSE if closed else LIFECYCLE_OPEN,
        content_sha256=_content_hash(core),
    )


@dataclass(frozen=True)
class EmittedState:
    """What an earlier run already published for one ``event_key``."""

    revision: int
    lifecycle: str
    content_sha256: str


@dataclass(frozen=True)
class EventRecord:
    incident: Incident | None   # None for a retraction of an incident that no longer exists
    event_key: str
    revision: int
    lifecycle: str


def _is_open(lifecycle: str) -> bool:
    return lifecycle in (LIFECYCLE_OPEN, LIFECYCLE_UPDATE)


def initial_records(incidents: Iterable[Incident]) -> list[EventRecord]:
    return [EventRecord(i, i.event_key, 1, i.lifecycle) for i in incidents if i.reportable]


def diff_events(
    emitted: Mapping[str, EmittedState], incidents: Iterable[Incident]
) -> list[EventRecord]:
    """Records to publish so that readers end up consistent with ``incidents``.

    Nothing is emitted for an unchanged incident, so a rerun is idempotent. An
    earlier result is never rewritten silently: a published incident that
    changes after it closed, or vanishes, is retracted and re-issued under a
    higher revision.
    """
    current = {i.event_key: i for i in incidents if i.reportable}
    records: list[EventRecord] = []
    for key in sorted(current):
        incident = current[key]
        before = emitted.get(key)
        if before is None:
            records.append(EventRecord(incident, key, 1, incident.lifecycle))
        elif before.lifecycle == LIFECYCLE_RETRACT:
            records.append(EventRecord(incident, key, before.revision + 1, incident.lifecycle))
        elif (before.content_sha256 == incident.content_sha256
              and _is_open(before.lifecycle) == (incident.lifecycle == LIFECYCLE_OPEN)):
            continue
        elif before.lifecycle == LIFECYCLE_CLOSE:
            records.append(EventRecord(None, key, before.revision + 1, LIFECYCLE_RETRACT))
            records.append(EventRecord(incident, key, before.revision + 2, incident.lifecycle))
        else:  # was open: it may grow or close
            lifecycle = LIFECYCLE_CLOSE if incident.lifecycle == LIFECYCLE_CLOSE else LIFECYCLE_UPDATE
            records.append(EventRecord(incident, key, before.revision + 1, lifecycle))
    for key in sorted(set(emitted) - set(current)):
        if emitted[key].lifecycle != LIFECYCLE_RETRACT:
            records.append(EventRecord(None, key, emitted[key].revision + 1, LIFECYCLE_RETRACT))
    return records

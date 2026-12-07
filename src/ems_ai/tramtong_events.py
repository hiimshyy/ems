"""``ems-event-v1`` and ``ems-dq-event-v1`` records for the Tram Tong pipeline (S6).

Draft shapes for review with EMS, not an approved contract. The event file may
carry measured values in ``evidence.peak`` (the agreed place for them); logs and
reports must not. ``detected_at`` is the end of the processed data, not the wall
clock, so the same input, configuration and commit give byte-identical output
and the outbox can tell a repeat from a change.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from typing import Iterable, Mapping, Sequence

from .cleaning import DqSpan
from .pipeline_config import PipelineConfig
from .tramtong_buckets import Bucket, bucket_index
from .tramtong_incidents import (
    LIFECYCLE_RETRACT,
    EmittedState,
    EventRecord,
    Incident,
)


EVENT_SCHEMA = "ems-event-v1"
DQ_SCHEMA = "ems-dq-event-v1"
TIME_BASIS = "received_at"
SCORE_DEFINITION = ("robust z of bucket means: |mean - median| / scale; flatline: "
                    "unchanged seconds / flatline_seconds; not a probability")
VN_OFFSET = timedelta(hours=7)  # assumption, not yet confirmed by EMS (DECISIONS question 8)


def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _stream(cfg: PipelineConfig, metrics: Sequence[str] | None = None) -> dict[str, object]:
    stream: dict[str, object] = {
        "source_id": cfg.grouping.source_id, "meter_id": cfg.grouping.meter_id,
        "utility": cfg.grouping.utility,
    }
    if metrics is not None:
        stream["metrics"] = list(metrics)
    return stream


def incident_coverage(incident: Incident, buckets_by_index: Mapping[int, Bucket],
                      cfg: PipelineConfig) -> tuple[float, list[str]]:
    """Mean valid-reading share of the buckets under the incident, and quality flags."""
    width = cfg.buckets.bucket_seconds
    first = bucket_index(incident.window_start, width)
    last = bucket_index(incident.window_end - timedelta(microseconds=1), width)
    peak_metric = str(incident.peak["metric"])
    shares: list[float] = []
    flags: set[str] = set()
    for index in range(first, last + 1):
        bucket = buckets_by_index.get(index)
        if bucket is None:
            flags.add("missing_bucket")
            shares.append(0.0)
            continue
        view = bucket.metrics.get(peak_metric)
        shares.append(min(1.0, view.n_valid / cfg.buckets.reference_rows_per_bucket) if view else 0.0)
        if bucket.has_backlog:
            flags.add("backlog_rows_in_window")
        if bucket.has_untrusted:
            flags.add("untrusted_rows_in_window")
        if not bucket.complete:
            flags.add("partial_bucket")
    coverage = sum(shares) / len(shares) if shares else 0.0
    return round(coverage, 6), sorted(flags)


def build_event(
    record: EventRecord,
    cfg: PipelineConfig,
    *,
    detected_at: datetime,
    pipeline_version: str,
    input_ref: Mapping[str, object],
    buckets_by_index: Mapping[int, Bucket],
    tags: Sequence[str] = (),
) -> dict[str, object]:
    """One ``ems-event-v1`` object (an event or a retraction) from a record."""
    if record.lifecycle == LIFECYCLE_RETRACT:
        return {
            "schema": EVENT_SCHEMA, "event_key": record.event_key, "revision": record.revision,
            "lifecycle": LIFECYCLE_RETRACT, "kind": "anomaly", "stream": _stream(cfg),
            "detected_at": _iso(detected_at), "time_basis": TIME_BASIS,
            "pipeline_version": pipeline_version,
        }
    incident = record.incident
    assert incident is not None
    coverage, flags = incident_coverage(incident, buckets_by_index, cfg)
    hour_vn = (incident.window_start.astimezone(timezone.utc) + VN_OFFSET).hour
    return {
        "schema": EVENT_SCHEMA,
        "event_key": record.event_key,
        "revision": record.revision,
        "lifecycle": record.lifecycle,
        "kind": "anomaly",
        "stream": _stream(cfg, incident.metrics),
        "status": "anomaly",
        "severity": incident.severity,
        "score": incident.score,
        "score_definition": SCORE_DEFINITION,
        "event_type": incident.event_type,
        "window_start": _iso(incident.window_start),
        "window_end": _iso(incident.window_end),
        "detected_at": _iso(detected_at),
        "time_basis": TIME_BASIS,
        "evidence": {
            "detector": cfg.detector.detector_id,
            "rule_id": cfg.grouping.ruleset_id,
            "n_detections": incident.n_detections,
            "peak": dict(incident.peak),
            "context": {"hour_vn": hour_vn, "tags": sorted(set(tags))},
        },
        "data_quality": {"coverage": coverage, "flags": flags},
        "model_version": cfg.detector.model_version,
        "ruleset_version": cfg.grouping.ruleset_id,
        "pipeline_version": pipeline_version,
        "input_ref": dict(input_ref),
        "content_sha256": incident.content_sha256,
    }


def build_dq_events(spans: Iterable[DqSpan], cfg: PipelineConfig) -> list[dict[str, object]]:
    """``ems-dq-event-v1`` objects, ordered by time; never mixed with anomaly events."""
    out: list[dict[str, object]] = []
    seen: set[str] = set()
    for span in sorted(spans, key=lambda s: (s.window_start, s.window_end, s.type)):
        key = sha256("|".join((cfg.grouping.source_id, cfg.grouping.meter_id, span.type,
                               _iso(span.window_start), _iso(span.window_end))).encode("utf-8")).hexdigest()
        if key in seen:
            continue
        seen.add(key)
        out.append({
            "schema": DQ_SCHEMA, "dq_key": key, "type": span.type, "stream": _stream(cfg),
            "window_start": _iso(span.window_start), "window_end": _iso(span.window_end),
            "reason_code": span.type, "rows_affected": span.rows_affected,
            "time_basis": TIME_BASIS,
        })
    return out


def dumps(record: Mapping[str, object]) -> str:
    return json.dumps(record, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False)


def write_jsonl(path: str | Path, records: Sequence[Mapping[str, object]], *, max_records: int) -> str:
    """Write one record per line to a new file; return the SHA-256 of the file.

    An existing file is never overwritten, and more than ``max_records``
    records stop with an error instead of being cut.
    """
    if isinstance(max_records, bool) or not isinstance(max_records, int) or max_records < 1:
        raise ValueError("max_records must be a positive integer")
    if len(records) > max_records:
        raise ValueError(f"{len(records)} records exceed max_records={max_records}")
    data = "".join(dumps(record) + "\n" for record in records).encode("utf-8")
    with open(path, "xb") as handle:
        handle.write(data)
    return sha256(data).hexdigest()


def load_emitted_state(path: str | Path, *, max_lines: int) -> dict[str, EmittedState]:
    """Latest published revision per ``event_key`` from an earlier events file."""
    if isinstance(max_lines, bool) or not isinstance(max_lines, int) or max_lines < 1:
        raise ValueError("max_lines must be a positive integer")
    state: dict[str, EmittedState] = {}
    with open(path, encoding="utf-8") as handle:
        for count, line in enumerate(handle, start=1):
            if count > max_lines:
                raise ValueError(f"events file holds more than max_lines={max_lines} lines")
            body = json.loads(line)
            key, revision = body["event_key"], body["revision"]
            if key not in state or revision > state[key].revision:
                state[key] = EmittedState(revision, body["lifecycle"], body.get("content_sha256", ""))
    return state

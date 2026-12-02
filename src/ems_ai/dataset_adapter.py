"""Bounded adapters from persisted EMS analysis to causal L2/L3 datasets.

The PoC rule label document stores one detection timestamp, not a duration.
This adapter explicitly interprets it as the half-open interval
``[timestamp, timestamp + bucket_width)`` so it joins exactly that feature row.
The semantics must be revisited when EMS defines event windows.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import json
from math import isfinite
from typing import Mapping

from .contract import Utility
from .dataset import VersionedLabel
from .engine import EngineResult, StreamKey, StreamResult
from .features import FeatureRow, FeatureSpec, build_features
from .forecast import Sample
from .storage import SQLiteLedger


class DatasetAdapterError(ValueError):
    """Persisted labels or analysis rows cannot be mapped without ambiguity."""


_QUALITIES = frozenset({"valid", "missing", "invalid", "estimated", "late"})


def stream_id_for_key(key: StreamKey) -> str:
    """Stable, unambiguous ID from the full exact stream identity."""
    if not isinstance(key, StreamKey):
        raise DatasetAdapterError("key must be a StreamKey")
    parts = [key.source_id, key.meter_id, key.utility.value, key.metric, key.representation]
    return "ems-stream-v1:" + json.dumps(parts, ensure_ascii=False, separators=(",", ":"))


def stream_result_to_feature_rows(
    stream: StreamResult,
    *,
    resolution: timedelta,
    spec: FeatureSpec,
    max_points: int,
    accepted_qualities: frozenset[str],
) -> tuple[FeatureRow, ...]:
    """Fill every bucket between first and last observation, then build L2.

    The result's observation timestamp is the bucket end. An absent bucket is
    represented by ``Sample(value=None, quality_ok=False)``. Exceeding
    ``max_points`` raises instead of silently truncating the replay.
    """
    if not isinstance(stream, StreamResult):
        raise DatasetAdapterError("stream must be a StreamResult")
    if not isinstance(resolution, timedelta) or resolution <= timedelta(0):
        raise DatasetAdapterError("resolution must be a positive timedelta")
    if not isinstance(max_points, int) or isinstance(max_points, bool) or max_points < 1:
        raise DatasetAdapterError("max_points must be a positive integer")
    if not isinstance(accepted_qualities, frozenset) or not accepted_qualities <= _QUALITIES:
        raise DatasetAdapterError("accepted_qualities must be an explicit frozenset of known qualities")
    if not stream.observations:
        return ()

    by_time = {}
    for observation in stream.observations:
        stamp = observation.timestamp
        if not isinstance(stamp, datetime) or stamp.tzinfo is None or stamp.utcoffset() != timedelta(0):
            raise DatasetAdapterError("observation timestamps must be UTC")
        if observation.quality not in _QUALITIES:
            raise DatasetAdapterError(f"unknown observation quality: {observation.quality!r}")
        if stamp in by_time:
            raise DatasetAdapterError(f"duplicate observation timestamp: {stamp.isoformat()}")
        by_time[stamp] = observation
    first, last = min(by_time), max(by_time)
    span = last - first
    if span % resolution != timedelta(0):
        raise DatasetAdapterError("observation timestamps do not fit the requested resolution")
    if any((stamp - first) % resolution != timedelta(0) for stamp in by_time):
        raise DatasetAdapterError("some observations fall outside the requested resolution grid")
    count = span // resolution + 1
    if count > max_points:
        raise DatasetAdapterError(f"series needs {count} grid points; max_points is {max_points}")

    samples: list[Sample] = []
    for index in range(count):
        stamp = first + index * resolution
        observation = by_time.get(stamp)
        if observation is None:
            samples.append(Sample(stamp, None, False))
            continue
        value = observation.value
        numeric = (
            isinstance(value, (int, float)) and not isinstance(value, bool)
            and isfinite(value)
        )
        good = observation.quality in accepted_qualities and numeric
        samples.append(Sample(stamp, value, bool(good)))
    return build_features(samples, stream_id=stream_id_for_key(stream.stream), resolution=resolution, spec=spec)


def engine_result_to_feature_rows(
    result: EngineResult,
    *,
    resolution: timedelta,
    spec: FeatureSpec,
    max_points_per_stream: int,
    accepted_qualities: frozenset[str],
) -> dict[str, tuple[FeatureRow, ...]]:
    """Convert every stream in an EngineResult with a per-stream memory cap."""
    if not isinstance(result, EngineResult):
        raise DatasetAdapterError("result must be an EngineResult")
    output: dict[str, tuple[FeatureRow, ...]] = {}
    for stream in result.streams:
        stream_id = stream_id_for_key(stream.stream)
        if stream_id in output:
            raise DatasetAdapterError(f"duplicate stream identity: {stream_id}")
        output[stream_id] = stream_result_to_feature_rows(
            stream,
            resolution=resolution,
            spec=spec,
            max_points=max_points_per_stream,
            accepted_qualities=accepted_qualities,
        )
    return output


def _timestamp(value: object, *, field: str, doc_id: str) -> datetime:
    if not isinstance(value, str):
        raise DatasetAdapterError(f"label {doc_id!r} has invalid {field}")
    try:
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise DatasetAdapterError(f"label {doc_id!r} has invalid {field}") from exc
    if stamp.tzinfo is None or stamp.utcoffset() != timedelta(0):
        raise DatasetAdapterError(f"label {doc_id!r} {field} must be UTC")
    return stamp


def _key_from_document(value: object, *, doc_id: str) -> StreamKey:
    if not isinstance(value, Mapping):
        raise DatasetAdapterError(f"label {doc_id!r} lacks a stream key")
    try:
        return StreamKey(
            value["source_id"], value["meter_id"], Utility(value["utility"]),
            value["metric"], value["representation"],
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise DatasetAdapterError(f"label {doc_id!r} has invalid stream identity") from exc


def load_rule_labels(
    ledger: SQLiteLedger,
    *,
    report_id: str,
    rule_id: str,
    bucket_width: timedelta,
    max_records: int,
) -> tuple[VersionedLabel, ...]:
    """Read one persisted rule from one immutable report snapshot.

    ``VersionedLabel.version`` is the exact report ID. ``rule_version`` is
    retained in provenance. This avoids mixing repeated replays or versions.
    ``max_records`` bounds the total label documents scanned, not just matches.
    """
    for name, value in (("report_id", report_id), ("rule_id", rule_id)):
        if not isinstance(value, str) or not value or value.strip() != value:
            raise DatasetAdapterError(f"{name} must be a nonempty, trimmed string")
    if not isinstance(bucket_width, timedelta) or bucket_width <= timedelta(0):
        raise DatasetAdapterError("bucket_width must be a positive timedelta")
    if not isinstance(max_records, int) or isinstance(max_records, bool) or max_records < 1:
        raise DatasetAdapterError("max_records must be a positive integer")
    report = ledger.get_document("results", report_id)
    if report is None:
        raise DatasetAdapterError(f"report {report_id!r} does not exist")
    configured_width = report.get("config", {}).get("bucket_width_seconds")
    if not isinstance(configured_width, (int, float)) or configured_width != bucket_width.total_seconds():
        raise DatasetAdapterError("bucket_width differs from the persisted report configuration")
    labels: list[VersionedLabel] = []
    scanned = 0
    for record in ledger.iter_document_records("labels"):
        scanned += 1
        if scanned > max_records:
            raise DatasetAdapterError(f"label scan exceeds max_records={max_records}")
        body = record.body
        if body.get("report_id") != report_id or body.get("rule_id") != rule_id:
            continue
        doc_id = record.doc_id
        if body.get("source") != "rule" or body.get("provenance") != "auto_rule":
            raise DatasetAdapterError(f"label {doc_id!r} is not an auto-rule label")
        observed_at = _timestamp(body.get("timestamp"), field="timestamp", doc_id=doc_id)
        key = _key_from_document(body.get("stream"), doc_id=doc_id)
        rule_version = body.get("rule_version")
        value = body.get("label")
        if not isinstance(rule_version, str) or not rule_version:
            raise DatasetAdapterError(f"label {doc_id!r} lacks rule_version")
        if not isinstance(value, str) or not value:
            raise DatasetAdapterError(f"label {doc_id!r} lacks label value")
        created_at = record.created_at
        if created_at.tzinfo is None or created_at.utcoffset() != timedelta(0):
            raise DatasetAdapterError(f"label {doc_id!r} has non-UTC storage created_at")
        labels.append(
            VersionedLabel(
                label_id=doc_id,
                stream_id=stream_id_for_key(key),
                start=observed_at,
                end=observed_at + bucket_width,
                value=value,
                source="rule",
                version=report_id,
                created_at=created_at,
                provenance={
                    "report_id": report_id,
                    "rule_id": rule_id,
                    "rule_version": rule_version,
                    "origin": "auto_rule",
                },
            )
        )
    return tuple(sorted(labels, key=lambda item: (item.stream_id, item.start, item.label_id)))

"""Operator reviews of report observations, independent of auto-rule labels.

The reviewer identity and selection basis are assertions supplied to this
offline PoC. Neither identity nor unbiased sampling is verified here.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
from typing import Any, Mapping, Sequence

from .dataset import VersionedLabel
from .dataset_adapter import _key_from_document, _timestamp, stream_id_for_key
from .engine import StreamKey
from .storage import InsertOutcome, SQLiteLedger


class ObservationReviewError(ValueError):
    """An observation review or its selected source is invalid."""


@dataclass(frozen=True)
class ObservationReviewSet:
    version: str
    labels: tuple[VersionedLabel, ...]
    unresolved_count: int


_STREAM_FIELDS = ("source_id", "meter_id", "utility", "metric", "representation")
EVALUATION_SOURCE_FILES = ("observation_review.py", "dataset_adapter.py")


def evaluation_code_hash() -> str:
    """Fingerprint the selected-review evaluator and stream/time mapping."""
    digest = sha256()
    for name in EVALUATION_SOURCE_FILES:
        path = Path(__file__).parent / name
        digest.update(name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def _identifier(name: str, value: object) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise ObservationReviewError(f"{name} must be a nonempty, trimmed string")
    return value


def _positive(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ObservationReviewError(f"{name} must be a positive integer")
    return value


def _identity(key: StreamKey) -> dict[str, str]:
    if not isinstance(key, StreamKey):
        raise ObservationReviewError("stream_key must be an exact StreamKey")
    return {"source_id": key.source_id, "meter_id": key.meter_id,
            "utility": key.utility.value, "metric": key.metric,
            "representation": key.representation}


def _source(
    ledger: SQLiteLedger, report_id: str, identity: Mapping[str, str],
) -> tuple[dict[str, Any], dict[datetime, dict[str, Any]], float]:
    report = ledger.get_document("results", report_id)
    if report is None:
        raise ObservationReviewError("source report does not exist")
    config = report.get("config")
    analysis = report.get("analysis")
    if not isinstance(config, Mapping) or not isinstance(analysis, Mapping):
        raise ObservationReviewError("source report lacks config or analysis")
    width = config.get("bucket_width_seconds")
    if (isinstance(width, bool) or not isinstance(width, (int, float))
            or not isfinite(width) or width <= 0):
        raise ObservationReviewError("source report has invalid bucket width")
    streams = analysis.get("streams")
    if not isinstance(streams, list):
        raise ObservationReviewError("source report has no stream results")
    matches = [item for item in streams if isinstance(item, dict) and item.get("stream") == identity]
    if len(matches) != 1:
        raise ObservationReviewError("source report must have exactly one matching stream")
    observations = matches[0].get("observations")
    if not isinstance(observations, list):
        raise ObservationReviewError("source stream has no observations")
    by_time: dict[datetime, dict[str, Any]] = {}
    for item in observations:
        if not isinstance(item, dict):
            raise ObservationReviewError("source stream has malformed observations")
        try:
            stamp = _timestamp(item.get("timestamp"), field="timestamp", doc_id=report_id)
        except ValueError as exc:
            raise ObservationReviewError("source stream has invalid observation time") from exc
        if stamp in by_time:
            raise ObservationReviewError("source stream has duplicate observation timestamps")
        by_time[stamp] = item
    return matches[0], by_time, float(width)


def _valid_observation(item: Mapping[str, Any]) -> bool:
    value = item.get("value")
    return (item.get("quality") == "valid"
            and isinstance(value, (int, float)) and not isinstance(value, bool)
            and isfinite(value))


def record_observation_review(
    ledger: SQLiteLedger,
    *,
    review_id: str,
    report_id: str,
    stream_key: StreamKey,
    timestamp: datetime,
    reviewer_id: str,
    value: str,
    selection_basis: str,
    reason: str,
) -> InsertOutcome:
    """Append a review of one report bucket without requiring a rule label."""
    for name, item in (("review_id", review_id), ("report_id", report_id),
                       ("reviewer_id", reviewer_id), ("selection_basis", selection_basis),
                       ("reason", reason)):
        _identifier(name, item)
    if value not in {"normal", "anomaly", "unresolved"}:
        raise ObservationReviewError("value must be normal, anomaly, or unresolved")
    if not isinstance(timestamp, datetime) or timestamp.tzinfo is None or timestamp.utcoffset() != timedelta(0):
        raise ObservationReviewError("timestamp must be timezone-aware UTC")
    identity = _identity(stream_key)
    _, observations, _ = _source(ledger, report_id, identity)
    observation = observations.get(timestamp)
    if observation is None:
        raise ObservationReviewError("review must target exactly one observed bucket")
    if not _valid_observation(observation) and value != "unresolved":
        raise ObservationReviewError("nonvalid observation can only be reviewed as unresolved")
    body = {
        "schema_version": "operator-observation-review-v1",
        "report_id": report_id,
        "stream": identity,
        "timestamp": timestamp.isoformat().replace("+00:00", "Z"),
        "reviewer_id": reviewer_id,
        "value": value,
        "selection_basis": selection_basis,
        "reason": reason,
        "provenance": "operator_observation_review",
    }
    return ledger.append_document("labels", f"operator-observation-review-v1:{review_id}", body)


def load_observation_review_set(
    ledger: SQLiteLedger, review_ids: Sequence[str], *, max_reviews: int,
) -> ObservationReviewSet:
    """Resolve explicitly selected reviews into nonoverlapping L3 labels."""
    _positive("max_reviews", max_reviews)
    if isinstance(review_ids, (str, bytes)) or not isinstance(review_ids, Sequence):
        raise ObservationReviewError("review_ids must be a sequence")
    identifiers = list(review_ids)
    if not identifiers or len(identifiers) > max_reviews:
        raise ObservationReviewError("review set must be nonempty and within max_reviews")
    for item in identifiers:
        _identifier("review ID", item)
    if len(set(identifiers)) != len(identifiers):
        raise ObservationReviewError("duplicate review ID in selection")
    canonical = sorted(identifiers)
    version = "operator-observation-review-set-v1:" + sha256(
        json.dumps(canonical, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    labels: list[VersionedLabel] = []
    unresolved = 0
    targeted: set[tuple[str, datetime]] = set()
    source_cache: dict[tuple[str, str], tuple[dict[str, Any], dict[datetime, dict[str, Any]], float]] = {}
    intervals: dict[str, list[tuple[datetime, datetime]]] = defaultdict(list)
    for review_id in canonical:
        record = ledger.get_document_record("labels", review_id)
        if record is None:
            raise ObservationReviewError(f"review {review_id!r} does not exist")
        body = record.body
        if (body.get("schema_version") != "operator-observation-review-v1"
                or body.get("provenance") != "operator_observation_review"):
            raise ObservationReviewError(f"document {review_id!r} is not an observation review")
        for name in ("report_id", "reviewer_id", "selection_basis", "reason"):
            _identifier(name, body.get(name))
        if body.get("value") not in {"normal", "anomaly", "unresolved"}:
            raise ObservationReviewError("review has invalid value")
        try:
            key = _key_from_document(body.get("stream"), doc_id=review_id)
            stamp = _timestamp(body.get("timestamp"), field="timestamp", doc_id=review_id)
        except ValueError as exc:
            raise ObservationReviewError("review has invalid stream or timestamp") from exc
        stream_id = stream_id_for_key(key)
        target = (stream_id, stamp)
        if target in targeted:
            raise ObservationReviewError("multiple selected reviews target the same stream bucket")
        targeted.add(target)
        cache_key = (body["report_id"], stream_id)
        if cache_key not in source_cache:
            source_cache[cache_key] = _source(ledger, body["report_id"], _identity(key))
        _, observations, width = source_cache[cache_key]
        observation = observations.get(stamp)
        if observation is None:
            raise ObservationReviewError("review must target exactly one observed bucket")
        intervals[stream_id].append((stamp, stamp + timedelta(seconds=width)))
        if body["value"] == "unresolved":
            unresolved += 1
            continue
        if not _valid_observation(observation):
            raise ObservationReviewError("resolved review targets a nonvalid observation")
        labels.append(VersionedLabel(
            label_id=review_id, stream_id=stream_id, start=stamp,
            end=stamp + timedelta(seconds=width), value=body["value"],
            source="operator", version=version, created_at=record.created_at,
            provenance={"report_id": body["report_id"],
                        "reviewer_id": body["reviewer_id"],
                        "selection_basis": body["selection_basis"],
                        "origin": "operator_observation_review"},
        ))
    labels.sort(key=lambda item: (item.stream_id, item.start, item.label_id))
    for stream_intervals in intervals.values():
        ordered = sorted(stream_intervals)
        if any(ordered[index][0] < ordered[index - 1][1]
               for index in range(1, len(ordered))):
            raise ObservationReviewError("selected reviews overlap on one stream")
    return ObservationReviewSet(version, tuple(labels), unresolved)


def _ratio(numerator: int, denominator: int) -> float | None:
    return numerator / denominator if denominator else None


def _summary(
    counts: dict[str, int], eligible: int, eligible_valid: int,
    *, identity: tuple[str, ...] | None = None,
) -> dict[str, Any]:
    resolved = counts["tp"] + counts["fp"] + counts["fn"] + counts["tn"] + counts["abstained"]
    scored = resolved - counts["abstained"]
    selected = resolved + counts["unresolved"]
    result: dict[str, Any] = {
        "eligible_observations": eligible,
        "eligible_valid_observations": eligible_valid,
        "selected_reviews": selected,
        "resolved_reviews": resolved,
        "scored_reviews": scored,
        "abstained_reviews": counts["abstained"],
        "unresolved_reviews": counts["unresolved"],
        "review_coverage": _ratio(selected, eligible),
        "resolved_coverage_of_valid": _ratio(resolved, eligible_valid),
        "scoreable_coverage": _ratio(scored, resolved),
        "tp": counts["tp"], "fp": counts["fp"],
        "fn": counts["fn"], "tn": counts["tn"],
        "precision_on_scored_reviews": _ratio(counts["tp"], counts["tp"] + counts["fp"]),
        "recall_on_scored_reviews": _ratio(counts["tp"], counts["tp"] + counts["fn"]),
        "false_positive_rate_on_scored_reviews": _ratio(counts["fp"], counts["fp"] + counts["tn"]),
    }
    if identity is not None:
        result.update({"report_id": identity[0], "model_version": identity[1],
                       **dict(zip(_STREAM_FIELDS, identity[2:]))})
    return result


def evaluate_baseline_reviews(
    ledger: SQLiteLedger, review_ids: Sequence[str], *,
    max_reviews: int, max_eligible_observations: int,
) -> dict[str, Any]:
    """Compare baseline detections with selected observation reviews only."""
    _positive("max_eligible_observations", max_eligible_observations)
    selection = load_observation_review_set(ledger, review_ids, max_reviews=max_reviews)
    counts_by_group: dict[tuple[str, ...], dict[str, int]] = defaultdict(
        lambda: {"tp": 0, "fp": 0, "fn": 0, "tn": 0, "abstained": 0, "unresolved": 0}
    )
    eligible_by_group: dict[tuple[str, ...], tuple[int, int]] = {}
    source_cache: dict[
        tuple[str, str],
        tuple[dict[datetime, dict[str, Any]], dict[datetime, dict[str, Any]], str],
    ] = {}
    for review_id in review_ids:
        body = ledger.get_document("labels", review_id)
        assert body is not None  # validated by load_observation_review_set
        key = _key_from_document(body["stream"], doc_id=review_id)
        stamp = _timestamp(body["timestamp"], field="timestamp", doc_id=review_id)
        cache_key = (body["report_id"], stream_id_for_key(key))
        if cache_key not in source_cache:
            stream, observations, _ = _source(ledger, body["report_id"], _identity(key))
            detections = stream.get("baseline_detections")
            if not isinstance(detections, list) or not detections:
                raise ObservationReviewError("source stream has no baseline detections")
            by_time: dict[datetime, dict[str, Any]] = {}
            versions: set[str] = set()
            for item in detections:
                if not isinstance(item, dict):
                    raise ObservationReviewError("source stream has malformed baseline detections")
                try:
                    detection_time = _timestamp(
                        item.get("timestamp"), field="timestamp", doc_id=body["report_id"],
                    )
                except ValueError as exc:
                    raise ObservationReviewError("source stream has invalid baseline time") from exc
                if detection_time in by_time:
                    raise ObservationReviewError("source stream has duplicate baseline detections")
                by_time[detection_time] = item
                versions.add(_identifier("model_version", item.get("model_version")))
            if set(by_time) != set(observations) or len(versions) != 1:
                raise ObservationReviewError("baseline detections do not match source observations/version")
            source_cache[cache_key] = (observations, by_time, next(iter(versions)))
        observations, by_time, version = source_cache[cache_key]
        detection = by_time[stamp]
        identity = (body["report_id"], version, *_identity(key).values())
        counts = counts_by_group[identity]
        if identity not in eligible_by_group:
            eligible_by_group[identity] = (len(observations), sum(
                1 for item in observations.values() if _valid_observation(item)
            ))
        actual = body["value"]
        if actual == "unresolved":
            counts["unresolved"] += 1
            continue
        predicted = detection.get("status")
        if predicted in {"insufficient_data", "data_quality"}:
            counts["abstained"] += 1
        elif predicted == "anomaly" and actual == "anomaly":
            counts["tp"] += 1
        elif predicted == "anomaly":
            counts["fp"] += 1
        elif predicted == "normal" and actual == "anomaly":
            counts["fn"] += 1
        elif predicted == "normal":
            counts["tn"] += 1
        else:
            raise ObservationReviewError("baseline detection has unknown status")
    overall = {"tp": 0, "fp": 0, "fn": 0, "tn": 0, "abstained": 0, "unresolved": 0}
    groups = []
    total_eligible = 0
    total_eligible_valid = 0
    for identity in sorted(counts_by_group):
        eligible, eligible_valid = eligible_by_group[identity]
        counts = counts_by_group[identity]
        if sum(counts.values()) > eligible:
            raise ObservationReviewError("selected reviews exceed eligible observations")
        resolved = sum(counts[name] for name in ("tp", "fp", "fn", "tn", "abstained"))
        if resolved > eligible_valid:
            raise ObservationReviewError("resolved reviews exceed valid observations")
        total_eligible += eligible
        total_eligible_valid += eligible_valid
        if total_eligible > max_eligible_observations:
            raise ObservationReviewError("evaluation exceeds max_eligible_observations")
        for name, value in counts.items():
            overall[name] += value
        groups.append(_summary(counts, eligible, eligible_valid, identity=identity))
    return {
        "review_set_version": selection.version,
        "evaluation_code_hash": evaluation_code_hash(),
        "evaluation_code_hash_scope": list(EVALUATION_SOURCE_FILES),
        "scope": "selected_operator_observation_reviews_only",
        "operator_identity_verified": False,
        "sampling_independence_verified": False,
        "overall": _summary(overall, total_eligible, total_eligible_valid),
        "groups": groups,
    }

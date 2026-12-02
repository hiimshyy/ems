"""Immutable operator review records for provisional auto-rule labels.

The local CLI records an asserted reviewer ID. Authentication and approval of
reviewers belong to the future EMS integration, not this offline PoC.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
import json
from typing import Sequence

from .dataset import VersionedLabel
from .dataset_adapter import _key_from_document, _timestamp, stream_id_for_key
from .storage import InsertOutcome, SQLiteLedger


class ReviewError(ValueError):
    """A review is invalid, ambiguous, or cannot be traced to a rule label."""


@dataclass(frozen=True)
class ReviewSet:
    version: str
    labels: tuple[VersionedLabel, ...]
    unresolved_count: int


def _identifier(name: str, value: str) -> None:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise ReviewError(f"{name} must be a nonempty, trimmed string")


def record_review(
    ledger: SQLiteLedger,
    *,
    review_id: str,
    source_label_id: str,
    reviewer_id: str,
    value: str,
    reason: str,
) -> InsertOutcome:
    """Record one review; an amendment uses a new review ID."""
    for name, item in (("review_id", review_id), ("source_label_id", source_label_id),
                       ("reviewer_id", reviewer_id), ("reason", reason)):
        _identifier(name, item)
    if value not in {"normal", "anomaly", "unresolved"}:
        raise ReviewError("value must be normal, anomaly, or unresolved")
    source = ledger.get_document("labels", source_label_id)
    if source is None or source.get("source") != "rule" or source.get("provenance") != "auto_rule":
        raise ReviewError("source_label_id must identify an auto-rule label")
    report_id = source.get("report_id")
    if not isinstance(report_id, str) or ledger.get_document("results", report_id) is None:
        raise ReviewError("source rule label has no persisted report")
    body = {
        "schema_version": "operator-review-v1",
        "source_label_id": source_label_id,
        "report_id": report_id,
        "reviewer_id": reviewer_id,
        "value": value,
        "reason": reason,
        "provenance": "operator_review",
    }
    return ledger.append_document("labels", f"operator-review-v1:{review_id}", body)


def load_review_set(
    ledger: SQLiteLedger,
    review_ids: Sequence[str],
    *,
    max_reviews: int,
) -> ReviewSet:
    """Load an explicitly selected, unambiguous set of operator labels.

    Unresolved reviews remain in the immutable set but are not training targets.
    No 'latest review wins' policy is applied; conflicting selections fail.
    """
    if isinstance(max_reviews, bool) or not isinstance(max_reviews, int) or max_reviews < 1:
        raise ReviewError("max_reviews must be a positive integer")
    if isinstance(review_ids, (str, bytes)) or not isinstance(review_ids, Sequence):
        raise ReviewError("review_ids must be a sequence")
    identifiers = list(review_ids)
    if not identifiers or len(identifiers) > max_reviews:
        raise ReviewError("review set must be nonempty and within max_reviews")
    for identifier in identifiers:
        _identifier("review ID", identifier)
    if len(set(identifiers)) != len(identifiers):
        raise ReviewError("duplicate review ID in selection")

    canonical_ids = sorted(identifiers)
    version = "operator-review-set-v1:" + sha256(
        json.dumps(canonical_ids, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    labels: list[VersionedLabel] = []
    unresolved_count = 0
    seen_source_labels: set[str] = set()
    for review_id in canonical_ids:
        record = ledger.get_document_record("labels", review_id)
        if record is None:
            raise ReviewError(f"review {review_id!r} does not exist")
        body = record.body
        if body.get("schema_version") != "operator-review-v1" or body.get("provenance") != "operator_review":
            raise ReviewError(f"document {review_id!r} is not an operator review")
        source_label_id = body.get("source_label_id")
        report_id = body.get("report_id")
        reviewer_id = body.get("reviewer_id")
        value = body.get("value")
        for name, item in (("source_label_id", source_label_id), ("report_id", report_id),
                           ("reviewer_id", reviewer_id)):
            _identifier(name, item)
        if value not in {"normal", "anomaly", "unresolved"}:
            raise ReviewError(f"review {review_id!r} has invalid value")
        if source_label_id in seen_source_labels:
            raise ReviewError("multiple selected reviews target the same rule label")
        seen_source_labels.add(source_label_id)
        source = ledger.get_document("labels", source_label_id)
        if source is None or source.get("source") != "rule" or source.get("provenance") != "auto_rule":
            raise ReviewError(f"review {review_id!r} has invalid source rule label")
        if source.get("report_id") != report_id:
            raise ReviewError(f"review {review_id!r} report differs from source label")
        report = ledger.get_document("results", report_id)
        if report is None:
            raise ReviewError(f"review {review_id!r} has no source report")
        width_seconds = report.get("config", {}).get("bucket_width_seconds")
        if (isinstance(width_seconds, bool) or not isinstance(width_seconds, (int, float))
                or not 0 < width_seconds < 1e9):
            raise ReviewError(f"review {review_id!r} has invalid source bucket width")
        try:
            stamp = _timestamp(source.get("timestamp"), field="timestamp", doc_id=source_label_id)
            stream = _key_from_document(source.get("stream"), doc_id=source_label_id)
        except ValueError as exc:
            raise ReviewError(f"review {review_id!r} has invalid source stream/time") from exc
        if value == "unresolved":
            unresolved_count += 1
            continue
        labels.append(VersionedLabel(
            label_id=review_id,
            stream_id=stream_id_for_key(stream),
            start=stamp,
            end=stamp + timedelta(seconds=width_seconds),
            value=value,
            source="operator",
            version=version,
            created_at=record.created_at,
            provenance={
                "source_label_id": source_label_id,
                "report_id": report_id,
                "reviewer_id": reviewer_id,
                "origin": "operator_review",
            },
        ))

    labels.sort(key=lambda item: (item.stream_id, item.start, item.label_id))
    last_by_stream: dict[str, VersionedLabel] = {}
    for label in labels:
        last = last_by_stream.get(label.stream_id)
        if last is not None and label.start < last.end:
            raise ReviewError("selected reviews have overlapping labels for one stream")
        last_by_stream[label.stream_id] = label
    return ReviewSet(version, tuple(labels), unresolved_count)

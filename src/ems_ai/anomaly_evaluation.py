"""Evaluate auto-rule anomaly labels against explicitly selected operator reviews.

These are descriptive statistics for the reviewed subset, not field accuracy.
Reviewers are not authenticated by this offline PoC and selection can be biased.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Sequence

from .operator_review import ReviewError, load_review_set
from .storage import SQLiteLedger


_STREAM_FIELDS = ("source_id", "meter_id", "utility", "metric", "representation")


def _fraction(numerator: int, denominator: int) -> float | None:
    return numerator / denominator if denominator else None


def _group_identity(source: dict[str, Any]) -> tuple[str, ...]:
    stream = source.get("stream")
    if not isinstance(stream, dict):
        raise ReviewError("source rule label has no stream identity")
    items = [source.get("report_id"), source.get("rule_id"), source.get("rule_version")]
    items.extend(stream.get(field) for field in _STREAM_FIELDS)
    if any(not isinstance(item, str) or not item for item in items):
        raise ReviewError("source rule label has incomplete rule/stream identity")
    return tuple(items)


def _eligible_counts(report: dict[str, Any]) -> dict[tuple[str, ...], int]:
    analysis = report.get("analysis")
    if not isinstance(analysis, dict) or not isinstance(analysis.get("labels"), list):
        raise ReviewError("source report has no rule label list")
    counts: dict[tuple[str, ...], int] = defaultdict(int)
    for label in analysis["labels"]:
        if not isinstance(label, dict):
            raise ReviewError("source report contains a malformed rule label")
        stream = label.get("stream")
        if not isinstance(stream, dict):
            raise ReviewError("source report contains a label without stream")
        if label.get("label") not in {"normal", "anomaly"}:
            continue
        identity = (label.get("rule_id"), label.get("rule_version"),
                    *(stream.get(field) for field in _STREAM_FIELDS))
        if any(not isinstance(item, str) or not item for item in identity):
            raise ReviewError("source report has an incomplete rule/stream label")
        counts[identity] += 1
    return counts


def _summary(counts: dict[str, int], eligible: int, *, identity: tuple[str, ...] | None = None) -> dict[str, Any]:
    resolved = counts["tp"] + counts["fp"] + counts["fn"] + counts["tn"]
    selected = resolved + counts["unresolved"]
    result: dict[str, Any] = {
        "eligible_rule_labels": eligible,
        "selected_reviews": selected,
        "resolved_reviews": resolved,
        "unresolved_reviews": counts["unresolved"],
        "review_coverage": _fraction(selected, eligible),
        "resolved_coverage": _fraction(resolved, eligible),
        "tp": counts["tp"], "fp": counts["fp"],
        "fn": counts["fn"], "tn": counts["tn"],
        "precision_on_reviewed": _fraction(counts["tp"], counts["tp"] + counts["fp"]),
        "recall_on_reviewed": _fraction(counts["tp"], counts["tp"] + counts["fn"]),
        "false_positive_rate_on_reviewed": _fraction(counts["fp"], counts["fp"] + counts["tn"]),
    }
    if identity is not None:
        result.update({
            "report_id": identity[0],
            "rule_id": identity[1],
            "rule_version": identity[2],
            **dict(zip(_STREAM_FIELDS, identity[3:])),
        })
    return result


def evaluate_reviewed_anomalies(
    ledger: SQLiteLedger,
    review_ids: Sequence[str],
    *,
    max_reviews: int,
    max_eligible_labels: int,
) -> dict[str, Any]:
    """Return counts and conditional rates, grouped by exact rule and stream.

    All selected reviews are validated first. Both positive alerts and rule
    normals can be reviewed; the latter allow observed false negatives in this
    selected sample. Unreviewed buckets are never treated as ground truth.
    """
    if isinstance(max_eligible_labels, bool) or not isinstance(max_eligible_labels, int) or max_eligible_labels < 1:
        raise ReviewError("max_eligible_labels must be a positive integer")
    selection = load_review_set(ledger, review_ids, max_reviews=max_reviews)
    counts_by_group: dict[tuple[str, ...], dict[str, int]] = defaultdict(
        lambda: {"tp": 0, "fp": 0, "fn": 0, "tn": 0, "unresolved": 0}
    )
    eligible_by_report: dict[str, dict[tuple[str, ...], int]] = {}
    for review_id in review_ids:
        review = ledger.get_document("labels", review_id)
        assert review is not None  # checked by load_review_set
        source = ledger.get_document("labels", review["source_label_id"])
        assert source is not None
        identity = _group_identity(source)
        if identity[0] != review.get("report_id"):
            raise ReviewError("review report differs from source label")
        counts = counts_by_group[identity]
        actual = review["value"]
        if actual == "unresolved":
            counts["unresolved"] += 1
            continue
        predicted = source.get("label")
        if predicted not in {"normal", "anomaly"}:
            raise ReviewError("source rule label is not binary")
        if predicted == "anomaly" and actual == "anomaly":
            counts["tp"] += 1
        elif predicted == "anomaly":
            counts["fp"] += 1
        elif actual == "anomaly":
            counts["fn"] += 1
        else:
            counts["tn"] += 1

    groups = []
    total_eligible = 0
    overall = {"tp": 0, "fp": 0, "fn": 0, "tn": 0, "unresolved": 0}
    for identity in sorted(counts_by_group):
        report_id = identity[0]
        if report_id not in eligible_by_report:
            document = ledger.get_document("results", report_id)
            assert document is not None  # checked by load_review_set
            eligible_by_report[report_id] = _eligible_counts(document)
        eligible = eligible_by_report[report_id].get(identity[1:], 0)
        counts = counts_by_group[identity]
        if eligible < sum(counts.values()):
            raise ReviewError("selected reviews exceed eligible rule labels")
        total_eligible += eligible
        if total_eligible > max_eligible_labels:
            raise ReviewError("evaluation exceeds max_eligible_labels")
        for name, value in counts.items():
            overall[name] += value
        groups.append(_summary(counts, eligible, identity=identity))
    return {
        "review_set_version": selection.version,
        "scope": "selected_operator_reviews_only",
        "operator_identity_verified": False,
        "overall": _summary(overall, total_eligible),
        "groups": groups,
    }

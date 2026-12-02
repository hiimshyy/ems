"""Causal, system-level anomaly detectors for normalized EMS measurements.

These functions do not read meters or choose engineering limits. Callers supply
limits and version strings, then serialize the returned records into their EMS
result contract. Scores are dimensionless deviations, never probabilities.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from math import isfinite
from statistics import median
from typing import Literal, Sequence


Quality = Literal["valid", "missing", "invalid", "estimated", "late"]
Severity = Literal["none", "low", "medium", "high"]
DetectionStatus = Literal["normal", "anomaly", "insufficient_data", "data_quality"]


@dataclass(frozen=True)
class Observation:
    timestamp: datetime
    value: float | None
    quality: Quality = "valid"


@dataclass(frozen=True)
class SeverityBands:
    """Explicit score cutoffs; an anomaly below ``medium_at`` is low severity."""

    medium_at: float
    high_at: float

    def __post_init__(self) -> None:
        if not (isfinite(self.medium_at) and isfinite(self.high_at)):
            raise ValueError("severity cutoffs must be finite")
        if not (0 < self.medium_at < self.high_at):
            raise ValueError("require 0 < medium_at < high_at")

    def classify(self, score: float) -> Severity:
        if score >= self.high_at:
            return "high"
        if score >= self.medium_at:
            return "medium"
        return "low"


@dataclass(frozen=True)
class ThresholdRule:
    """Engineering bounds and the physical scale for exceedance scoring.

    ``score = exceedance / scale``. A value exactly at a bound is normal.
    The caller chooses bounds, score scale, severity cutoffs, and rule version.
    """

    rule_id: str
    version: str
    scale: float
    severity: SeverityBands
    lower: float | None = None
    upper: float | None = None

    def __post_init__(self) -> None:
        if not self.rule_id or not self.version:
            raise ValueError("rule_id and version are required")
        if self.lower is None and self.upper is None:
            raise ValueError("at least one bound is required")
        if self.lower is not None and not isfinite(self.lower):
            raise ValueError("lower must be finite")
        if self.upper is not None and not isfinite(self.upper):
            raise ValueError("upper must be finite")
        if self.lower is not None and self.upper is not None and self.lower >= self.upper:
            raise ValueError("lower must be less than upper")
        if not isfinite(self.scale) or self.scale <= 0:
            raise ValueError("scale must be positive and finite")


@dataclass(frozen=True)
class BaselineConfig:
    """Parameters for a rolling median and median absolute deviation detector.

    History contains only earlier, unique, valid observations. ``min_scale``
    is a caller-selected floor in the measurement unit for flat histories.
    The input should represent one comparable operating context; mixed shifts
    or seasonal regimes can otherwise cause legitimate behavior to be flagged.
    """

    version: str
    lookback: int
    min_history: int
    score_threshold: float
    min_scale: float
    severity: SeverityBands

    def __post_init__(self) -> None:
        if not self.version:
            raise ValueError("version is required")
        if self.min_history < 3 or self.lookback < self.min_history:
            raise ValueError("require lookback >= min_history >= 3")
        if not isfinite(self.score_threshold) or self.score_threshold <= 0:
            raise ValueError("score_threshold must be positive and finite")
        if not isfinite(self.min_scale) or self.min_scale <= 0:
            raise ValueError("min_scale must be positive and finite")
        if self.severity.medium_at < self.score_threshold:
            raise ValueError("medium severity must begin at or above detection threshold")


@dataclass(frozen=True)
class Detection:
    timestamp: datetime
    window_start: datetime
    window_end: datetime
    status: DetectionStatus
    severity: Severity
    score: float | None
    event_type: str
    evidence: dict[str, object]
    model_version: str


def grouped_observations(observations: Sequence[Observation]) -> list[tuple[datetime, list[Observation]]]:
    """Sort observations and retain duplicate timestamps as data-quality groups.

    Timestamps must be timezone aware. Equal instants with different timezone
    offsets form one group. No measurement is silently selected from duplicates.
    """

    for observation in observations:
        if observation.timestamp.tzinfo is None or observation.timestamp.utcoffset() is None:
            raise ValueError("timestamps must be timezone aware")
    ordered = sorted(observations, key=lambda item: item.timestamp)
    groups: list[tuple[datetime, list[Observation]]] = []
    for observation in ordered:
        if groups and observation.timestamp == groups[-1][0]:
            groups[-1][1].append(observation)
        else:
            groups.append((observation.timestamp, [observation]))
    return groups


def quality_issue(group: Sequence[Observation]) -> str | None:
    """Return a reason to abstain from evaluating a timestamp group."""

    if len(group) != 1:
        return "duplicate_timestamp"
    item = group[0]
    if item.quality != "valid":
        return f"quality_{item.quality}"
    if (
        item.value is None
        or isinstance(item.value, bool)
        or not isinstance(item.value, (int, float))
        or not isfinite(item.value)
    ):
        return "non_finite_or_missing_value"
    return None


def _quality_detection(
    timestamp: datetime, group: Sequence[Observation], issue: str, version: str
) -> Detection:
    return Detection(
        timestamp=timestamp,
        window_start=timestamp,
        window_end=timestamp,
        status="data_quality",
        severity="none",
        score=None,
        event_type="data_quality",
        evidence={"issue": issue, "row_count": len(group)},
        model_version=version,
    )


def detect_thresholds(
    observations: Sequence[Observation], rule: ThresholdRule
) -> list[Detection]:
    """Evaluate one engineering rule for each unique timestamp.

    Duplicate, missing, estimated, late, and invalid measurements yield a
    separate ``data_quality`` result rather than a consumption anomaly.
    """

    results: list[Detection] = []
    for timestamp, group in grouped_observations(observations):
        issue = quality_issue(group)
        if issue:
            results.append(_quality_detection(timestamp, group, issue, rule.version))
            continue
        value = group[0].value
        assert value is not None
        direction: str | None = None
        exceedance = 0.0
        bound: float | None = None
        if rule.lower is not None and value < rule.lower:
            direction, exceedance, bound = "low", rule.lower - value, rule.lower
        elif rule.upper is not None and value > rule.upper:
            direction, exceedance, bound = "high", value - rule.upper, rule.upper
        score = exceedance / rule.scale
        results.append(
            Detection(
                timestamp=timestamp,
                window_start=timestamp,
                window_end=timestamp,
                status="anomaly" if direction else "normal",
                severity=rule.severity.classify(score) if direction else "none",
                score=score,
                event_type=f"threshold_{direction}" if direction else "none",
                evidence={
                    "rule_id": rule.rule_id,
                    "value": value,
                    "bound": bound,
                    "exceedance": exceedance,
                    "scale": rule.scale,
                    "score_definition": "exceedance / scale; not a probability",
                },
                model_version=rule.version,
            )
        )
    return results


def robust_center_scale(values: Sequence[float], min_scale: float) -> tuple[float, float, float]:
    """Return median, raw MAD, and 1.4826-scaled MAD with an explicit floor."""

    center = float(median(values))
    mad = float(median(abs(value - center) for value in values))
    return center, mad, max(1.4826 * mad, min_scale)


def _score_valid_baseline(
    current: Observation, prior: Sequence[Observation], config: BaselineConfig,
) -> Detection:
    """Shared causal scoring for batch replay and finalized incremental buckets."""
    assert current.value is not None
    timestamp = current.timestamp
    if len(prior) < config.min_history:
        return Detection(
            timestamp=timestamp,
            window_start=prior[0].timestamp if prior else timestamp,
            window_end=timestamp,
            status="insufficient_data",
            severity="none",
            score=None,
            event_type="none",
            evidence={"history_count": len(prior), "required_history": config.min_history},
            model_version=config.version,
        )
    center, mad, scale = robust_center_scale(
        [float(item.value) for item in prior if item.value is not None],
        config.min_scale,
    )
    residual = current.value - center
    score = abs(residual) / scale
    anomalous = score >= config.score_threshold
    return Detection(
        timestamp=timestamp,
        window_start=prior[0].timestamp,
        window_end=timestamp,
        status="anomaly" if anomalous else "normal",
        severity=config.severity.classify(score) if anomalous else "none",
        score=score,
        event_type="baseline_deviation" if anomalous else "none",
        evidence={
            "value": current.value,
            "baseline_median": center,
            "baseline_mad": mad,
            "scale": scale,
            "residual": residual,
            "history_count": len(prior),
            "score_threshold": config.score_threshold,
            "score_definition": "absolute residual / robust scale; not a probability",
        },
        model_version=config.version,
    )


def detect_baseline_residuals(
    observations: Sequence[Observation], config: BaselineConfig
) -> list[Detection]:
    """Score each reading against earlier valid readings, without future leakage."""

    results: list[Detection] = []
    history: list[Observation] = []
    for timestamp, group in grouped_observations(observations):
        issue = quality_issue(group)
        if issue:
            results.append(_quality_detection(timestamp, group, issue, config.version))
            continue
        current = group[0]
        assert current.value is not None
        prior = history[-config.lookback :]
        results.append(_score_valid_baseline(current, prior, config))
        history.append(current)
    return results

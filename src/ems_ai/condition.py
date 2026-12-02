"""Evidence-based monitoring of persistent *system-level* changes.

The caller supplies a previously accepted reference period and recent system
measurements. Results describe a shift or trend requiring investigation; they
do not identify equipment faults, predict failures, or estimate useful life.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from math import ceil, isfinite
from statistics import median
from typing import Literal, Sequence

from .anomaly import (
    Observation,
    Severity,
    SeverityBands,
    grouped_observations,
    quality_issue,
    robust_center_scale,
)


ConditionStatus = Literal["stable", "watch", "change", "insufficient_data"]


@dataclass(frozen=True)
class ConditionConfig:
    """Explicit engineering configuration for nonoverlapping time windows.

    ``shift_threshold`` and ``trend_threshold`` are dimensionless multiples
    of the robust reference scale. ``min_scale`` is in physical measurement
    units. All thresholds and expected sampling cadence come from the caller.
    """

    version: str
    window: timedelta
    expected_interval: timedelta
    persistence_windows: int
    min_coverage: float
    min_reference: int
    min_scale: float
    shift_threshold: float
    severity: SeverityBands
    trend_threshold: float | None = None

    def __post_init__(self) -> None:
        if not self.version:
            raise ValueError("version is required")
        if self.window <= timedelta(0):
            raise ValueError("window must be positive")
        if self.expected_interval <= timedelta(0) or self.expected_interval > self.window:
            raise ValueError("expected_interval must be positive and at most window")
        if self.persistence_windows < 2:
            raise ValueError("persistence_windows must be at least 2")
        if not isfinite(self.min_coverage) or not 0 < self.min_coverage <= 1:
            raise ValueError("min_coverage must be within (0, 1]")
        if self.min_reference < 3:
            raise ValueError("min_reference must be at least 3")
        if not isfinite(self.min_scale) or self.min_scale <= 0:
            raise ValueError("min_scale must be positive and finite")
        if not isfinite(self.shift_threshold) or self.shift_threshold <= 0:
            raise ValueError("shift_threshold must be positive and finite")
        if self.trend_threshold is not None:
            if not isfinite(self.trend_threshold) or self.trend_threshold <= 0:
                raise ValueError("trend_threshold must be positive and finite")
            if self.persistence_windows < 3:
                raise ValueError("trend detection requires at least 3 windows")


@dataclass(frozen=True)
class SystemCondition:
    timestamp: datetime | None
    window_start: datetime | None
    window_end: datetime | None
    status: ConditionStatus
    investigation_priority: Severity
    score: float | None
    event_type: str
    evidence: dict[str, object]
    model_version: str


def _result(
    end: datetime | None,
    start: datetime | None,
    config: ConditionConfig,
    status: ConditionStatus,
    score: float | None,
    event_type: str,
    evidence: dict[str, object],
) -> SystemCondition:
    return SystemCondition(
        timestamp=end,
        window_start=start,
        window_end=end,
        status=status,
        investigation_priority=config.severity.classify(score) if status == "change" and score is not None else "none",
        score=score,
        event_type=event_type,
        evidence=evidence,
        model_version=config.version,
    )


def monitor_system_condition(
    reference: Sequence[Observation],
    recent: Sequence[Observation],
    config: ConditionConfig,
) -> SystemCondition:
    """Find a sustained level shift or monotonic trend in aggregate measurements.

    The reference must precede all monitored windows, preventing reference
    leakage. Timestamp duplicates and nonvalid quality flags are excluded.
    Each recent window needs enough distinct expected-cadence slots before a
    conclusion is returned. Window medians, coverage, and excluded row counts
    are included as evidence so an operator can inspect the signal.
    """

    recent_groups = grouped_observations(recent)
    if not recent_groups:
        return _result(
            None, None, config, "insufficient_data", None, "none",
            {"reason": "no_recent_observations"},
        )
    end = recent_groups[-1][0]
    start = end - config.window * config.persistence_windows
    reference_groups = grouped_observations(reference)
    if reference_groups and reference_groups[-1][0] > start:
        raise ValueError("reference overlaps monitored windows")

    reference_values = [
        float(group[0].value)
        for _, group in reference_groups
        if quality_issue(group) is None and group[0].value is not None
    ]
    excluded_reference = len(reference_groups) - len(reference_values)
    if len(reference_values) < config.min_reference:
        return _result(
            end, start, config, "insufficient_data", None, "none",
            {
                "reason": "insufficient_reference",
                "reference_count": len(reference_values),
                "required_reference": config.min_reference,
                "excluded_reference_timestamps": excluded_reference,
            },
        )
    reference_median, reference_mad, scale = robust_center_scale(
        reference_values, config.min_scale
    )

    expected_slots = ceil(config.window / config.expected_interval)
    medians: list[float | None] = []
    coverages: list[float] = []
    excluded_by_window: list[int] = []
    for index in range(config.persistence_windows - 1, -1, -1):
        upper = end - config.window * index
        lower = upper - config.window
        values: list[float] = []
        occupied_slots: set[int] = set()
        excluded = 0
        for timestamp, group in recent_groups:
            if not lower < timestamp <= upper:
                continue
            if quality_issue(group) is not None:
                excluded += 1
                continue
            value = group[0].value
            assert value is not None
            values.append(float(value))
            slot = int((upper - timestamp) / config.expected_interval)
            if 0 <= slot < expected_slots:
                occupied_slots.add(slot)
        coverage = len(occupied_slots) / expected_slots
        coverages.append(coverage)
        excluded_by_window.append(excluded)
        medians.append(float(median(values)) if values else None)

    evidence: dict[str, object] = {
        "reference_count": len(reference_values),
        "excluded_reference_timestamps": excluded_reference,
        "reference_median": reference_median,
        "reference_mad": reference_mad,
        "scale": scale,
        "window_medians": medians,
        "window_coverage": coverages,
        "excluded_timestamps_by_window": excluded_by_window,
        "min_coverage": config.min_coverage,
        "expected_slots_per_window": expected_slots,
        "score_definition": "absolute latest deviation / robust reference scale; not a probability",
    }
    if any(coverage < config.min_coverage for coverage in coverages):
        evidence["reason"] = "insufficient_window_coverage"
        return _result(end, start, config, "insufficient_data", None, "none", evidence)

    assert all(value is not None for value in medians)
    complete_medians = [value for value in medians if value is not None]
    deviations = [(value - reference_median) / scale for value in complete_medians]
    evidence["window_deviations"] = deviations
    upward_shift = all(value >= config.shift_threshold for value in deviations)
    downward_shift = all(value <= -config.shift_threshold for value in deviations)
    if upward_shift or downward_shift:
        score = min(abs(value) for value in deviations)
        evidence["score_definition"] = "minimum sustained absolute deviation / robust reference scale; not a probability"
        evidence["direction"] = "increase" if upward_shift else "decrease"
        evidence["shift_threshold"] = config.shift_threshold
        return _result(end, start, config, "change", score, "persistent_system_shift", evidence)

    step_scores = [
        (complete_medians[index] - complete_medians[index - 1]) / scale
        for index in range(1, len(complete_medians))
    ]
    evidence["window_step_scores"] = step_scores
    if config.trend_threshold is not None:
        upward_trend = all(value >= config.trend_threshold for value in step_scores)
        downward_trend = all(value <= -config.trend_threshold for value in step_scores)
        if upward_trend or downward_trend:
            score = min(abs(value) for value in step_scores)
            evidence["score_definition"] = "minimum sustained window-to-window change / robust reference scale; not a probability"
            evidence["direction"] = "increase" if upward_trend else "decrease"
            evidence["trend_threshold"] = config.trend_threshold
            return _result(end, start, config, "change", score, "persistent_system_trend", evidence)

    latest_score = abs(deviations[-1])
    latest_trend = abs(step_scores[-1]) if step_scores else 0.0
    watch = latest_score >= config.shift_threshold or (
        config.trend_threshold is not None and latest_trend >= config.trend_threshold
    )
    return _result(
        end, start, config, "watch" if watch else "stable", latest_score,
        "unconfirmed_system_change" if watch else "none", evidence,
    )

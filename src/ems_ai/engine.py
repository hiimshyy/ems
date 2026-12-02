"""Batch orchestration for the EMS AI PoC.

Plans are keyed to an exact EMS source, meter, utility, metric and measurement
representation. Every engineering threshold, metric unit, sample cadence,
forecast horizon and condition reference period is caller-supplied. The engine
does not infer a meter catalog or equipment health state.

The quality mapping below is a conservative PoC policy: identical redelivery
is audited but the first value remains usable; conflicting values are invalid,
readings after a configured gap are marked missing, late or out-of-order
readings are marked late, and proportional interval allocation is estimated.
Configured bucket coverage can also make sparse buckets unavailable to models.
EMS integration should review this policy before production use.
"""

from __future__ import annotations

from dataclasses import dataclass, fields, is_dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from hashlib import sha256
import json
from math import isfinite
from types import MappingProxyType
from typing import Any, Literal, Mapping, Sequence

from .anomaly import (
    BaselineConfig,
    Detection,
    Observation,
    ThresholdRule,
    detect_baseline_residuals,
    detect_thresholds,
)
from .condition import ConditionConfig, SystemCondition, monitor_system_condition
from .contract import (
    Measurement,
    MeasurementKind,
    MetricKey,
    MetricSpec,
    QualityFlag,
    RawMeasurement,
    Utility,
)
from .forecast import (
    ForecastResult,
    InsufficientHistoryError,
    ModelName,
    Sample,
    forecast,
)
from .pipeline import (
    CleanResult,
    DataQualityEvent,
    RejectedMeasurement,
    ResampledPoint,
    SeriesKey,
    clean_measurements,
    derive_counter_intervals,
    interval_measurements_to_consumption,
    resample_consumption,
    resample_instant,
)


Representation = Literal["instant", "counter_delta", "interval_total"]
StreamStatus = Literal["ok", "no_data", "unavailable"]
ForecastStatus = Literal["ok", "insufficient_data", "out_of_domain"]


@dataclass(frozen=True, slots=True)
class StreamKey:
    source_id: str
    meter_id: str
    utility: Utility
    metric: str
    representation: Representation

    def __post_init__(self) -> None:
        for name in ("source_id", "meter_id", "metric"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value or value.strip() != value:
                raise ValueError(f"{name} must be a nonempty, trimmed string")
        if not isinstance(self.utility, Utility):
            raise ValueError("utility must be a Utility")
        if self.representation not in {"instant", "counter_delta", "interval_total"}:
            raise ValueError("unsupported representation")

    @property
    def measurement_kind(self) -> MeasurementKind:
        return {
            "instant": MeasurementKind.INSTANT,
            "counter_delta": MeasurementKind.COUNTER,
            "interval_total": MeasurementKind.INTERVAL,
        }[self.representation]

    @property
    def series_key(self) -> SeriesKey:
        return self.source_id, self.meter_id, self.utility, self.metric, self.measurement_kind


@dataclass(frozen=True, slots=True)
class ForecastPlan:
    version: str
    model: ModelName
    horizon: int
    history_buckets: int
    min_history: int | None = None
    window: int | None = None
    seasonal_period: int | None = None
    alpha: float = 0.2
    beta: float = 0.1
    gamma: float = 0.1
    value_domain: Literal["signed", "nonnegative"] = "signed"

    def __post_init__(self) -> None:
        if not self.version:
            raise ValueError("forecast version is required")
        if self.model not in {"last_value", "moving_average", "seasonal_naive", "ets", "holt_winters"}:
            raise ValueError("unsupported forecast model")
        if self.value_domain not in {"signed", "nonnegative"}:
            raise ValueError("value_domain must be signed or nonnegative")
        for name in ("horizon", "history_buckets"):
            value = getattr(self, name)
            if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if self.min_history is not None and (
            not isinstance(self.min_history, int) or isinstance(self.min_history, bool)
            or self.min_history < 1 or self.min_history > self.history_buckets
        ):
            raise ValueError("min_history must be within history_buckets")
        for name in ("window", "seasonal_period"):
            value = getattr(self, name)
            if value is not None and (
                not isinstance(value, int) or isinstance(value, bool) or value < 1
            ):
                raise ValueError(f"{name} must be a positive integer")
        if self.model == "moving_average" and self.window is None:
            raise ValueError("moving_average requires window")
        if self.model in {"seasonal_naive", "holt_winters"} and self.seasonal_period is None:
            raise ValueError(f"{self.model} requires seasonal_period")
        for name in ("alpha", "beta", "gamma"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value) or not 0 < value <= 1:
                raise ValueError(f"{name} must be within (0, 1]")


@dataclass(frozen=True, slots=True)
class ConditionPlan:
    config: ConditionConfig
    reference_start: datetime
    reference_end: datetime

    def __post_init__(self) -> None:
        start = _as_utc(self.reference_start)
        end = _as_utc(self.reference_end)
        if start >= end:
            raise ValueError("reference_start must precede reference_end")
        object.__setattr__(self, "reference_start", start)
        object.__setattr__(self, "reference_end", end)


@dataclass(frozen=True, slots=True)
class StreamPlan:
    unit: str
    threshold_rules: tuple[ThresholdRule, ...] = ()
    baseline: BaselineConfig | None = None
    forecast: ForecastPlan | None = None
    condition: ConditionPlan | None = None
    allocation: Literal["strict", "uniform"] = "strict"
    min_bucket_coverage: float | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.unit, str) or not self.unit or self.unit.strip() != self.unit:
            raise ValueError("a canonical plan unit is required")
        if self.allocation not in {"strict", "uniform"}:
            raise ValueError("allocation must be strict or uniform")
        if self.min_bucket_coverage is not None and (
            isinstance(self.min_bucket_coverage, bool)
            or not isinstance(self.min_bucket_coverage, (int, float))
            or not isfinite(self.min_bucket_coverage)
            or not 0 < self.min_bucket_coverage <= 1
        ):
            raise ValueError("min_bucket_coverage must be within (0, 1]")
        rules = tuple(self.threshold_rules)
        if any(not isinstance(rule, ThresholdRule) for rule in rules):
            raise TypeError("threshold_rules must contain ThresholdRule values")
        object.__setattr__(self, "threshold_rules", rules)


@dataclass(frozen=True, slots=True)
class EngineConfig:
    bucket_width: timedelta
    plans: Mapping[StreamKey, StreamPlan]
    metric_registry: Mapping[MetricKey, MetricSpec] | None = None
    expected_periods: Mapping[SeriesKey, timedelta] | None = None
    allowed_lateness: timedelta | None = None

    def __post_init__(self) -> None:
        if self.bucket_width <= timedelta(0):
            raise ValueError("bucket_width must be positive")
        if self.allowed_lateness is not None and self.allowed_lateness < timedelta(0):
            raise ValueError("allowed_lateness must be nonnegative")
        plans = dict(self.plans)
        if not plans:
            raise ValueError("at least one exact stream plan is required")
        if any(not isinstance(key, StreamKey) or not isinstance(value, StreamPlan) for key, value in plans.items()):
            raise TypeError("plans must map StreamKey to StreamPlan")
        object.__setattr__(self, "plans", MappingProxyType(plans))
        if self.metric_registry is not None:
            object.__setattr__(self, "metric_registry", MappingProxyType(dict(self.metric_registry)))
        if self.expected_periods is not None:
            object.__setattr__(self, "expected_periods", MappingProxyType(dict(self.expected_periods)))
        for key, plan in plans.items():
            if key.representation == "instant" and plan.min_bucket_coverage is not None:
                if self.expected_periods is None or key.series_key not in self.expected_periods:
                    raise ValueError("instant bucket coverage requires an expected period")


@dataclass(frozen=True, slots=True)
class ForecastOutcome:
    status: ForecastStatus
    model_version: str
    result: ForecastResult | None
    reason: str | None = None
    parameters: Mapping[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class RuleLabel:
    stream: StreamKey
    timestamp: datetime
    label: Literal["normal", "anomaly"]
    source: Literal["rule"]
    rule_id: str
    rule_version: str
    score: float


@dataclass(frozen=True, slots=True)
class StreamResult:
    stream: StreamKey
    unit: str
    status: StreamStatus
    reason: str | None
    observations: tuple[Observation, ...]
    threshold_detections: tuple[Detection, ...]
    baseline_detections: tuple[Detection, ...]
    forecast: ForecastOutcome | None
    condition: SystemCondition | None
    labels: tuple[RuleLabel, ...]


@dataclass(frozen=True, slots=True)
class EngineResult:
    raw_count: int
    cleaned_count: int
    rejected: tuple[RejectedMeasurement, ...]
    data_quality_events: tuple[DataQualityEvent, ...]
    streams: tuple[StreamResult, ...]
    labels: tuple[RuleLabel, ...]

    def to_jsonable(self) -> dict[str, Any]:
        """Create a diagnostic JSON-safe document; Decimal is serialized as text.

        The EMS-facing result contract has not yet been agreed with its team.
        """

        return {
            "raw_count": self.raw_count,
            "cleaned_count": self.cleaned_count,
            "rejected": [
                {
                    "raw_event_id": item.raw.raw_event_id,
                    "payload_sha256": sha256(item.raw.payload_json.encode("utf-8")).hexdigest(),
                    "received_at": _json_value(item.raw.received_at),
                    "issues": _json_value(item.issues),
                }
                for item in self.rejected
            ],
            "data_quality_events": _json_value(self.data_quality_events),
            "streams": _json_value(self.streams),
            "labels": _json_value(self.labels),
        }

    def to_json(self) -> str:
        return json.dumps(self.to_jsonable(), allow_nan=False, ensure_ascii=False)


def run_batch(raw_measurements: Sequence[RawMeasurement], config: EngineConfig) -> EngineResult:
    """Run one deterministic batch over L0 records; L0 is never modified."""

    raw = tuple(raw_measurements)
    clean: CleanResult = clean_measurements(
        raw,
        metric_registry=config.metric_registry,
        expected_periods=config.expected_periods,
        allowed_lateness=config.allowed_lateness,
    )
    events = list(clean.events)
    by_series: dict[SeriesKey, list[Measurement]] = {}
    for item in clean.measurements:
        by_series.setdefault(item.series_key, []).append(item)
    planned_series = {key.series_key for key in config.plans}
    unplanned = by_series.keys() - planned_series
    for series_key in sorted(unplanned, key=lambda key: (key[0], key[1], key[2].value, key[3], key[4].value)):
        events.append(DataQualityEvent("unplanned_stream", None, series_key, None, "validated stream has no exact analysis plan"))
    streams: list[StreamResult] = []
    all_labels: list[RuleLabel] = []
    for key, plan in sorted(config.plans.items(), key=lambda pair: _stream_sort_key(pair[0])):
        selected = by_series.get(key.series_key, [])
        status: StreamStatus = "ok"
        reason: str | None = None
        points: tuple[ResampledPoint, ...] = ()
        if not selected:
            status = "no_data"
            reason = "no validated measurements for this exact stream"
        else:
            try:
                period = config.expected_periods.get(key.series_key) if config.expected_periods else None
                points = _build_points(key, plan, selected, config.bucket_width, events, period)
            except ValueError as exc:
                status = "unavailable"
                reason = str(exc)
                events.append(DataQualityEvent("stream_unavailable", None, key.series_key, None, reason))
            if status == "ok" and not points:
                status = "no_data"
                reason = "no usable intervals or samples after quality checks"

        observations = _observations(points, key, config.bucket_width, events, plan.min_bucket_coverage)
        thresholds: list[Detection] = []
        labels: list[RuleLabel] = []
        for rule in plan.threshold_rules:
            detections = detect_thresholds(observations, rule)
            thresholds.extend(detections)
            labels.extend(
                RuleLabel(key, item.timestamp, item.status, "rule", rule.rule_id, rule.version, item.score)
                for item in detections
                if item.status in {"normal", "anomaly"} and item.score is not None
            )
        baseline = _segmented_baseline(observations, plan.baseline, config.bucket_width) if plan.baseline else []
        forecast_outcome = _forecast(points, observations, plan.forecast, config.bucket_width) if plan.forecast else None
        condition = _condition(observations, plan.condition) if plan.condition else None
        stream_result = StreamResult(
            key, plan.unit, status, reason, observations,
            tuple(thresholds), tuple(baseline), forecast_outcome, condition, tuple(labels),
        )
        streams.append(stream_result)
        all_labels.extend(labels)

    return EngineResult(len(raw), len(clean.measurements), clean.rejected, tuple(events), tuple(streams), tuple(all_labels))


def _build_points(
    key: StreamKey,
    plan: StreamPlan,
    measurements: Sequence[Measurement],
    bucket_width: timedelta,
    events: list[DataQualityEvent],
    expected_period: timedelta | None,
) -> tuple[ResampledPoint, ...]:
    if any(item.unit != plan.unit for item in measurements):
        raise ValueError(f"measurement unit differs from configured plan unit {plan.unit!r}")
    if key.representation == "counter_delta":
        derived = derive_counter_intervals(measurements)
        events.extend(derived.events)
        return resample_consumption(derived.intervals, bucket_width, allocation=plan.allocation)

    usable = []
    for item in measurements:
        if QualityFlag.CONFLICT in item.quality_flags:
            events.append(DataQualityEvent("conflict_excluded", item.measurement_id, item.series_key, item.observed_at, "conflicting value excluded from analytics"))
        else:
            usable.append(item)
    if key.representation == "instant":
        return resample_instant(usable, bucket_width, expected_period=expected_period)
    intervals = interval_measurements_to_consumption(usable)
    return resample_consumption(intervals, bucket_width, allocation=plan.allocation)


def _observations(
    points: Sequence[ResampledPoint],
    key: StreamKey,
    width: timedelta,
    events: list[DataQualityEvent],
    min_bucket_coverage: float | None,
) -> tuple[Observation, ...]:
    output: list[Observation] = []
    previous_end: datetime | None = None
    for point in points:
        if previous_end is not None and point.start > previous_end:
            missing_slots = (point.start - previous_end) // width
            output.append(Observation(previous_end + width, None, "missing"))
            events.append(DataQualityEvent("missing_bucket", None, key.series_key, previous_end + width, f"{missing_slots} empty buckets before next observation"))
        quality = _point_quality(point.quality_flags)
        if min_bucket_coverage is not None:
            if point.coverage is None:
                raise ValueError("bucket coverage was not computed")
            if point.coverage < min_bucket_coverage:
                quality = "missing"
                events.append(DataQualityEvent(
                    "low_bucket_coverage", None, key.series_key, point.end,
                    f"coverage {point.coverage:.6g} below configured minimum {min_bucket_coverage:.6g}",
                ))
        try:
            value = float(point.value)
        except (OverflowError, ValueError):
            value = float("inf")
        if not isfinite(value):
            value = None
            quality = "invalid"
            events.append(DataQualityEvent("numeric_overflow", None, key.series_key, point.end, "value cannot be represented as a finite float"))
        output.append(Observation(point.end, value, quality))
        previous_end = point.end
    return tuple(output)


def _point_quality(flags: frozenset[QualityFlag]) -> Literal["valid", "missing", "invalid", "estimated", "late"]:
    # Identical MQTT redelivery is audited as DUPLICATE in L1, but the first
    # measurement remains usable. Only a conflicting value invalidates it.
    if QualityFlag.CONFLICT in flags:
        return "invalid"
    if QualityFlag.GAP_BEFORE in flags:
        return "missing"
    if flags & {QualityFlag.LATE, QualityFlag.OUT_OF_ORDER}:
        return "late"
    if QualityFlag.ESTIMATED_ALLOCATION in flags:
        return "estimated"
    return "valid"


def _segmented_baseline(
    observations: Sequence[Observation], config: BaselineConfig, width: timedelta
) -> list[Detection]:
    """Reset causal baseline after quality problems or missing time buckets."""

    output: list[Detection] = []
    segment: list[Observation] = []
    for item in observations:
        if segment and item.timestamp - segment[-1].timestamp != width:
            output.extend(detect_baseline_residuals(segment, config))
            segment = []
        if item.quality != "valid" or item.value is None:
            if segment:
                output.extend(detect_baseline_residuals(segment, config))
                segment = []
            output.extend(detect_baseline_residuals([item], config))
        else:
            segment.append(item)
    if segment:
        output.extend(detect_baseline_residuals(segment, config))
    return output


def _forecast(
    points: Sequence[ResampledPoint],
    observations: Sequence[Observation],
    plan: ForecastPlan,
    width: timedelta,
) -> ForecastOutcome:
    parameters: dict[str, Any] = {
        "model": plan.model,
        "horizon_steps": plan.horizon,
        "resolution_seconds": width.total_seconds(),
        "history_buckets": plan.history_buckets,
        "min_history": plan.min_history,
        "window": plan.window,
        "seasonal_period": plan.seasonal_period,
        "alpha": plan.alpha,
        "beta": plan.beta,
        "gamma": plan.gamma,
        "value_domain": plan.value_domain,
    }
    if not points:
        return ForecastOutcome("insufficient_data", plan.version, None, "no usable observed bucket", parameters)
    ending = points[-1].end
    by_time = {item.timestamp: item for item in observations}
    samples: list[Sample] = []
    for index in range(plan.history_buckets - 1, -1, -1):
        timestamp = ending - width * index
        item = by_time.get(timestamp)
        samples.append(
            Sample(
                timestamp,
                item.value if item is not None and item.quality == "valid" else None,
                item is not None and item.quality == "valid",
            )
        )
    valid_suffix = 0
    for sample in reversed(samples):
        if sample.value is None or not sample.quality_ok:
            break
        valid_suffix += 1
    if plan.min_history is not None and valid_suffix < plan.min_history:
        return ForecastOutcome(
            "insufficient_data", plan.version, None,
            f"requires {plan.min_history} recent valid buckets; only {valid_suffix} available",
            parameters,
        )
    try:
        result = forecast(
            samples,
            resolution=width,
            horizon=plan.horizon,
            model=plan.model,
            window=plan.window,
            seasonal_period=plan.seasonal_period,
            alpha=plan.alpha,
            beta=plan.beta,
            gamma=plan.gamma,
        )
    except InsufficientHistoryError as exc:
        return ForecastOutcome("insufficient_data", plan.version, None, str(exc), parameters)
    if plan.value_domain == "nonnegative" and any(point.value < 0 for point in result.points):
        return ForecastOutcome(
            "out_of_domain", plan.version, result,
            "forecast contains a negative value for a nonnegative stream; no silent clipping was applied",
            parameters,
        )
    return ForecastOutcome("ok", plan.version, result, None, parameters)


def _condition(observations: Sequence[Observation], plan: ConditionPlan) -> SystemCondition:
    reference = [
        item for item in observations
        if plan.reference_start <= item.timestamp <= plan.reference_end
    ]
    recent = [item for item in observations if item.timestamp > plan.reference_end]
    try:
        result = monitor_system_condition(reference, recent, plan.config)
        return replace(
            result,
            evidence={
                **result.evidence,
                "reference_start": plan.reference_start.isoformat(),
                "reference_end": plan.reference_end.isoformat(),
            },
        )
    except ValueError as exc:
        if str(exc) != "reference overlaps monitored windows":
            raise
        return SystemCondition(
            timestamp=recent[-1].timestamp if recent else None,
            window_start=None,
            window_end=recent[-1].timestamp if recent else None,
            status="insufficient_data",
            investigation_priority="none",
            score=None,
            event_type="none",
            evidence={
                "reason": "reference_overlaps_monitored_windows",
                "reference_start": plan.reference_start.isoformat(),
                "reference_end": plan.reference_end.isoformat(),
            },
            model_version=plan.config.version,
        )


def _stream_sort_key(key: StreamKey) -> tuple[str, str, str, str, str]:
    return key.source_id, key.meter_id, key.utility.value, key.metric, key.representation


def _as_utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamps must include a timezone offset")
    return value.astimezone(timezone.utc)


def _json_value(value: Any) -> Any:
    if isinstance(value, Enum):
        return value.value
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not isfinite(value):
            raise ValueError("non-finite result cannot be serialized to JSON")
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return _as_utc(value).isoformat().replace("+00:00", "Z")
    if isinstance(value, timedelta):
        return value.total_seconds()
    if is_dataclass(value):
        return {item.name: _json_value(getattr(value, item.name)) for item in fields(value)}
    if isinstance(value, Mapping):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_json_value(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return sorted((_json_value(item) for item in value), key=str)
    raise TypeError(f"unsupported result value: {type(value).__name__}")


def config_to_jsonable(config: EngineConfig) -> dict[str, Any]:
    """Capture every effective engine setting in a canonical report snapshot."""

    registry = [] if config.metric_registry is None else [
        {"key": _json_value(key), "spec": _json_value(spec)}
        for key, spec in sorted(
            config.metric_registry.items(),
            key=lambda pair: (pair[0][0].value, pair[0][1], pair[0][2].value),
        )
    ]
    periods = [] if config.expected_periods is None else [
        {"series_key": _json_value(key), "seconds": _json_value(period)}
        for key, period in sorted(
            config.expected_periods.items(),
            key=lambda pair: (pair[0][0], pair[0][1], pair[0][2].value, pair[0][3], pair[0][4].value),
        )
    ]
    return {
        "bucket_width_seconds": _json_value(config.bucket_width),
        "allowed_lateness_seconds": _json_value(config.allowed_lateness),
        "metric_registry": registry if config.metric_registry is not None else None,
        "expected_periods": periods if config.expected_periods is not None else None,
        "streams": [
            {"key": _json_value(key), "plan": _json_value(plan)}
            for key, plan in sorted(config.plans.items(), key=lambda pair: _stream_sort_key(pair[0]))
        ],
    }

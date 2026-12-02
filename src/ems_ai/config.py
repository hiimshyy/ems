"""Strict JSON deployment configuration for the draft EMS AI engine.

No meter catalog, engineering threshold, cadence, horizon, or condition
reference period is built in. A deployment JSON document supplies all of
those values explicitly. Omitting an optional analysis block disables that
analysis for the stream.

Forecast smoothing coefficients may be omitted. The underlying baseline model
then uses alpha=0.2, beta=0.1 and gamma=0.1; these are PoC algorithm defaults,
not fitted or approved plant values. Consumption allocation defaults to
``strict`` and refuses intervals crossing a bucket boundary until the caller
explicitly selects ``uniform``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
from typing import Any, Mapping

from .anomaly import BaselineConfig, SeverityBands, ThresholdRule
from .condition import ConditionConfig
from .contract import MeasurementKind, MetricSpec, Utility, make_metric_registry
from .engine import ConditionPlan, EngineConfig, ForecastPlan, StreamKey, StreamPlan


CONFIG_VERSION = "1.0"


class ConfigError(ValueError):
    """A deployment document is ambiguous, incomplete, or invalid."""


def load_engine_config(path: str | Path) -> EngineConfig:
    """Read a UTF-8 JSON file and construct a validated ``EngineConfig``."""

    return parse_engine_config_json(Path(path).read_text(encoding="utf-8"))


def parse_engine_config_json(text: str) -> EngineConfig:
    """Parse JSON text; duplicate object keys are rejected at every depth."""

    try:
        document = json.loads(
            text,
            object_pairs_hook=_unique_object,
            parse_float=Decimal,
            parse_constant=_reject_constant,
        )
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        if isinstance(exc, ConfigError):
            raise
        raise ConfigError(f"invalid JSON configuration: {exc}") from exc
    return parse_engine_config(document)


def parse_engine_config(document: Mapping[str, Any]) -> EngineConfig:
    """Validate an already-decoded JSON object, rejecting unknown fields."""

    root = _object(
        document,
        "$",
        required={"config_version", "bucket_width_seconds", "allowed_lateness_seconds", "metric_specs", "streams"},
    )
    version = _string(root["config_version"], "$.config_version")
    if version != CONFIG_VERSION:
        raise ConfigError(f"$.config_version: unsupported version {version!r}; expected {CONFIG_VERSION!r}")
    bucket_width = _duration(root["bucket_width_seconds"], "$.bucket_width_seconds", positive=True)
    allowed_lateness = _duration(
        root["allowed_lateness_seconds"], "$.allowed_lateness_seconds", positive=False
    ) if root["allowed_lateness_seconds"] is not None else None

    specs_data = _array(root["metric_specs"], "$.metric_specs")
    if not specs_data:
        raise ConfigError("$.metric_specs: at least one metric spec is required")
    specs = [_metric_spec(item, f"$.metric_specs[{index}]") for index, item in enumerate(specs_data)]
    try:
        registry = make_metric_registry(specs)
    except ValueError as exc:
        raise ConfigError(f"$.metric_specs: {exc}") from exc

    streams_data = _array(root["streams"], "$.streams")
    if not streams_data:
        raise ConfigError("$.streams: at least one stream plan is required")
    plans: dict[StreamKey, StreamPlan] = {}
    periods: dict[tuple[str, str, Utility, str, MeasurementKind], timedelta] = {}
    for index, item in enumerate(streams_data):
        path = f"$.streams[{index}]"
        key, plan, period = _stream(item, path)
        if key in plans:
            raise ConfigError(f"{path}: duplicate exact stream key {key!r}")
        spec = registry.get((key.utility, key.metric, key.measurement_kind))
        if spec is None:
            raise ConfigError(f"{path}: no metric spec for this utility, metric and representation")
        if plan.unit != spec.canonical_unit:
            raise ConfigError(
                f"{path}.unit: {plan.unit!r} differs from metric canonical unit {spec.canonical_unit!r}"
            )
        plans[key] = plan
        periods[key.series_key] = period
    try:
        return EngineConfig(
            bucket_width=bucket_width,
            plans=plans,
            metric_registry=registry,
            expected_periods=periods,
            allowed_lateness=allowed_lateness,
        )
    except (ValueError, TypeError) as exc:
        raise ConfigError(f"$: {exc}") from exc


def _metric_spec(value: Any, path: str) -> MetricSpec:
    data = _object(
        value, path,
        required={"utility", "metric", "kind", "canonical_unit", "unit_factors"},
    )
    factors_data = _object(data["unit_factors"], f"{path}.unit_factors", allow_additional=True)
    factors: dict[str, Decimal] = {}
    for unit, factor in factors_data.items():
        unit_name = _string(unit, f"{path}.unit_factors unit")
        factors[unit_name] = _decimal_factor(factor, f"{path}.unit_factors.{unit_name}")
    try:
        return MetricSpec(
            utility=_enum(data["utility"], Utility, f"{path}.utility"),
            metric=_string(data["metric"], f"{path}.metric"),
            kind=_enum(data["kind"], MeasurementKind, f"{path}.kind"),
            canonical_unit=_string(data["canonical_unit"], f"{path}.canonical_unit"),
            unit_factors=factors,
        )
    except (ValueError, TypeError, InvalidOperation) as exc:
        if isinstance(exc, ConfigError):
            raise
        raise ConfigError(f"{path}: {exc}") from exc


def _stream(value: Any, path: str) -> tuple[StreamKey, StreamPlan, timedelta]:
    data = _object(
        value, path,
        required={"source_id", "meter_id", "utility", "metric", "representation", "unit", "expected_period_seconds", "min_bucket_coverage"},
        optional={"threshold_rules", "baseline", "forecast", "condition", "allocation"},
    )
    try:
        key = StreamKey(
            source_id=_string(data["source_id"], f"{path}.source_id"),
            meter_id=_string(data["meter_id"], f"{path}.meter_id"),
            utility=_enum(data["utility"], Utility, f"{path}.utility"),
            metric=_string(data["metric"], f"{path}.metric"),
            representation=_representation(data["representation"], f"{path}.representation"),
        )
    except (ValueError, TypeError) as exc:
        if isinstance(exc, ConfigError):
            raise
        raise ConfigError(f"{path}: {exc}") from exc
    period = _duration(data["expected_period_seconds"], f"{path}.expected_period_seconds", positive=True)
    rules = tuple(
        _threshold_rule(item, f"{path}.threshold_rules[{index}]")
        for index, item in enumerate(_array(data.get("threshold_rules", []), f"{path}.threshold_rules"))
    )
    baseline = _baseline(data["baseline"], f"{path}.baseline") if "baseline" in data else None
    forecast = _forecast(data["forecast"], f"{path}.forecast") if "forecast" in data else None
    condition = _condition(data["condition"], f"{path}.condition") if "condition" in data else None
    allocation = data.get("allocation", "strict")
    if not isinstance(allocation, str) or allocation not in {"strict", "uniform"}:
        raise ConfigError(f"{path}.allocation: expected 'strict' or 'uniform'")
    try:
        plan = StreamPlan(
            unit=_string(data["unit"], f"{path}.unit"),
            threshold_rules=rules,
            baseline=baseline,
            forecast=forecast,
            condition=condition,
            allocation=allocation,
            min_bucket_coverage=_float(data["min_bucket_coverage"], f"{path}.min_bucket_coverage"),
        )
    except (ValueError, TypeError) as exc:
        if isinstance(exc, ConfigError):
            raise
        raise ConfigError(f"{path}: {exc}") from exc
    return key, plan, period


def _threshold_rule(value: Any, path: str) -> ThresholdRule:
    data = _object(
        value, path,
        required={"rule_id", "version", "scale", "severity"},
        optional={"lower", "upper"},
    )
    try:
        return ThresholdRule(
            rule_id=_string(data["rule_id"], f"{path}.rule_id"),
            version=_string(data["version"], f"{path}.version"),
            scale=_float(data["scale"], f"{path}.scale"),
            severity=_severity(data["severity"], f"{path}.severity"),
            lower=_float(data["lower"], f"{path}.lower") if "lower" in data else None,
            upper=_float(data["upper"], f"{path}.upper") if "upper" in data else None,
        )
    except (ValueError, TypeError) as exc:
        if isinstance(exc, ConfigError):
            raise
        raise ConfigError(f"{path}: {exc}") from exc


def _baseline(value: Any, path: str) -> BaselineConfig:
    data = _object(
        value, path,
        required={"version", "lookback", "min_history", "score_threshold", "min_scale", "severity"},
    )
    try:
        return BaselineConfig(
            version=_string(data["version"], f"{path}.version"),
            lookback=_integer(data["lookback"], f"{path}.lookback"),
            min_history=_integer(data["min_history"], f"{path}.min_history"),
            score_threshold=_float(data["score_threshold"], f"{path}.score_threshold"),
            min_scale=_float(data["min_scale"], f"{path}.min_scale"),
            severity=_severity(data["severity"], f"{path}.severity"),
        )
    except (ValueError, TypeError) as exc:
        if isinstance(exc, ConfigError):
            raise
        raise ConfigError(f"{path}: {exc}") from exc


def _forecast(value: Any, path: str) -> ForecastPlan:
    data = _object(
        value, path,
        required={"version", "model", "horizon", "history_buckets", "value_domain"},
        optional={"min_history", "window", "seasonal_period", "alpha", "beta", "gamma"},
    )
    options: dict[str, Any] = {}
    for name in ("min_history", "window", "seasonal_period"):
        if name in data:
            options[name] = _integer(data[name], f"{path}.{name}")
    for name in ("alpha", "beta", "gamma"):
        if name in data:
            options[name] = _float(data[name], f"{path}.{name}")
    try:
        return ForecastPlan(
            version=_string(data["version"], f"{path}.version"),
            model=_string(data["model"], f"{path}.model"),
            horizon=_integer(data["horizon"], f"{path}.horizon"),
            history_buckets=_integer(data["history_buckets"], f"{path}.history_buckets"),
            value_domain=_string(data["value_domain"], f"{path}.value_domain"),
            **options,
        )
    except (ValueError, TypeError) as exc:
        if isinstance(exc, ConfigError):
            raise
        raise ConfigError(f"{path}: {exc}") from exc


def _condition(value: Any, path: str) -> ConditionPlan:
    data = _object(value, path, required={"reference_start", "reference_end", "config"})
    settings = _object(
        data["config"], f"{path}.config",
        required={
            "version", "window_seconds", "expected_interval_seconds", "persistence_windows",
            "min_coverage", "min_reference", "min_scale", "shift_threshold", "severity",
        },
        optional={"trend_threshold"},
    )
    config_path = f"{path}.config"
    try:
        config = ConditionConfig(
            version=_string(settings["version"], f"{config_path}.version"),
            window=_duration(settings["window_seconds"], f"{config_path}.window_seconds", positive=True),
            expected_interval=_duration(
                settings["expected_interval_seconds"], f"{config_path}.expected_interval_seconds", positive=True
            ),
            persistence_windows=_integer(settings["persistence_windows"], f"{config_path}.persistence_windows"),
            min_coverage=_float(settings["min_coverage"], f"{config_path}.min_coverage"),
            min_reference=_integer(settings["min_reference"], f"{config_path}.min_reference"),
            min_scale=_float(settings["min_scale"], f"{config_path}.min_scale"),
            shift_threshold=_float(settings["shift_threshold"], f"{config_path}.shift_threshold"),
            severity=_severity(settings["severity"], f"{config_path}.severity"),
            trend_threshold=_float(settings["trend_threshold"], f"{config_path}.trend_threshold")
            if "trend_threshold" in settings else None,
        )
        return ConditionPlan(
            config=config,
            reference_start=_timestamp(data["reference_start"], f"{path}.reference_start"),
            reference_end=_timestamp(data["reference_end"], f"{path}.reference_end"),
        )
    except (ValueError, TypeError) as exc:
        if isinstance(exc, ConfigError):
            raise
        raise ConfigError(f"{path}: {exc}") from exc


def _severity(value: Any, path: str) -> SeverityBands:
    data = _object(value, path, required={"medium_at", "high_at"})
    try:
        return SeverityBands(
            medium_at=_float(data["medium_at"], f"{path}.medium_at"),
            high_at=_float(data["high_at"], f"{path}.high_at"),
        )
    except (ValueError, TypeError) as exc:
        if isinstance(exc, ConfigError):
            raise
        raise ConfigError(f"{path}: {exc}") from exc


def _object(
    value: Any, path: str, *,
    required: set[str] | None = None,
    optional: set[str] | None = None,
    allow_additional: bool = False,
) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ConfigError(f"{path}: expected an object")
    if any(not isinstance(key, str) for key in value):
        raise ConfigError(f"{path}: object keys must be strings")
    required = required or set()
    optional = optional or set()
    unknown = set() if allow_additional else set(value) - required - optional
    missing = required - set(value)
    if unknown:
        raise ConfigError(f"{path}: unknown field(s): {', '.join(sorted(map(str, unknown)))}")
    if missing:
        raise ConfigError(f"{path}: missing field(s): {', '.join(sorted(missing))}")
    return value


def _array(value: Any, path: str) -> list[Any]:
    if not isinstance(value, list):
        raise ConfigError(f"{path}: expected an array")
    return value


def _string(value: Any, path: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise ConfigError(f"{path}: expected a nonempty, trimmed string")
    return value


def _enum(value: Any, enum_type: type, path: str) -> Any:
    if not isinstance(value, str):
        raise ConfigError(f"{path}: expected a string")
    try:
        return enum_type(value)
    except ValueError as exc:
        raise ConfigError(f"{path}: unsupported value {value!r}") from exc


def _representation(value: Any, path: str) -> str:
    text = _string(value, path)
    if text not in {"instant", "counter_delta", "interval_total"}:
        raise ConfigError(f"{path}: unsupported representation {text!r}")
    return text


def _integer(value: Any, path: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{path}: expected an integer")
    return value


def _decimal_number(value: Any, path: str, *, allow_string: bool = False) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal, str) if allow_string else (int, float, Decimal)):
        raise ConfigError(f"{path}: expected a finite number")
    try:
        result = Decimal(str(value))
    except InvalidOperation as exc:
        raise ConfigError(f"{path}: expected a finite number") from exc
    if not result.is_finite():
        raise ConfigError(f"{path}: expected a finite number")
    return result


def _decimal_factor(value: Any, path: str) -> Decimal:
    result = _decimal_number(value, path, allow_string=True)
    if result <= 0:
        raise ConfigError(f"{path}: unit factor must be positive")
    return result


def _float(value: Any, path: str) -> float:
    result = _decimal_number(value, path)
    converted = float(result)
    if not (float("-inf") < converted < float("inf")):
        raise ConfigError(f"{path}: number is outside finite float range")
    return converted


def _duration(value: Any, path: str, *, positive: bool) -> timedelta:
    seconds = _decimal_number(value, path)
    if seconds < 0 or (positive and seconds == 0):
        qualifier = "positive" if positive else "nonnegative"
        raise ConfigError(f"{path}: expected a {qualifier} duration in seconds")
    microseconds = seconds * Decimal(1_000_000)
    if microseconds != microseconds.to_integral_value():
        raise ConfigError(f"{path}: duration precision finer than one microsecond is unsupported")
    try:
        return timedelta(microseconds=int(microseconds))
    except OverflowError as exc:
        raise ConfigError(f"{path}: duration is too large") from exc


def _timestamp(value: Any, path: str) -> datetime:
    text = _string(value, path)
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("timezone offset missing")
        return parsed.astimezone(timezone.utc)
    except ValueError as exc:
        raise ConfigError(f"{path}: expected an ISO 8601 timestamp with timezone offset") from exc


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ConfigError(f"duplicate JSON object key {key!r}")
        result[key] = value
    return result


def _reject_constant(value: str) -> None:
    raise ConfigError(f"non-finite JSON constant {value!r} is forbidden")

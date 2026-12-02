"""Versioned EMS measurement contract and L0-to-L1 validation.

This is a draft AI-side contract, not an agreed EMS integration schema. The EMS
must supply stable IDs, an event timestamp, a measurement kind, and a unit. No
metric names or engineering limits are assumed. A deployment may provide a
metric registry to validate units and convert them to canonical units.

L0 keeps the received JSON payload unchanged. L1 is a separate frozen value
object; validation never edits L0. All L1 timestamps are timezone-aware UTC.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
import json
from types import MappingProxyType
from typing import Any, Iterable, Mapping


CONTRACT_VERSION = "1.0"


class DuplicateJSONObjectKey(ValueError):
    """A JSON object has ambiguous repeated member names."""


def reject_duplicate_object_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Object-pairs hook used before L1 accepts any gateway JSON object."""
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise DuplicateJSONObjectKey("duplicate JSON object key")
        result[key] = value
    return result


class Utility(str, Enum):
    ELECTRIC = "electric"
    WATER = "water"
    GAS = "gas"


class MeasurementKind(str, Enum):
    INSTANT = "instant"
    INTERVAL = "interval"
    COUNTER = "counter"


class QualityFlag(str, Enum):
    LATE = "late"
    OUT_OF_ORDER = "out_of_order"
    GAP_BEFORE = "gap_before"
    DUPLICATE = "duplicate"
    CONFLICT = "conflict"
    COUNTER_RESET = "counter_reset"
    ESTIMATED_ALLOCATION = "estimated_allocation"


@dataclass(frozen=True, slots=True)
class RawMeasurement:
    """Immutable L0 JSON envelope; ``payload`` always returns a fresh copy."""

    payload_json: str
    received_at: datetime
    raw_event_id: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.payload_json, str):
            raise TypeError("payload_json must be a JSON string")
        payload = json.loads(
            self.payload_json, parse_constant=_reject_json_constant,
            object_pairs_hook=reject_duplicate_object_keys,
        )
        if not isinstance(payload, dict):
            raise ValueError("measurement payload must be a JSON object")
        if self.raw_event_id is not None and (
            not isinstance(self.raw_event_id, str) or not self.raw_event_id
            or self.raw_event_id.strip() != self.raw_event_id
        ):
            raise ValueError("raw_event_id must be a nonempty, trimmed string")
        object.__setattr__(self, "received_at", _aware_utc(self.received_at))

    @classmethod
    def from_payload(
        cls, payload: Mapping[str, Any], received_at: datetime,
        raw_event_id: str | None = None,
    ) -> RawMeasurement:
        return cls(json.dumps(dict(payload), allow_nan=False), received_at, raw_event_id)

    @property
    def payload(self) -> dict[str, Any]:
        return json.loads(self.payload_json, parse_constant=_reject_json_constant)


@dataclass(frozen=True, slots=True)
class MetricSpec:
    """Configured unit rule; factors convert source units to ``canonical_unit``.

    Example: canonical_unit="kWh", unit_factors={"Wh": Decimal("0.001")}.
    The canonical unit is accepted automatically with factor 1.
    """

    utility: Utility
    metric: str
    kind: MeasurementKind
    canonical_unit: str
    unit_factors: Mapping[str, Decimal] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.metric or not self.metric.strip() == self.metric:
            raise ValueError("metric must be a nonempty, trimmed string")
        if not self.canonical_unit or not self.canonical_unit.strip() == self.canonical_unit:
            raise ValueError("canonical_unit must be a nonempty, trimmed string")
        factors: dict[str, Decimal] = {}
        for unit, factor in self.unit_factors.items():
            if not unit or not unit.strip() == unit:
                raise ValueError("unit names must be nonempty and trimmed")
            number = Decimal(str(factor))
            if not number.is_finite() or number <= 0:
                raise ValueError("unit factors must be finite and positive")
            factors[unit] = number
        if self.canonical_unit in factors and factors[self.canonical_unit] != 1:
            raise ValueError("canonical unit factor must be 1")
        factors[self.canonical_unit] = Decimal(1)
        object.__setattr__(self, "unit_factors", MappingProxyType(factors))

    @property
    def key(self) -> tuple[Utility, str, MeasurementKind]:
        return self.utility, self.metric, self.kind


MetricKey = tuple[Utility, str, MeasurementKind]


def make_metric_registry(specs: Iterable[MetricSpec]) -> dict[MetricKey, MetricSpec]:
    registry: dict[MetricKey, MetricSpec] = {}
    for spec in specs:
        if spec.key in registry:
            raise ValueError(f"duplicate metric spec: {spec.key}")
        registry[spec.key] = spec
    return registry


@dataclass(frozen=True, slots=True)
class Measurement:
    """Validated L1 measurement in canonical units when a spec was supplied."""

    schema_version: str
    measurement_id: str
    source_id: str
    meter_id: str
    utility: Utility
    metric: str
    kind: MeasurementKind
    value: Decimal
    unit: str
    observed_at: datetime
    received_at: datetime
    interval_start: datetime | None = None
    quality_flags: frozenset[QualityFlag] = field(default_factory=frozenset)

    @property
    def series_key(self) -> tuple[str, str, Utility, str, MeasurementKind]:
        return self.source_id, self.meter_id, self.utility, self.metric, self.kind


@dataclass(frozen=True, slots=True)
class ValidationIssue:
    code: str
    field: str
    message: str


@dataclass(frozen=True, slots=True)
class ParseResult:
    measurement: Measurement | None
    issues: tuple[ValidationIssue, ...]


def parse_measurement(
    raw: RawMeasurement,
    *,
    metric_registry: Mapping[MetricKey, MetricSpec] | None = None,
) -> ParseResult:
    """Validate one L0 record; return issues instead of silently dropping it.

    If no registry is supplied, only a nonempty unit can be checked. A registry
    enables metric-specific unit validation and conversion. Unknown metrics are
    rejected when the registry is supplied.
    """

    data = raw.payload
    issues: list[ValidationIssue] = []

    def identifier(name: str) -> str | None:
        value = data.get(name)
        if not isinstance(value, str) or not value or value.strip() != value:
            issues.append(ValidationIssue("invalid_field", name, "expected a nonempty, trimmed string"))
            return None
        return value

    schema_version = identifier("schema_version")
    if schema_version is not None and schema_version != CONTRACT_VERSION:
        issues.append(ValidationIssue("unsupported_version", "schema_version", f"expected {CONTRACT_VERSION}"))
    measurement_id = identifier("measurement_id")
    source_id = identifier("source_id")
    meter_id = identifier("meter_id")
    metric = identifier("metric")
    unit = identifier("unit")

    utility = _enum_field(data, "utility", Utility, issues)
    kind = _enum_field(data, "kind", MeasurementKind, issues)
    value = _decimal_field(data, "value", issues)
    observed_at = _timestamp_field(data, "observed_at", issues)

    interval_start: datetime | None = None
    if kind == MeasurementKind.INTERVAL:
        interval_start = _timestamp_field(data, "interval_start", issues)
        if interval_start is not None and observed_at is not None and interval_start >= observed_at:
            issues.append(ValidationIssue("invalid_interval", "interval_start", "must precede observed_at"))
    elif data.get("interval_start") is not None:
        issues.append(ValidationIssue("invalid_interval", "interval_start", "only interval measurements may set this field"))

    spec: MetricSpec | None = None
    if metric_registry is not None and utility is not None and metric is not None and kind is not None:
        spec = metric_registry.get((utility, metric, kind))
        if spec is None:
            issues.append(ValidationIssue("unknown_metric", "metric", "no configured metric spec"))
        elif unit is not None and unit not in spec.unit_factors:
            issues.append(ValidationIssue("invalid_unit", "unit", "unit is not configured for this metric"))

    if issues:
        return ParseResult(None, tuple(issues))

    assert schema_version is not None and measurement_id is not None
    assert source_id is not None and meter_id is not None and metric is not None
    assert utility is not None and kind is not None and value is not None
    assert unit is not None and observed_at is not None
    if spec is not None:
        value *= spec.unit_factors[unit]
        unit = spec.canonical_unit

    return ParseResult(
        Measurement(
            schema_version=schema_version,
            measurement_id=measurement_id,
            source_id=source_id,
            meter_id=meter_id,
            utility=utility,
            metric=metric,
            kind=kind,
            value=value,
            unit=unit,
            observed_at=observed_at,
            received_at=raw.received_at,
            interval_start=interval_start,
        ),
        (),
    )


def _aware_utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must include a timezone offset")
    return value.astimezone(timezone.utc)


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON number: {value}")


def _enum_field(data: Mapping[str, Any], name: str, enum_type: type[Enum], issues: list[ValidationIssue]) -> Any:
    value = data.get(name)
    try:
        return enum_type(value)
    except (ValueError, TypeError):
        issues.append(ValidationIssue("invalid_field", name, f"invalid {name}"))
        return None


def _decimal_field(data: Mapping[str, Any], name: str, issues: list[ValidationIssue]) -> Decimal | None:
    value = data.get(name)
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        issues.append(ValidationIssue("invalid_value", name, "expected a finite number"))
        return None
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        number = None
    if number is None or not number.is_finite():
        issues.append(ValidationIssue("invalid_value", name, "expected a finite number"))
        return None
    return number


def _timestamp_field(data: Mapping[str, Any], name: str, issues: list[ValidationIssue]) -> datetime | None:
    value = data.get(name)
    if not isinstance(value, str):
        issues.append(ValidationIssue("invalid_timestamp", name, "expected an ISO 8601 timestamp with offset"))
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return _aware_utc(parsed)
    except ValueError:
        issues.append(ValidationIssue("invalid_timestamp", name, "expected an ISO 8601 timestamp with offset"))
        return None

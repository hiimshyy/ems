"""Time-series cleaning and derived consumption for the EMS AI engine.

The caller supplies expected sample periods and allowed lateness; neither is
inferred from short history. Input order represents arrival order. Duplicates
keep the first valid record in that order and produce an audit event. Gaps are
flagged without imputing values. A falling counter is treated as a reset or
rollover of unknown size, so consumption across that boundary is omitted.

Resampling of instantaneous measurements uses a mean. Resampling consumption
across bucket boundaries requires an explicit ``allocation='uniform'`` choice;
that assumption is marked as estimated. Empty buckets are never invented.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from math import ceil
from typing import Iterable, Mapping

from .contract import (
    Measurement,
    MeasurementKind,
    MetricKey,
    MetricSpec,
    QualityFlag,
    RawMeasurement,
    Utility,
    ValidationIssue,
    parse_measurement,
)


SeriesKey = tuple[str, str, Utility, str, MeasurementKind]
ConsumptionKey = tuple[str, str, Utility, str]
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True, slots=True)
class DataQualityEvent:
    code: str
    measurement_id: str | None
    series_key: SeriesKey | None
    observed_at: datetime | None
    detail: str


@dataclass(frozen=True, slots=True)
class RejectedMeasurement:
    raw: RawMeasurement
    issues: tuple[ValidationIssue, ...]


@dataclass(frozen=True, slots=True)
class CleanResult:
    measurements: tuple[Measurement, ...]
    rejected: tuple[RejectedMeasurement, ...]
    events: tuple[DataQualityEvent, ...]


def clean_measurements(
    raw_measurements: Iterable[RawMeasurement],
    *,
    metric_registry: Mapping[MetricKey, MetricSpec] | None = None,
    expected_periods: Mapping[SeriesKey, timedelta] | None = None,
    allowed_lateness: timedelta | None = None,
) -> CleanResult:
    """Validate, deduplicate, order and flag L1 measurements.

    Distinct IDs at the same stream/timestamp/interval are treated as duplicate
    measurements. The first arrival wins; a different value or unit is a
    conflict requiring upstream reconciliation. This is a PoC assumption that
    should be confirmed in the EMS data contract.
    """

    if allowed_lateness is not None and allowed_lateness < timedelta(0):
        raise ValueError("allowed_lateness must be nonnegative")
    periods = expected_periods or {}
    for period in periods.values():
        if period <= timedelta(0):
            raise ValueError("expected sample periods must be positive")

    accepted: list[Measurement] = []
    rejected: list[RejectedMeasurement] = []
    events: list[DataQualityEvent] = []
    by_id: dict[tuple[str, str], int] = {}
    by_natural_key: dict[tuple[object, ...], int] = {}
    latest_seen: dict[SeriesKey, datetime] = {}

    for raw in raw_measurements:
        result = parse_measurement(raw, metric_registry=metric_registry)
        if result.measurement is None:
            rejected.append(RejectedMeasurement(raw, result.issues))
            continue
        measurement = result.measurement
        identity = (measurement.source_id, measurement.measurement_id)
        natural_key = (
            measurement.series_key,
            measurement.observed_at,
            measurement.interval_start,
        )
        existing_index = by_id.get(identity)
        if existing_index is None:
            existing_index = by_natural_key.get(natural_key)
        if existing_index is not None:
            existing = accepted[existing_index]
            conflicting = (
                existing.series_key != measurement.series_key
                or existing.observed_at != measurement.observed_at
                or existing.interval_start != measurement.interval_start
                or existing.value != measurement.value
                or existing.unit != measurement.unit
            )
            flag = QualityFlag.CONFLICT if conflicting else QualityFlag.DUPLICATE
            accepted[existing_index] = replace(
                existing, quality_flags=existing.quality_flags | frozenset({flag})
            )
            events.append(
                DataQualityEvent(
                    flag.value,
                    measurement.measurement_id,
                    measurement.series_key,
                    measurement.observed_at,
                    f"retained first arrival {existing.measurement_id}",
                )
            )
            continue

        flags = set(measurement.quality_flags)
        previous_arrival = latest_seen.get(measurement.series_key)
        if previous_arrival is not None and measurement.observed_at < previous_arrival:
            flags.add(QualityFlag.OUT_OF_ORDER)
            events.append(_event(QualityFlag.OUT_OF_ORDER.value, measurement, "event time decreased in arrival order"))
        if previous_arrival is None or measurement.observed_at > previous_arrival:
            latest_seen[measurement.series_key] = measurement.observed_at
        if allowed_lateness is not None and measurement.received_at - measurement.observed_at > allowed_lateness:
            flags.add(QualityFlag.LATE)
            events.append(_event(QualityFlag.LATE.value, measurement, "arrival delay exceeded configured allowance"))
        accepted.append(replace(measurement, quality_flags=frozenset(flags)))
        index = len(accepted) - 1
        by_id[identity] = index
        by_natural_key[natural_key] = index

    accepted.sort(key=_measurement_sort_key)
    previous_by_series: dict[SeriesKey, Measurement] = {}
    for index, measurement in enumerate(accepted):
        previous = previous_by_series.get(measurement.series_key)
        period = periods.get(measurement.series_key)
        if previous is not None and period is not None and measurement.observed_at - previous.observed_at > period:
            accepted[index] = replace(
                measurement,
                quality_flags=measurement.quality_flags | frozenset({QualityFlag.GAP_BEFORE}),
            )
            events.append(
                _event(
                    QualityFlag.GAP_BEFORE.value,
                    measurement,
                    f"observed gap {measurement.observed_at - previous.observed_at} exceeds configured period {period}",
                )
            )
        previous_by_series[measurement.series_key] = accepted[index]

    return CleanResult(tuple(accepted), tuple(rejected), tuple(events))


@dataclass(frozen=True, slots=True)
class ConsumptionInterval:
    source_id: str
    meter_id: str
    utility: Utility
    metric: str
    start: datetime
    end: datetime
    value: Decimal
    unit: str
    measurement_ids: tuple[str, ...]
    quality_flags: frozenset[QualityFlag] = frozenset()

    @property
    def key(self) -> ConsumptionKey:
        return self.source_id, self.meter_id, self.utility, self.metric


@dataclass(frozen=True, slots=True)
class DerivedResult:
    intervals: tuple[ConsumptionInterval, ...]
    events: tuple[DataQualityEvent, ...]


def derive_counter_intervals(measurements: Iterable[Measurement]) -> DerivedResult:
    """Difference monotonic counters; omit the unknown amount at a reset."""

    ordered = sorted(measurements, key=_measurement_sort_key)
    if any(item.kind != MeasurementKind.COUNTER for item in ordered):
        raise ValueError("derive_counter_intervals requires counter measurements")
    previous_by_series: dict[SeriesKey, Measurement] = {}
    intervals: list[ConsumptionInterval] = []
    events: list[DataQualityEvent] = []
    for item in ordered:
        if QualityFlag.CONFLICT in item.quality_flags:
            previous_by_series.pop(item.series_key, None)
            events.append(_event("conflict_excluded", item, "conflicting counter value cannot establish a baseline"))
            continue
        previous = previous_by_series.get(item.series_key)
        if previous is not None:
            if item.observed_at == previous.observed_at:
                events.append(_event("duplicate_timestamp", item, "counter sample at an existing event time"))
                continue
            if item.unit != previous.unit:
                events.append(_event("unit_change", item, "counter unit changed; no interval derived"))
            elif item.value < previous.value:
                events.append(_event(QualityFlag.COUNTER_RESET.value, item, "counter decreased; reset or rollover amount unknown"))
            else:
                intervals.append(
                    ConsumptionInterval(
                        item.source_id,
                        item.meter_id,
                        item.utility,
                        item.metric,
                        previous.observed_at,
                        item.observed_at,
                        item.value - previous.value,
                        item.unit,
                        (previous.measurement_id, item.measurement_id),
                        previous.quality_flags | item.quality_flags,
                    )
                )
        previous_by_series[item.series_key] = item
    return DerivedResult(tuple(intervals), tuple(events))


def interval_measurements_to_consumption(
    measurements: Iterable[Measurement],
) -> tuple[ConsumptionInterval, ...]:
    """Map EMS interval totals to derived intervals without changing values."""

    result: list[ConsumptionInterval] = []
    for item in measurements:
        if item.kind != MeasurementKind.INTERVAL or item.interval_start is None:
            raise ValueError("expected validated interval measurements")
        if QualityFlag.CONFLICT in item.quality_flags:
            raise ValueError("conflicting interval measurement requires reconciliation")
        result.append(
            ConsumptionInterval(
                item.source_id,
                item.meter_id,
                item.utility,
                item.metric,
                item.interval_start,
                item.observed_at,
                item.value,
                item.unit,
                (item.measurement_id,),
                item.quality_flags,
            )
        )
    return tuple(sorted(result, key=_consumption_sort_key))


@dataclass(frozen=True, slots=True)
class ResampledPoint:
    source_id: str
    meter_id: str
    utility: Utility
    metric: str
    start: datetime
    end: datetime
    value: Decimal
    unit: str
    sample_count: int
    quality_flags: frozenset[QualityFlag]
    coverage: float | None = None


def resample_instant(
    measurements: Iterable[Measurement], bucket_width: timedelta,
    *, expected_period: timedelta | None = None,
) -> tuple[ResampledPoint, ...]:
    """Mean of instantaneous readings in UTC buckets; no gap filling.

    When cadence is supplied, coverage counts distinct expected-cadence slots,
    so repeated or clustered readings cannot make a sparse bucket look full.
    """

    _require_positive_width(bucket_width)
    if expected_period is not None and expected_period <= timedelta(0):
        raise ValueError("expected_period must be positive")
    buckets: dict[tuple[ConsumptionKey, datetime], list[Measurement]] = {}
    unit_by_key: dict[ConsumptionKey, str] = {}
    for item in measurements:
        if item.kind != MeasurementKind.INSTANT:
            raise ValueError("resample_instant requires instant measurements")
        if QualityFlag.CONFLICT in item.quality_flags:
            raise ValueError("conflicting instant measurement requires reconciliation")
        key: ConsumptionKey = item.source_id, item.meter_id, item.utility, item.metric
        existing_unit = unit_by_key.setdefault(key, item.unit)
        if existing_unit != item.unit:
            raise ValueError("cannot aggregate mixed units within a series")
        start = _bucket_start(item.observed_at, bucket_width)
        buckets.setdefault((key, start), []).append(item)
    output: list[ResampledPoint] = []
    for (key, start), items in buckets.items():
        units = {item.unit for item in items}
        if len(units) != 1:
            raise ValueError("cannot aggregate mixed units within a series")
        flags = frozenset().union(*(item.quality_flags for item in items))
        coverage = None
        if expected_period is not None:
            expected_slots = ceil(bucket_width / expected_period)
            occupied = {(item.observed_at - start) // expected_period for item in items}
            coverage = min(1.0, len(occupied) / expected_slots)
        output.append(
            ResampledPoint(
                *key,
                start,
                start + bucket_width,
                sum((item.value for item in items), Decimal(0)) / len(items),
                items[0].unit,
                len(items),
                flags,
                coverage,
            )
        )
    return tuple(sorted(output, key=_resampled_sort_key))


def resample_consumption(
    intervals: Iterable[ConsumptionInterval],
    bucket_width: timedelta,
    *,
    allocation: str = "strict",
) -> tuple[ResampledPoint, ...]:
    """Sum consumption into buckets.

    ``strict`` rejects an interval crossing a bucket edge. ``uniform`` splits
    such intervals in proportion to duration and marks those buckets as
    estimated. This assumption must be selected explicitly by the caller.
    """

    _require_positive_width(bucket_width)
    if allocation not in {"strict", "uniform"}:
        raise ValueError("allocation must be 'strict' or 'uniform'")
    ordered = sorted(intervals, key=_consumption_sort_key)
    previous_by_key: dict[ConsumptionKey, ConsumptionInterval] = {}
    unit_by_key: dict[ConsumptionKey, str] = {}
    parts: dict[tuple[ConsumptionKey, datetime], list[tuple[Decimal, frozenset[QualityFlag], timedelta]]] = {}
    for item in ordered:
        if item.start.tzinfo is None or item.end.tzinfo is None or item.start >= item.end:
            raise ValueError("consumption intervals need aware, increasing timestamps")
        if QualityFlag.CONFLICT in item.quality_flags:
            raise ValueError("conflicting consumption interval requires reconciliation")
        previous = previous_by_key.get(item.key)
        if previous is not None and item.start < previous.end:
            raise ValueError("overlapping consumption intervals would double count")
        previous_by_key[item.key] = item
        existing_unit = unit_by_key.setdefault(item.key, item.unit)
        if existing_unit != item.unit:
            raise ValueError("cannot aggregate mixed units within a series")

        first_bucket = _bucket_start(item.start, bucket_width)
        if allocation == "strict" and item.end > first_bucket + bucket_width:
            raise ValueError("interval crosses bucket boundary; choose uniform allocation explicitly")
        cursor = item.start
        remaining = item.value
        while cursor < item.end:
            start = _bucket_start(cursor, bucket_width)
            part_end = min(item.end, start + bucket_width)
            is_final = part_end == item.end
            part = remaining if is_final else item.value * _duration_ratio(cursor, part_end, item.start, item.end)
            remaining -= part
            flags = item.quality_flags
            if first_bucket + bucket_width < item.end:
                flags = flags | frozenset({QualityFlag.ESTIMATED_ALLOCATION})
            parts.setdefault((item.key, start), []).append((part, flags, part_end - cursor))
            cursor = part_end

    output: list[ResampledPoint] = []
    for (key, start), values in parts.items():
        flags = frozenset().union(*(entry[1] for entry in values))
        output.append(
            ResampledPoint(
                *key,
                start,
                start + bucket_width,
                sum((entry[0] for entry in values), Decimal(0)),
                unit_by_key[key],
                len(values),
                flags,
                min(1.0, sum((entry[2] for entry in values), timedelta(0)) / bucket_width),
            )
        )
    return tuple(sorted(output, key=_resampled_sort_key))


def _event(code: str, item: Measurement, detail: str) -> DataQualityEvent:
    return DataQualityEvent(code, item.measurement_id, item.series_key, item.observed_at, detail)


def _measurement_sort_key(item: Measurement) -> tuple[object, ...]:
    return (
        item.source_id, item.meter_id, item.utility.value, item.metric,
        item.kind.value, item.observed_at, item.measurement_id,
    )


def _consumption_sort_key(item: ConsumptionInterval) -> tuple[object, ...]:
    return item.source_id, item.meter_id, item.utility.value, item.metric, item.start, item.end


def _resampled_sort_key(item: ResampledPoint) -> tuple[object, ...]:
    return item.source_id, item.meter_id, item.utility.value, item.metric, item.start


def _require_positive_width(width: timedelta) -> None:
    if width <= timedelta(0):
        raise ValueError("bucket_width must be positive")


def _bucket_start(instant: datetime, width: timedelta) -> datetime:
    if instant.tzinfo is None or instant.utcoffset() is None:
        raise ValueError("timestamps must include timezone information")
    utc_instant = instant.astimezone(timezone.utc)
    return _EPOCH + ((utc_instant - _EPOCH) // width) * width


def _duration_ratio(start: datetime, end: datetime, full_start: datetime, full_end: datetime) -> Decimal:
    part = end - start
    full = full_end - full_start
    part_us = (part.days * 86400 + part.seconds) * 1_000_000 + part.microseconds
    full_us = (full.days * 86400 + full.seconds) * 1_000_000 + full.microseconds
    return Decimal(part_us) / Decimal(full_us)

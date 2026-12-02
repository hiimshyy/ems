"""Causal features for one regularly sampled EMS time series.

Feature values at time ``t`` use only observations strictly before ``t``.
Missing or invalid observations remain in the time grid and invalidate any
feature whose exact input window crosses them; no imputation is performed.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from math import isfinite
from statistics import fmean, pstdev
from types import MappingProxyType
from typing import Mapping, Sequence

from .forecast import Sample


class FeatureInputError(ValueError):
    """The series grid or feature specification cannot be used as supplied."""


def _steps(name: str, values: tuple[int, ...]) -> tuple[int, ...]:
    if not isinstance(values, tuple):
        raise FeatureInputError(f"{name} must be a tuple of positive integers")
    if any(not isinstance(value, int) or isinstance(value, bool) or value < 1 for value in values):
        raise FeatureInputError(f"{name} must contain only positive integers")
    if len(values) != len(set(values)):
        raise FeatureInputError(f"{name} contains duplicate window sizes")
    return values


@dataclass(frozen=True, slots=True)
class FeatureSpec:
    """Explicit lags and trailing windows, measured in sample steps.

    ``rate_windows=(k,)`` yields the change from ``t-1-k`` to ``t-1`` per
    second. Rolling standard deviation is population standard deviation.
    """

    lags: tuple[int, ...] = ()
    rolling_windows: tuple[int, ...] = ()
    rate_windows: tuple[int, ...] = ()

    def __post_init__(self) -> None:
        _steps("lags", self.lags)
        _steps("rolling_windows", self.rolling_windows)
        _steps("rate_windows", self.rate_windows)
        if not (self.lags or self.rolling_windows or self.rate_windows):
            raise FeatureInputError("select at least one feature")


@dataclass(frozen=True, slots=True)
class FeatureRow:
    stream_id: str
    sample: Sample
    features: Mapping[str, float | None]

    def __post_init__(self) -> None:
        if not isinstance(self.stream_id, str) or not self.stream_id or self.stream_id.strip() != self.stream_id:
            raise FeatureInputError("stream_id must be a nonempty, trimmed string")
        if not isinstance(self.sample, Sample):
            raise FeatureInputError("sample must be a Sample")
        if not isinstance(self.features, Mapping):
            raise FeatureInputError("features must be a mapping")
        for name, value in self.features.items():
            if not isinstance(name, str) or not name:
                raise FeatureInputError("feature names must be nonempty strings")
            if value is not None and not _finite_number(value):
                raise FeatureInputError(f"feature {name!r} must be finite or None")
        object.__setattr__(self, "features", MappingProxyType(dict(self.features)))

    @property
    def timestamp(self) -> datetime:
        return self.sample.timestamp

    @property
    def observation_valid(self) -> bool:
        return _good(self.sample)


def _good(sample: Sample) -> bool:
    return (
        sample.quality_ok is True
        and _finite_number(sample.value)
    )


def _finite_number(value: object) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return isfinite(value)
    except OverflowError:
        return False


def _finite_or_none(value: float) -> float | None:
    return value if isfinite(value) else None


def _validate_series(samples: Sequence[Sample], resolution: timedelta) -> None:
    if not isinstance(resolution, timedelta) or resolution <= timedelta(0):
        raise FeatureInputError("resolution must be a positive timedelta")
    previous: datetime | None = None
    for sample in samples:
        if not isinstance(sample, Sample):
            raise FeatureInputError("every observation must be a Sample")
        stamp = sample.timestamp
        if not isinstance(stamp, datetime) or stamp.tzinfo is None or stamp.utcoffset() != timedelta(0):
            raise FeatureInputError("sample timestamps must be timezone-aware UTC")
        if previous is not None and stamp - previous != resolution:
            raise FeatureInputError("samples must form a regular UTC grid; represent gaps with value=None")
        previous = stamp


def build_features(
    samples: Sequence[Sample],
    *,
    stream_id: str,
    resolution: timedelta,
    spec: FeatureSpec,
) -> tuple[FeatureRow, ...]:
    """Generate rows without using each row's current or future value.

    Feature values are ``None`` until their complete historical window exists
    and contains only valid observations. Rows themselves are retained even
    when the current observation has missing/invalid quality.
    """
    if not isinstance(spec, FeatureSpec):
        raise FeatureInputError("spec must be a FeatureSpec")
    if not isinstance(stream_id, str) or not stream_id or stream_id.strip() != stream_id:
        raise FeatureInputError("stream_id must be a nonempty, trimmed string")
    _validate_series(samples, resolution)

    values: list[float | None] = [float(item.value) if _good(item) else None for item in samples]
    output: list[FeatureRow] = []
    seconds = resolution.total_seconds()
    for index, sample in enumerate(samples):
        features: dict[str, float | None] = {}
        for lag in spec.lags:
            prior = index - lag
            features[f"lag_{lag}"] = values[prior] if prior >= 0 else None
        for window in spec.rolling_windows:
            prior = values[index - window : index] if index >= window else ()
            complete = len(prior) == window and all(value is not None for value in prior)
            features[f"rolling_mean_{window}"] = _finite_or_none(fmean(prior)) if complete else None  # type: ignore[arg-type]
            features[f"rolling_std_{window}"] = _finite_or_none(pstdev(prior)) if complete else None  # type: ignore[arg-type]
        for window in spec.rate_windows:
            near = index - 1
            far = near - window
            if far >= 0 and values[near] is not None and values[far] is not None:
                rate = (values[near] - values[far]) / (window * seconds)  # type: ignore[operator]
                features[f"rate_per_second_{window}"] = _finite_or_none(rate)
            else:
                features[f"rate_per_second_{window}"] = None
        output.append(FeatureRow(stream_id, sample, features))
    return tuple(output)

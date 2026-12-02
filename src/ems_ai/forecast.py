"""Small, dependency-free time-series forecasting baselines.

All horizons are a number of samples at the caller-provided ``resolution``.
The caller must supply a regularly spaced, timestamped series; missing readings
must be represented by a sample with ``value=None``. A forecast only trains on
the contiguous valid suffix ending at its origin. This prevents a missing or
bad reading from silently changing the meaning of a seasonal lag.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from math import isfinite
from typing import Literal, Sequence


ModelName = Literal[
    "last_value", "moving_average", "seasonal_naive", "ets", "holt_winters"
]


class ForecastError(ValueError):
    """Base error for invalid forecast input or unavailable history."""


class InvalidSeriesError(ForecastError):
    """The timestamps, resolution, or forecast options are invalid."""


class InsufficientHistoryError(ForecastError):
    """There is not enough recent, good-quality history for this model."""


@dataclass(frozen=True)
class Sample:
    timestamp: datetime
    value: float | None
    quality_ok: bool = True


@dataclass(frozen=True)
class ForecastPoint:
    timestamp: datetime
    value: float


@dataclass(frozen=True)
class ForecastResult:
    model: ModelName
    origin: datetime
    resolution: timedelta
    points: tuple[ForecastPoint, ...]
    training_samples: int


@dataclass(frozen=True)
class EvaluationResult:
    model: ModelName
    steps_ahead: int
    evaluated: int
    skipped_invalid_target: int
    skipped_invalid_history: int
    skipped_insufficient_history: int
    out_of_domain_predictions: int
    mae: float | None
    wape: float | None


def _is_valid(sample: Sample) -> bool:
    if sample.quality_ok is not True or sample.value is None:
        return False
    if isinstance(sample.value, bool) or not isinstance(sample.value, (int, float)):
        return False
    return isfinite(sample.value)


def _validate_series(samples: Sequence[Sample], resolution: timedelta) -> None:
    if not isinstance(resolution, timedelta) or resolution <= timedelta(0):
        raise InvalidSeriesError("resolution must be a positive timedelta")
    if not samples:
        raise InsufficientHistoryError("at least one sample is required")
    previous: datetime | None = None
    for sample in samples:
        if not isinstance(sample, Sample):
            raise InvalidSeriesError("every observation must be a Sample")
        timestamp = sample.timestamp
        if not isinstance(timestamp, datetime) or timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise InvalidSeriesError("sample timestamps must be timezone-aware UTC")
        if timestamp.utcoffset() != timedelta(0):
            raise InvalidSeriesError("sample timestamps must be UTC")
        if previous is not None and timestamp - previous != resolution:
            raise InvalidSeriesError(
                "samples must be ordered and regularly spaced; use value=None for missing intervals"
            )
        previous = timestamp


def _positive_int(name: str, value: int | None) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise InvalidSeriesError(f"{name} must be a positive integer")
    return value


def _rate(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value) or not 0 < value <= 1:
        raise InvalidSeriesError(f"{name} must be in (0, 1]")
    return float(value)


def _recent_values(samples: Sequence[Sample]) -> list[float]:
    if not _is_valid(samples[-1]):
        raise InsufficientHistoryError("the latest sample is missing or has invalid quality")
    values: list[float] = []
    for sample in reversed(samples):
        if not _is_valid(sample):
            break
        values.append(float(sample.value))  # type: ignore[arg-type]
    values.reverse()
    return values


def _required_history(model: ModelName, window: int | None, seasonal_period: int | None) -> int:
    if model == "last_value":
        return 1
    if model == "moving_average":
        return _positive_int("window", window)
    if model == "seasonal_naive":
        return _positive_int("seasonal_period", seasonal_period)
    if model == "ets":
        return 2
    if model == "holt_winters":
        return 2 * _positive_int("seasonal_period", seasonal_period)
    raise InvalidSeriesError(f"unknown model: {model!r}")


def _holt(values: Sequence[float], horizon: int, alpha: float, beta: float) -> list[float]:
    level, trend = values[1], values[1] - values[0]
    for value in values[2:]:
        old_level = level
        level = alpha * value + (1 - alpha) * (level + trend)
        trend = beta * (level - old_level) + (1 - beta) * trend
    return [level + step * trend for step in range(1, horizon + 1)]


def _holt_winters(
    values: Sequence[float], horizon: int, period: int, alpha: float, beta: float, gamma: float
) -> list[float]:
    first_mean = sum(values[:period]) / period
    second_mean = sum(values[period : 2 * period]) / period
    trend = (second_mean - first_mean) / period
    # A season's mean is centered halfway through that season, whereas the
    # recursive level below represents the final observed time step.
    center = (period - 1) / 2
    level = second_mean + center * trend
    seasonal = [
        (
            values[index] - (first_mean + (index - center) * trend)
            + values[index + period] - (second_mean + (index - center) * trend)
        ) / 2
        for index in range(period)
    ]
    for index in range(2 * period, len(values)):
        value = values[index]
        season_index = index % period
        old_level = level
        level = alpha * (value - seasonal[season_index]) + (1 - alpha) * (level + trend)
        trend = beta * (level - old_level) + (1 - beta) * trend
        seasonal[season_index] = gamma * (value - level) + (1 - gamma) * seasonal[season_index]
    return [
        level + step * trend + seasonal[(len(values) - 1 + step) % period]
        for step in range(1, horizon + 1)
    ]


def forecast(
    samples: Sequence[Sample],
    *,
    resolution: timedelta,
    horizon: int,
    model: ModelName,
    window: int | None = None,
    seasonal_period: int | None = None,
    alpha: float = 0.2,
    beta: float = 0.1,
    gamma: float = 0.1,
) -> ForecastResult:
    """Predict ``horizon`` future samples without crossing invalid training data.

    ``ets`` is Holt's additive level and trend method; ``holt_winters`` adds an
    additive seasonal component. Their smoothing coefficients are fixed unless
    the caller explicitly supplies alternatives; no hyperparameter fitting is
    performed here. Values are not clipped because signed measurements can be
    legitimate (for example net electrical power).
    """
    _validate_series(samples, resolution)
    horizon = _positive_int("horizon", horizon)
    required = _required_history(model, window, seasonal_period)
    alpha = _rate("alpha", alpha)
    beta = _rate("beta", beta)
    gamma = _rate("gamma", gamma)
    values = _recent_values(samples)
    if len(values) < required:
        raise InsufficientHistoryError(
            f"{model} needs {required} contiguous valid samples; only {len(values)} available"
        )

    if model == "last_value":
        predictions = [values[-1]] * horizon
        used_samples = 1
    elif model == "moving_average":
        mean = sum(values[-required:]) / required
        predictions = [mean] * horizon
        used_samples = required
    elif model == "seasonal_naive":
        cycle = values[-required:]
        predictions = [cycle[(step - 1) % required] for step in range(1, horizon + 1)]
        used_samples = required
    elif model == "ets":
        predictions = _holt(values, horizon, alpha, beta)
        used_samples = len(values)
    else:
        assert seasonal_period is not None
        predictions = _holt_winters(values, horizon, seasonal_period, alpha, beta, gamma)
        used_samples = len(values)

    if not all(isfinite(prediction) for prediction in predictions):
        raise ForecastError("forecast produced non-finite values")

    origin = samples[-1].timestamp
    points = tuple(
        ForecastPoint(origin + resolution * step, prediction)
        for step, prediction in enumerate(predictions, start=1)
    )
    return ForecastResult(model, origin, resolution, points, used_samples)


def walk_forward_evaluate(
    samples: Sequence[Sample],
    *,
    resolution: timedelta,
    steps_ahead: int,
    model: ModelName,
    min_train_size: int | None = None,
    window: int | None = None,
    seasonal_period: int | None = None,
    alpha: float = 0.2,
    beta: float = 0.1,
    gamma: float = 0.1,
    value_domain: Literal["signed", "nonnegative"] = "signed",
) -> EvaluationResult:
    """Evaluate the exact ``steps_ahead`` target from each earlier origin.

    WAPE is a ratio (not a percentage); it is ``None`` if every evaluated
    actual is zero. Origins with invalid recent history or targets are counted
    and omitted. Training always ends at the origin, before the target.
    """
    _validate_series(samples, resolution)
    steps_ahead = _positive_int("steps_ahead", steps_ahead)
    required = _required_history(model, window, seasonal_period)
    if min_train_size is None:
        min_train_size = required
    else:
        min_train_size = _positive_int("min_train_size", min_train_size)
    _rate("alpha", alpha)
    _rate("beta", beta)
    _rate("gamma", gamma)
    if value_domain not in {"signed", "nonnegative"}:
        raise InvalidSeriesError("value_domain must be signed or nonnegative")
    if value_domain == "nonnegative" and any(
        _is_valid(sample) and sample.value is not None and sample.value < 0
        for sample in samples
    ):
        raise InvalidSeriesError("nonnegative series contains a negative valid observation")

    errors: list[float] = []
    actual_magnitudes: list[float] = []
    bad_target = bad_history = short_history = out_of_domain = 0
    for origin_index in range(len(samples) - steps_ahead):
        target = samples[origin_index + steps_ahead]
        if not _is_valid(target):
            bad_target += 1
            continue
        if origin_index + 1 < min_train_size:
            short_history += 1
            continue
        if not _is_valid(samples[origin_index]):
            bad_history += 1
            continue
        if len(_recent_values(samples[: origin_index + 1])) < min_train_size:
            short_history += 1
            continue
        try:
            prediction = forecast(
                samples[: origin_index + 1],
                resolution=resolution,
                horizon=steps_ahead,
                model=model,
                window=window,
                seasonal_period=seasonal_period,
                alpha=alpha,
                beta=beta,
                gamma=gamma,
            ).points[-1]
        except InsufficientHistoryError:
            short_history += 1
            continue
        actual = float(target.value)  # type: ignore[arg-type]
        if value_domain == "nonnegative" and prediction.value < 0:
            out_of_domain += 1
        errors.append(abs(prediction.value - actual))
        actual_magnitudes.append(abs(actual))

    absolute_error = sum(errors)
    actual_total = sum(actual_magnitudes)
    return EvaluationResult(
        model=model,
        steps_ahead=steps_ahead,
        evaluated=len(errors),
        skipped_invalid_target=bad_target,
        skipped_invalid_history=bad_history,
        skipped_insufficient_history=short_history,
        out_of_domain_predictions=out_of_domain,
        mae=absolute_error / len(errors) if errors else None,
        wape=absolute_error / actual_total if actual_total else None,
    )


def compare_baselines(
    samples: Sequence[Sample],
    *,
    resolution: timedelta,
    steps_ahead: int,
    moving_window: int,
    seasonal_period: int,
    min_train_size: int | None = None,
    value_domain: Literal["signed", "nonnegative"] = "signed",
) -> dict[ModelName, EvaluationResult]:
    """Walk-forward comparison of every built-in baseline on one series."""
    _positive_int("moving_window", moving_window)
    _positive_int("seasonal_period", seasonal_period)
    common_minimum = max(2 * seasonal_period, moving_window, 2)
    if min_train_size is None:
        min_train_size = common_minimum
    else:
        min_train_size = max(_positive_int("min_train_size", min_train_size), common_minimum)
    models: tuple[ModelName, ...] = (
        "last_value", "moving_average", "seasonal_naive", "ets", "holt_winters"
    )
    return {
        model: walk_forward_evaluate(
            samples,
            resolution=resolution,
            steps_ahead=steps_ahead,
            model=model,
            min_train_size=min_train_size,
            window=moving_window,
            seasonal_period=seasonal_period,
            value_domain=value_domain,
        )
        for model in models
    }

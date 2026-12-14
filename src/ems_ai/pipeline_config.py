"""Versioned configuration of the Tram Tong event pipeline.

Every tunable number of the cleaning, bucketing, detection and grouping stages
lives in one JSON file. The code holds no defaults: a missing key, an unknown
key or a value of the wrong type stops with ``ConfigError``. The numbers in
``examples/tramtong-*.json`` are proposals, not operator-approved limits.

The SHA-256 of the canonical JSON is recorded in reports so a result can be
tied to the exact configuration that produced it.
"""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
from typing import Any, Mapping


class ConfigError(ValueError):
    """The configuration is incomplete or has an invalid value."""


def _section(body: Any, name: str, required: tuple[str, ...]) -> Mapping[str, Any]:
    if not isinstance(body, Mapping):
        raise ConfigError(f"{name} must be an object")
    missing = [key for key in required if key not in body]
    if missing:
        raise ConfigError(f"{name} is missing required keys: {missing}")
    unknown = sorted(set(body) - set(required))
    if unknown:
        raise ConfigError(f"{name} has unknown keys: {unknown}")
    return body


def _number(body: Mapping[str, Any], key: str, name: str, *, positive: bool = True) -> float:
    value = body[key]
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value):
        raise ConfigError(f"{name}.{key} must be a finite number")
    if positive and value <= 0:
        raise ConfigError(f"{name}.{key} must be positive")
    return float(value)


def _integer(body: Mapping[str, Any], key: str, name: str, *, minimum: int = 1) -> int:
    value = body[key]
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ConfigError(f"{name}.{key} must be an integer >= {minimum}")
    return value


def _boolean(body: Mapping[str, Any], key: str, name: str) -> bool:
    value = body[key]
    if not isinstance(value, bool):
        raise ConfigError(f"{name}.{key} must be true or false")
    return value


def _text(body: Mapping[str, Any], key: str, name: str) -> str:
    value = body[key]
    if not isinstance(value, str) or not value or value.strip() != value:
        raise ConfigError(f"{name}.{key} must be a nonempty, trimmed string")
    return value


def _texts(body: Mapping[str, Any], key: str, name: str) -> tuple[str, ...]:
    value = body[key]
    if (not isinstance(value, list)
            or any(not isinstance(item, str) or not item for item in value)
            or len(set(value)) != len(value)):
        raise ConfigError(f"{name}.{key} must be a list of unique nonempty strings")
    return tuple(value)


@dataclass(frozen=True)
class CleaningConfig:
    """Stage S2 parameters (R3, R4, R5, R8, R9, R10 of the W6 spec).

    gap_seconds           R4: a longer silence between rows resets baseline history
    pf_min_current_a      R5: power factor is ``missing`` below this average current
    exclude_backlog       R3: rows with ``delivery=backlog_suspected`` are never scored
    phase_sum_tolerance   R9: relative |P_total - sum(P_phase)| above which the row is tagged
    phase_sum_min_kw      R9: no tag when both totals are below this magnitude
    counter_max_power_kw  R8: physical ceiling used to reject an energy counter step
    frozen_metrics        R10: registers known not to change; never configured for detection
    """

    gap_seconds: float
    pf_min_current_a: float
    exclude_backlog: bool
    phase_sum_tolerance: float
    phase_sum_min_kw: float
    counter_max_power_kw: float
    frozen_metrics: tuple[str, ...]

    FIELDS = ("gap_seconds", "pf_min_current_a", "exclude_backlog", "phase_sum_tolerance",
              "phase_sum_min_kw", "counter_max_power_kw", "frozen_metrics")

    def __post_init__(self) -> None:
        for name in ("gap_seconds", "pf_min_current_a", "phase_sum_tolerance",
                     "phase_sum_min_kw", "counter_max_power_kw"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value) or value <= 0:
                raise ConfigError(f"cleaning.{name} must be a positive finite number")
        if not isinstance(self.exclude_backlog, bool):
            raise ConfigError("cleaning.exclude_backlog must be true or false")

    @classmethod
    def from_mapping(cls, body: Any) -> "CleaningConfig":
        data = _section(body, "cleaning", cls.FIELDS)
        return cls(
            gap_seconds=_number(data, "gap_seconds", "cleaning"),
            pf_min_current_a=_number(data, "pf_min_current_a", "cleaning"),
            exclude_backlog=_boolean(data, "exclude_backlog", "cleaning"),
            phase_sum_tolerance=_number(data, "phase_sum_tolerance", "cleaning"),
            phase_sum_min_kw=_number(data, "phase_sum_min_kw", "cleaning"),
            counter_max_power_kw=_number(data, "counter_max_power_kw", "cleaning"),
            frozen_metrics=_texts(data, "frozen_metrics", "cleaning"),
        )


@dataclass(frozen=True)
class BucketConfig:
    """Stage S3 parameters.

    bucket_seconds            width of one UTC-aligned bucket (900 = the 15-minute plan)
    reference_rows_per_bucket rows a full bucket would hold at the nominal cadence
    min_bucket_coverage       share of the reference a metric needs to be valid
    metrics                   metrics aggregated into every bucket
    energy_counters           cumulative kWh counters turned into per-bucket deltas
    """

    bucket_seconds: int
    reference_rows_per_bucket: int
    min_bucket_coverage: float
    metrics: tuple[str, ...]
    energy_counters: tuple[str, ...]

    FIELDS = ("bucket_seconds", "reference_rows_per_bucket", "min_bucket_coverage",
              "metrics", "energy_counters")

    def __post_init__(self) -> None:
        for name in ("bucket_seconds", "reference_rows_per_bucket"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ConfigError(f"buckets.{name} must be a positive integer")
        if (isinstance(self.min_bucket_coverage, bool)
                or not isinstance(self.min_bucket_coverage, (int, float))
                or not 0 < self.min_bucket_coverage <= 1):
            raise ConfigError("buckets.min_bucket_coverage must be in (0, 1]")
        if not self.metrics:
            raise ConfigError("buckets.metrics must not be empty")

    @classmethod
    def from_mapping(cls, body: Any) -> "BucketConfig":
        data = _section(body, "buckets", cls.FIELDS)
        return cls(
            bucket_seconds=_integer(data, "bucket_seconds", "buckets"),
            reference_rows_per_bucket=_integer(data, "reference_rows_per_bucket", "buckets"),
            min_bucket_coverage=_number(data, "min_bucket_coverage", "buckets"),
            metrics=_texts(data, "metrics", "buckets"),
            energy_counters=_texts(data, "energy_counters", "buckets"),
        )


SEVERITIES = ("low", "medium", "high")


@dataclass(frozen=True)
class DetectorConfig:
    """Stage S4 parameters of the bucket robust z-score detector.

    metrics                scored metrics (frozen registers are refused)
    lookback_buckets       valid bucket means kept as the rolling baseline
    min_history_buckets    fewer earlier valid buckets -> ``insufficient_data``
    max_gap_buckets        a longer hole in the bucket index clears the baseline
    watch_score            lowest robust z-score that counts (severity ``low``)
    medium_score           score from which severity is ``medium``
    high_score             score from which severity is ``high``
    persist_buckets        consecutive flagged buckets needed before an anomaly is reported
    same_direction         flagged buckets of a run must deviate the same way
    min_scale_absolute     per metric floor of the robust scale, in the metric unit
    min_scale_relative     floor of the robust scale as a share of |baseline median|
    flatline_metrics       metrics checked for an unchanged register
    flatline_seconds       an unchanged run at least this long is a ``flatline``
    flatline_severity      severity given to a flatline
    """

    detector_id: str
    model_version: str
    metrics: tuple[str, ...]
    lookback_buckets: int
    min_history_buckets: int
    max_gap_buckets: int
    watch_score: float
    medium_score: float
    high_score: float
    persist_buckets: int
    same_direction: bool
    min_scale_absolute: tuple[tuple[str, float], ...]
    min_scale_relative: float
    flatline_metrics: tuple[str, ...]
    flatline_seconds: float
    flatline_severity: str

    FIELDS = ("detector_id", "model_version", "metrics", "lookback_buckets",
              "min_history_buckets", "max_gap_buckets", "watch_score", "medium_score",
              "high_score", "persist_buckets", "same_direction", "min_scale_absolute",
              "min_scale_relative", "flatline_metrics", "flatline_seconds",
              "flatline_severity")

    def __post_init__(self) -> None:
        if not self.metrics:
            raise ConfigError("detector.metrics must not be empty")
        if self.min_history_buckets < 3 or self.lookback_buckets < self.min_history_buckets:
            raise ConfigError("detector needs lookback_buckets >= min_history_buckets >= 3")
        if not 0 < self.watch_score <= self.medium_score < self.high_score:
            raise ConfigError("detector needs 0 < watch_score <= medium_score < high_score")
        floors = dict(self.min_scale_absolute)
        missing = [m for m in self.metrics if m not in floors]
        if missing:
            raise ConfigError(f"detector.min_scale_absolute has no floor for: {missing}")
        if any(not isfinite(v) or v <= 0 for v in floors.values()):
            raise ConfigError("detector.min_scale_absolute floors must be positive")
        unknown = [m for m in self.flatline_metrics if m not in self.metrics]
        if unknown:
            raise ConfigError(f"detector.flatline_metrics must be scored metrics: {unknown}")
        if self.flatline_severity not in SEVERITIES:
            raise ConfigError(f"detector.flatline_severity must be one of {SEVERITIES}")

    @classmethod
    def from_mapping(cls, body: Any) -> "DetectorConfig":
        data = _section(body, "detector", cls.FIELDS)
        floors = data["min_scale_absolute"]
        if not isinstance(floors, Mapping) or not floors:
            raise ConfigError("detector.min_scale_absolute must be a non-empty object")
        for key, value in floors.items():
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ConfigError(f"detector.min_scale_absolute.{key} must be a number")
        return cls(
            detector_id=_text(data, "detector_id", "detector"),
            model_version=_text(data, "model_version", "detector"),
            metrics=_texts(data, "metrics", "detector"),
            lookback_buckets=_integer(data, "lookback_buckets", "detector"),
            min_history_buckets=_integer(data, "min_history_buckets", "detector"),
            max_gap_buckets=_integer(data, "max_gap_buckets", "detector"),
            watch_score=_number(data, "watch_score", "detector"),
            medium_score=_number(data, "medium_score", "detector"),
            high_score=_number(data, "high_score", "detector"),
            persist_buckets=_integer(data, "persist_buckets", "detector"),
            same_direction=_boolean(data, "same_direction", "detector"),
            min_scale_absolute=tuple(sorted((str(k), float(v)) for k, v in floors.items())),
            min_scale_relative=_number(data, "min_scale_relative", "detector"),
            flatline_metrics=_texts(data, "flatline_metrics", "detector"),
            flatline_seconds=_number(data, "flatline_seconds", "detector"),
            flatline_severity=_text(data, "flatline_severity", "detector"),
        )


@dataclass(frozen=True)
class GroupingConfig:
    """Stage S5 parameters and the stream identity written into every event.

    episode_gap_seconds   anomalies of one metric closer than this form one episode
    incident_gap_seconds  episodes of different metrics closer than this form one incident
    report_min_severity   incidents below it stay out of the event file (kept as ``watch``)
    ruleset_id            names this grouping rule set inside every ``event_key``
    """

    source_id: str
    meter_id: str
    utility: str
    ruleset_id: str
    episode_gap_seconds: float
    incident_gap_seconds: float
    report_min_severity: str

    FIELDS = ("source_id", "meter_id", "utility", "ruleset_id", "episode_gap_seconds",
              "incident_gap_seconds", "report_min_severity")

    def __post_init__(self) -> None:
        if self.report_min_severity not in SEVERITIES:
            raise ConfigError(f"grouping.report_min_severity must be one of {SEVERITIES}")
        if self.utility not in ("electric", "water", "gas"):
            raise ConfigError("grouping.utility must be electric, water or gas")
        for name in ("episode_gap_seconds", "incident_gap_seconds"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value) or value < 0:
                raise ConfigError(f"grouping.{name} must be a finite number >= 0")

    @classmethod
    def from_mapping(cls, body: Any) -> "GroupingConfig":
        data = _section(body, "grouping", cls.FIELDS)
        return cls(
            source_id=_text(data, "source_id", "grouping"),
            meter_id=_text(data, "meter_id", "grouping"),
            utility=_text(data, "utility", "grouping"),
            ruleset_id=_text(data, "ruleset_id", "grouping"),
            episode_gap_seconds=_number(data, "episode_gap_seconds", "grouping", positive=False),
            incident_gap_seconds=_number(data, "incident_gap_seconds", "grouping", positive=False),
            report_min_severity=_text(data, "report_min_severity", "grouping"),
        )


@dataclass(frozen=True)
class PipelineConfig:
    config_id: str
    cleaning: CleaningConfig
    buckets: BucketConfig
    detector: DetectorConfig
    grouping: GroupingConfig
    sha256: str

    TOP_LEVEL = ("config_id", "cleaning", "buckets", "detector", "grouping")


def canonical_json(body: Mapping[str, Any]) -> str:
    return json.dumps(body, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False)


def parse_pipeline_config(body: Any) -> PipelineConfig:
    data = _section(body, "config", PipelineConfig.TOP_LEVEL)
    return PipelineConfig(
        config_id=_text(data, "config_id", "config"),
        cleaning=CleaningConfig.from_mapping(data["cleaning"]),
        buckets=BucketConfig.from_mapping(data["buckets"]),
        detector=DetectorConfig.from_mapping(data["detector"]),
        grouping=GroupingConfig.from_mapping(data["grouping"]),
        sha256=sha256(canonical_json(body).encode("utf-8")).hexdigest(),
    )


def load_pipeline_config(path: str | Path) -> PipelineConfig:
    try:
        body = json.loads(Path(path).read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ConfigError(f"config is not valid JSON: {exc}") from exc
    return parse_pipeline_config(body)

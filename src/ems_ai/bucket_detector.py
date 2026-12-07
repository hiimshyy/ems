"""Bucket detector (S4): robust z-score of bucket means against a rolling baseline.

Method from the EMS Research W6 report: each bucket mean is compared with the
median of the previous ``lookback_buckets`` valid bucket means, scaled by the
MAD (``anomaly.robust_center_scale``) with a floor, so a score is
``|mean - median| / scale``. A bucket only counts when the previous
``persist_buckets - 1`` buckets also deviated (same direction when configured);
the reported score of such a run is the smallest of its buckets, so a run is
``medium`` only when every bucket of it is. A bucket whose longest unchanged
run reaches ``flatline_seconds`` is a ``flatline`` anomaly of its own.

Causal and streaming: ``advance`` sees one bucket at a time and the state
serializes to JSON, so an incremental run equals a batch run. Statuses keep the
repository meaning: ``insufficient_data`` and ``data_quality`` are never
anomalies. Evidence holds measured values for the event file; callers must not
print them.

``Detector`` is the slot for other methods: anything with ``advance`` and
``model_version`` can replace this one in the pipeline.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
import json
from statistics import median
from typing import Protocol, Sequence

from .anomaly import Detection, SeverityBands, robust_center_scale
from .cleaning import check_detector_metrics
from .pipeline_config import CleaningConfig, ConfigError, DetectorConfig
from .tramtong_buckets import Bucket


STATE_VERSION = "bucket-robust-z-state-v1"
DETECTOR_ID = "bucket_robust_z"
EVENT_BASELINE = "baseline_deviation"
EVENT_FLATLINE = "flatline"


@dataclass(frozen=True)
class MetricDetection:
    metric: str
    bucket_index: int
    detection: Detection


class Detector(Protocol):
    model_version: str

    def advance(self, bucket: Bucket) -> list[MetricDetection]: ...

    def to_json(self) -> str: ...


def _detection(bucket: Bucket, start: datetime, status: str, severity: str, score: float | None,
               event_type: str, evidence: dict, version: str) -> Detection:
    return Detection(
        timestamp=bucket.start, window_start=start, window_end=bucket.end,
        status=status, severity=severity, score=score,  # type: ignore[arg-type]
        event_type=event_type, evidence=evidence, model_version=version,
    )


class BucketRobustZDetector:
    def __init__(self, config: DetectorConfig, cleaning: CleaningConfig) -> None:
        if config.detector_id != DETECTOR_ID:
            raise ConfigError(f"detector_id must be {DETECTOR_ID!r}")
        check_detector_metrics(config.metrics, cleaning)
        self.config = config
        self.model_version = config.model_version
        self._floors = dict(config.min_scale_absolute)
        self._bands = SeverityBands(config.medium_score, config.high_score)
        # metric -> rolling valid bucket means [(index, mean)] and the current deviating run
        self._history: dict[str, list[tuple[int, float]]] = {m: [] for m in config.metrics}
        self._streak: dict[str, list[tuple[int, int, float]]] = {m: [] for m in config.metrics}
        self._last_index: int | None = None

    # -- scoring ------------------------------------------------------------
    def advance(self, bucket: Bucket) -> list[MetricDetection]:
        if self._last_index is not None and bucket.index <= self._last_index:
            raise ValueError("buckets must arrive in strictly increasing index order")
        self._last_index = bucket.index
        return [MetricDetection(m, bucket.index, self._advance_metric(m, bucket))
                for m in self.config.metrics]

    def score(self, buckets: Sequence[Bucket]) -> list[MetricDetection]:
        out: list[MetricDetection] = []
        for bucket in buckets:
            out.extend(self.advance(bucket))
        return out

    def _advance_metric(self, metric: str, bucket: Bucket) -> Detection:
        cfg = self.config
        version = self.model_version
        history = self._history[metric]
        streak = self._streak[metric]
        view = bucket.metrics[metric]
        if not view.valid or view.mean is None:
            streak.clear()
            return _detection(bucket, bucket.start, "data_quality", "none", None, "data_quality",
                              {"issue": "low_coverage", "n_valid": view.n_valid}, version)
        if history and bucket.index - history[-1][0] > cfg.max_gap_buckets:
            history.clear()
            streak.clear()
        if len(history) < cfg.min_history_buckets:
            detection = _detection(
                bucket, bucket.start, "insufficient_data", "none", None, "none",
                {"history_count": len(history), "required_history": cfg.min_history_buckets},
                version)
            streak.clear()
            self._remember(history, bucket.index, view.mean)
            return detection

        values = [mean for _, mean in history]
        center = float(median(values))
        floor = max(self._floors[metric], cfg.min_scale_relative * abs(center))
        center, mad, scale = robust_center_scale(values, floor)
        residual = view.mean - center
        score = abs(residual) / scale
        direction = 1 if residual >= 0 else -1
        evidence = {
            "detector": DETECTOR_ID, "metric": metric,
            "observed": view.mean, "baseline_median": center, "baseline_mad": mad,
            "scale": scale, "residual": residual, "history_count": len(history),
            "n_valid": view.n_valid,
            "score_definition": "absolute residual / robust scale of bucket means; not a probability",
        }
        detection = self._flat_or_level(metric, bucket, view.max_unchanged_seconds, score,
                                        direction, evidence, streak, version)
        self._remember(history, bucket.index, view.mean)
        return detection

    def _flat_or_level(self, metric, bucket, unchanged, score, direction, evidence, streak, version):
        cfg = self.config
        if metric in cfg.flatline_metrics and unchanged >= cfg.flatline_seconds:
            streak.clear()
            return _detection(
                bucket, bucket.start, "anomaly", cfg.flatline_severity, unchanged / cfg.flatline_seconds,
                EVENT_FLATLINE,
                {**evidence, "unchanged_seconds": unchanged, "flatline_seconds": cfg.flatline_seconds,
                 "score_definition": "unchanged run length / flatline_seconds; not a probability"},
                version)
        flagged = score >= cfg.watch_score
        if not flagged:
            streak.clear()
            return _detection(bucket, bucket.start, "normal", "none", score, "none", evidence, version)
        continues = bool(streak) and streak[-1][0] == bucket.index - 1 and (
            not cfg.same_direction or streak[-1][1] == direction)
        if not continues:
            streak.clear()
        streak.append((bucket.index, direction, score))
        del streak[:-cfg.persist_buckets]
        if len(streak) < cfg.persist_buckets:
            return _detection(bucket, bucket.start, "normal", "none", score, "none",
                              {**evidence, "run_buckets": len(streak)}, version)
        run_score = min(item[2] for item in streak)
        first_index = streak[0][0]
        start = bucket.start - (bucket.index - first_index) * (bucket.end - bucket.start)
        return _detection(
            bucket, start, "anomaly", self._bands.classify(run_score), run_score, EVENT_BASELINE,
            {**evidence, "direction": "above" if direction > 0 else "below",
             "run_buckets": len(streak), "peak_score": max(item[2] for item in streak)},
            version)

    def _remember(self, history: list[tuple[int, float]], index: int, mean: float) -> None:
        history.append((index, mean))
        del history[:-self.config.lookback_buckets]

    # -- persistence --------------------------------------------------------
    def to_json(self) -> str:
        return json.dumps({
            "state_version": STATE_VERSION,
            "last_index": self._last_index,
            "history": {m: [list(item) for item in v] for m, v in self._history.items()},
            "streak": {m: [list(item) for item in v] for m, v in self._streak.items()},
        }, separators=(",", ":"), allow_nan=False)

    @classmethod
    def from_json(cls, text: str, config: DetectorConfig, cleaning: CleaningConfig) -> "BucketRobustZDetector":
        body = json.loads(text)
        if body.get("state_version") != STATE_VERSION:
            raise ValueError(f"unsupported detector state version: {body.get('state_version')!r}")
        detector = cls(config, cleaning)
        if set(body["history"]) != set(config.metrics):
            raise ValueError("stored detector state does not match the configured metrics")
        detector._last_index = body["last_index"]
        detector._history = {m: [(i, v) for i, v in items] for m, items in body["history"].items()}
        detector._streak = {m: [(i, d, s) for i, d, s in items] for m, items in body["streak"].items()}
        for items in detector._history.values():
            if len(items) > config.lookback_buckets:
                raise ValueError("stored history exceeds configured lookback")
        return detector


def make_detector(config: DetectorConfig, cleaning: CleaningConfig) -> Detector:
    if config.detector_id == DETECTOR_ID:
        return BucketRobustZDetector(config, cleaning)
    raise ConfigError(f"unknown detector_id {config.detector_id!r}")


def detections_hash(items: Sequence[MetricDetection]) -> str:
    """S4-1: a stable fingerprint of a detection list (no value is printed from it)."""
    digest = sha256()
    for item in items:
        d = item.detection
        digest.update(json.dumps(
            [item.metric, item.bucket_index, d.status, d.severity, d.score, d.event_type,
             d.window_start.isoformat(), d.window_end.isoformat(), d.model_version],
            separators=(",", ":")).encode("utf-8"))
    return digest.hexdigest()

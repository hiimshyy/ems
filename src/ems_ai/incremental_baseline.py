"""Bounded baseline state for finalized, ordered L2 buckets.

This is an inference building block, not a replacement for the batch watcher.
Late or revised buckets require replay because earlier detections may change.
The caller must persist state and cursor atomically before using this in a
long-running worker.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from math import isfinite
from typing import Any, Mapping, Sequence

from .anomaly import (
    BaselineConfig, Detection, Observation, _quality_detection,
    _score_valid_baseline, quality_issue,
)


STATE_VERSION = "baseline-state-v1"


class BaselineReplayRequired(RuntimeError):
    """A finalized bucket arrived at or before the persisted cursor."""


@dataclass(frozen=True)
class BaselineState:
    config_fingerprint: str
    width_microseconds: int
    last_timestamp: datetime | None
    history: tuple[Observation, ...]

    def to_jsonable(self) -> dict[str, Any]:
        return {
            "state_version": STATE_VERSION,
            "config_fingerprint": self.config_fingerprint,
            "width_microseconds": self.width_microseconds,
            "last_timestamp": _timestamp_text(self.last_timestamp),
            "history": [
                {"timestamp": _timestamp_text(item.timestamp), "value": item.value}
                for item in self.history
            ],
        }


def _width_microseconds(width: timedelta) -> int:
    if not isinstance(width, timedelta) or width <= timedelta(0):
        raise ValueError("bucket width must be a positive timedelta")
    return (width.days * 86400 + width.seconds) * 1_000_000 + width.microseconds


def _config_fingerprint(config: BaselineConfig) -> str:
    if not isinstance(config, BaselineConfig):
        raise TypeError("config must be BaselineConfig")
    body = {
        "version": config.version,
        "lookback": config.lookback,
        "min_history": config.min_history,
        "score_threshold": config.score_threshold,
        "min_scale": config.min_scale,
        "medium_at": config.severity.medium_at,
        "high_at": config.severity.high_at,
    }
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return sha256(canonical.encode("utf-8")).hexdigest()


def _timestamp_text(value: datetime | None) -> str | None:
    return value.isoformat().replace("+00:00", "Z") if value is not None else None


def _parse_timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("state timestamp must be a UTC string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("state timestamp is invalid") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError("state timestamp must be UTC")
    return parsed.astimezone(timezone.utc)


def initial_baseline_state(config: BaselineConfig, width: timedelta) -> BaselineState:
    return BaselineState(_config_fingerprint(config), _width_microseconds(width), None, ())


def restore_baseline_state(
    body: Mapping[str, Any], config: BaselineConfig, width: timedelta,
) -> BaselineState:
    """Validate persisted state against exact scoring settings before replay."""
    expected = initial_baseline_state(config, width)
    if not isinstance(body, Mapping) or body.get("state_version") != STATE_VERSION:
        raise ValueError("unsupported baseline state version")
    if (body.get("config_fingerprint") != expected.config_fingerprint
            or body.get("width_microseconds") != expected.width_microseconds):
        raise ValueError("baseline state does not match the effective configuration")
    last_value = body.get("last_timestamp")
    last = _parse_timestamp(last_value) if last_value is not None else None
    raw_history = body.get("history")
    if not isinstance(raw_history, list) or len(raw_history) > config.lookback:
        raise ValueError("baseline state history is invalid or exceeds lookback")
    history: list[Observation] = []
    for item in raw_history:
        if not isinstance(item, Mapping):
            raise ValueError("baseline state history item must be an object")
        timestamp = _parse_timestamp(item.get("timestamp"))
        value = item.get("value")
        if (isinstance(value, bool) or not isinstance(value, (int, float))
                or not isfinite(value)):
            raise ValueError("baseline state history value must be finite")
        if history and timestamp - history[-1].timestamp != width:
            raise ValueError("baseline state history must be contiguous")
        history.append(Observation(timestamp, float(value)))
    if history and last != history[-1].timestamp:
        raise ValueError("baseline state cursor differs from history end")
    if last is None and history:
        raise ValueError("baseline state has history without a cursor")
    return BaselineState(expected.config_fingerprint, expected.width_microseconds,
                         last, tuple(history))


def advance_baseline(
    state: BaselineState, group: Sequence[Observation],
    config: BaselineConfig, width: timedelta,
) -> tuple[BaselineState, Detection]:
    """Score one finalized bucket and return its next bounded state.

    `group` may contain duplicate observations of the same bucket. A finalized
    bucket at or before the cursor cannot be merged safely and requires replay.
    Quality problems and time gaps reset the causal history, as in engine batch
    orchestration. No state is persisted by this function.
    """
    expected = initial_baseline_state(config, width)
    if (state.config_fingerprint != expected.config_fingerprint
            or state.width_microseconds != expected.width_microseconds):
        raise ValueError("baseline state does not match the effective configuration")
    if not group or any(not isinstance(item, Observation) for item in group):
        raise ValueError("group must contain Observation values")
    timestamp = group[0].timestamp
    if (not isinstance(timestamp, datetime) or timestamp.tzinfo is None
            or timestamp.utcoffset() != timedelta(0)):
        raise ValueError("finalized bucket timestamp must be UTC")
    if any(item.timestamp != timestamp for item in group):
        raise ValueError("group must contain one finalized bucket timestamp")
    if state.last_timestamp is not None and timestamp <= state.last_timestamp:
        raise BaselineReplayRequired("bucket is at or before the baseline cursor")
    history = state.history
    if state.last_timestamp is not None and timestamp - state.last_timestamp != width:
        history = ()
    issue = quality_issue(group)
    if issue is not None:
        detection = _quality_detection(timestamp, group, issue, config.version)
        return BaselineState(expected.config_fingerprint, expected.width_microseconds,
                             timestamp, ()), detection
    current = group[0]
    detection = _score_valid_baseline(current, history, config)
    next_history = (*history, current)[-config.lookback:]
    return BaselineState(expected.config_fingerprint, expected.width_microseconds,
                         timestamp, next_history), detection

"""Incremental (streaming) baseline scoring for the Tram Tong Dien flow.

Why not ``incremental_baseline.py``: that module scores finalized L2 buckets
spaced by an exact ``width`` and resets history whenever two buckets are not
exactly one width apart. The tram-tong flow is high-rate and irregular
(~1.8 s live, ~4 ms backlog bursts), so every reading would reset — unusable.

Instead this keeps a small per-metric state and reuses the batch scoring
primitives from ``anomaly.py`` directly, so incremental output matches a batch
``detect_baseline_residuals`` run reading-for-reading. History holds only
earlier valid observations, exactly as the batch path does. A time gap longer
than ``GAP_RESET_SECONDS`` clears history, mirroring the batch ``split_on_gaps``.
Timestamps must increase strictly. Batch scoring sorts readings and reports
equal timestamps as one ``duplicate_timestamp`` data_quality result, which one
reading at a time cannot reproduce. Both routes therefore share one rule: the
cleaning stage keeps the first reading and drops every later reading whose
timestamp is not later (reason ``duplicate_timestamp``, counted and reported),
and ``advance`` answers such a reading with the same ``duplicate_timestamp``
data_quality detection and leaves the state unchanged. Every reader in this
repository applies that rule, the event pipeline and the v0 runner (``read_all``)
alike. Only a caller that hands ``analyze_metric`` a series with repeated times
directly, bypassing those readers, still gets the older grouping of twins into one
result; that path is not used by any runner.

State serializes to JSON (stdlib) so a worker can persist and resume between
polls. Threshold metrics (frequency, voltage) are stateless per reading and are
not handled here — call ``detect_thresholds`` for those as the batch path does.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
import json

from .anomaly import (
    BaselineConfig,
    Detection,
    Observation,
    _quality_detection,
    _score_valid_baseline,
    quality_issue,
)
from .cleaning import REASON_DUPLICATE_TS
from .tramtong_anomaly import GAP_RESET_SECONDS


STATE_VERSION = "tramtong-incremental-v1"


@dataclass
class IncrementalBaseline:
    """Per-metric rolling state that scores one reading at a time.

    ``history`` contains only earlier valid observations, newest last, capped at
    ``config.lookback``. ``last_timestamp`` is the most recent reading seen
    (valid or not), used for gap detection.
    """

    config: BaselineConfig
    gap_seconds: float = GAP_RESET_SECONDS
    history: list[Observation] = field(default_factory=list)
    last_timestamp: datetime | None = None

    def advance(self, observation: Observation) -> Detection:
        """Score one reading against prior valid history; return its Detection.

        Mirrors the batch per-reading path: a time gap clears history, a quality
        issue yields a data_quality detection without entering history, and a
        valid reading is scored then appended. A timestamp at or before the last
        one yields a ``duplicate_timestamp`` data_quality detection and leaves the
        state unchanged.
        """
        timestamp = observation.timestamp
        if self.last_timestamp is not None and timestamp <= self.last_timestamp:
            return _quality_detection(timestamp, [observation], REASON_DUPLICATE_TS,
                                      self.config.version)
        if (self.last_timestamp is not None
                and (timestamp - self.last_timestamp).total_seconds() > self.gap_seconds):
            self.history = []
        self.last_timestamp = timestamp

        group = [observation]
        issue = quality_issue(group)
        if issue is not None:
            return _quality_detection(timestamp, group, issue, self.config.version)

        prior = self.history[-self.config.lookback:]
        detection = _score_valid_baseline(observation, prior, self.config)
        self.history.append(observation)
        if len(self.history) > self.config.lookback:
            self.history = self.history[-self.config.lookback:]
        return detection

    def to_json(self) -> str:
        return json.dumps({
            "state_version": STATE_VERSION,
            "last_timestamp": _ts_text(self.last_timestamp),
            "history": [
                {"timestamp": _ts_text(o.timestamp), "value": o.value}
                for o in self.history
            ],
        }, separators=(",", ":"))

    @classmethod
    def from_json(cls, text: str, config: BaselineConfig, gap_seconds: float = GAP_RESET_SECONDS) -> "IncrementalBaseline":
        body = json.loads(text)
        if body.get("state_version") != STATE_VERSION:
            raise ValueError(f"unsupported incremental state version: {body.get('state_version')!r}")
        last = _parse_ts(body["last_timestamp"]) if body.get("last_timestamp") else None
        history = [
            Observation(timestamp=_parse_ts(item["timestamp"]), value=item["value"])
            for item in body.get("history", [])
        ]
        if len(history) > config.lookback:
            raise ValueError("stored history exceeds configured lookback")
        return cls(config=config, gap_seconds=gap_seconds, history=history, last_timestamp=last)


def _ts_text(value: datetime | None) -> str | None:
    return value.isoformat().replace("+00:00", "Z") if value is not None else None


def _parse_ts(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))

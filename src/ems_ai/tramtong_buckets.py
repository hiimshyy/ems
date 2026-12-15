"""Fixed-width UTC buckets (S3) from cleaned Tram Tong rows.

The builder is a streaming state machine: rows go in one at a time, and a
bucket is emitted when a row of a later bucket arrives (or at ``flush``). State
serializes to JSON, so a worker may stop and resume between rows and still
produce exactly the buckets a single pass would. The batch helper is the same
code run over the whole file.

Per metric a bucket keeps the count of valid readings, their mean, minimum and
maximum. A metric is ``valid`` in a bucket only when its valid readings reach
``min_bucket_coverage`` of ``reference_rows_per_bucket``; a bucket that does
not reach it is never given to a detector. Cumulative energy counters become
per-bucket deltas by summing the checked steps between consecutive valid
readings (R8); one invalid step makes that bucket's delta ``None``.

Values live in the in-memory buckets only. Nothing here prints them.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
from typing import Iterable, Iterator, Mapping, Sequence

from .cleaning import (
    FLAG_BACKLOG,
    FLAG_FULL_FRAME,
    FLAG_PHASE_SKEW,
    FLAG_UNTRUSTED,
    CleanedRow,
    REASON_COUNTER_JUMP,
    REASON_LOW_COVERAGE,
    CleaningStats,
    DqSpan,
    counter_step,
)
from .pipeline_config import BucketConfig, CleaningConfig


STATE_VERSION = "tramtong-buckets-v2"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class MetricBucket:
    n_valid: int
    mean: float | None
    minimum: float | None
    maximum: float | None
    valid: bool
    max_unchanged_seconds: float = 0.0


@dataclass(frozen=True)
class Bucket:
    index: int
    start: datetime
    end: datetime
    n_rows: int
    metrics: Mapping[str, MetricBucket]
    energy_delta: Mapping[str, float | None]
    energy_reason: Mapping[str, str | None]
    has_full_frame: bool
    has_backlog: bool
    has_untrusted: bool
    phase_sum_skew_rows: int
    first_ts: datetime
    last_ts: datetime
    complete: bool  # False only for the bucket still filling when the input ended

    @property
    def any_valid(self) -> bool:
        return any(m.valid for m in self.metrics.values())


def bucket_index(ts: datetime, bucket_seconds: int) -> int:
    return int((ts - EPOCH).total_seconds() // bucket_seconds)


def _iso(ts: datetime | None) -> str | None:
    return ts.isoformat() if ts is not None else None


def _ts(text: str | None) -> datetime | None:
    return datetime.fromisoformat(text) if text is not None else None


class BucketBuilder:
    """Aggregate cleaned rows (strictly increasing timestamps) into buckets."""

    def __init__(self, config: BucketConfig, cleaning: CleaningConfig) -> None:
        self.config = config
        self.cleaning = cleaning
        self._open: dict | None = None
        self._last_index: int | None = None
        # last valid counter reading: name -> (timestamp, value)
        self._counter_prev: dict[str, tuple[datetime, float]] = {}
        # counter name -> timestamp of the reading where its value last changed
        self._counter_changed: dict[str, datetime] = {}
        # metric -> [value, run start, last valid timestamp] of the current unchanged run
        self._runs: dict[str, list] = {}

    # -- accumulation -------------------------------------------------------
    def _new_open(self, index: int, ts: datetime) -> dict:
        return {
            "index": index,
            "n_rows": 0,
            "acc": {m: [0, 0.0, None, None, 0.0] for m in self.config.metrics},  # n, sum, min, max, unchanged s
            "flags": {"full": False, "backlog": False, "untrusted": False, "skew": 0},
            "energy": {c: {"sum": 0.0, "steps": 0, "reason": None} for c in self.config.energy_counters},
            "first_ts": ts,
            "last_ts": ts,
        }

    def add(self, row: CleanedRow) -> list[Bucket]:
        """Add one cleaned row; return the buckets it closed (zero or one)."""
        index = bucket_index(row.timestamp, self.config.bucket_seconds)
        if self._last_index is not None and index < self._last_index:
            raise ValueError("rows must arrive in increasing time order")
        closed: list[Bucket] = []
        if self._open is not None and index != self._open["index"]:
            closed.append(self._close(complete=True))
        if self._open is None:
            self._open = self._new_open(index, row.timestamp)
        self._last_index = index
        state = self._open
        state["n_rows"] += 1
        state["last_ts"] = row.timestamp
        for metric in self.config.metrics:
            cleaned = row.values.get(metric)
            if cleaned is None or cleaned.observation.quality != "valid":
                continue
            value = cleaned.observation.value
            assert value is not None
            slot = state["acc"][metric]
            slot[0] += 1
            slot[1] += value
            slot[2] = value if slot[2] is None or value < slot[2] else slot[2]
            slot[3] = value if slot[3] is None or value > slot[3] else slot[3]
            slot[4] = max(slot[4], self._unchanged_seconds(metric, value, row.timestamp))
        if row.flags & FLAG_FULL_FRAME:
            state["flags"]["full"] = True
        if row.flags & FLAG_BACKLOG:
            state["flags"]["backlog"] = True
        if row.flags & FLAG_UNTRUSTED:
            state["flags"]["untrusted"] = True
        if row.flags & FLAG_PHASE_SKEW:
            state["flags"]["skew"] += 1
        for counter in self.config.energy_counters:
            self._advance_counter(state, counter, row)
        return closed

    def _unchanged_seconds(self, metric: str, value: float, ts: datetime) -> float:
        """Length of the run of identical valid readings that ends at this one.

        A silence longer than ``gap_seconds`` starts a new run: the register may
        have changed unseen. Invalid or untrusted readings neither extend nor
        break a run.
        """
        run = self._runs.get(metric)
        if run is not None and run[0] == value and (ts - run[2]).total_seconds() <= self.cleaning.gap_seconds:
            run[2] = ts
            return (ts - run[1]).total_seconds()
        self._runs[metric] = [value, ts, ts]
        return 0.0

    def _advance_counter(self, state: dict, counter: str, row: CleanedRow) -> None:
        cleaned = row.values.get(counter)
        if cleaned is None or cleaned.observation.quality != "valid":
            return  # no reading: the next valid one steps from the last valid one
        value = cleaned.observation.value
        assert value is not None
        previous = self._counter_prev.get(counter)
        if previous is not None:
            seconds = (row.timestamp - previous[0]).total_seconds()
            since_change = (row.timestamp - self._counter_changed[counter]).total_seconds()
            delta, reason = counter_step(
                previous[1], value, seconds, self.cleaning,
                since_change_seconds=since_change, min_window_seconds=self.config.bucket_seconds)
            entry = state["energy"][counter]
            if delta is None:
                entry["reason"] = entry["reason"] or reason
            else:
                entry["sum"] += delta
                entry["steps"] += 1
        if previous is None or value != previous[1]:
            self._counter_changed[counter] = row.timestamp
        self._counter_prev[counter] = (row.timestamp, value)

    # -- closing ------------------------------------------------------------
    def _close(self, *, complete: bool) -> Bucket:
        state = self._open
        assert state is not None
        self._open = None
        width = timedelta(seconds=self.config.bucket_seconds)
        start = EPOCH + state["index"] * width
        metrics: dict[str, MetricBucket] = {}
        reference = self.config.reference_rows_per_bucket
        for metric, (count, total, low, high, unchanged) in state["acc"].items():
            enough = count / reference >= self.config.min_bucket_coverage
            metrics[metric] = MetricBucket(
                n_valid=count,
                mean=(total / count) if count else None,
                minimum=low, maximum=high,
                valid=enough,
                max_unchanged_seconds=unchanged,
            )
        deltas: dict[str, float | None] = {}
        reasons: dict[str, str | None] = {}
        for counter, entry in state["energy"].items():
            if entry["reason"] is not None:
                deltas[counter], reasons[counter] = None, entry["reason"]
            elif entry["steps"] == 0:
                deltas[counter], reasons[counter] = None, None
            else:
                deltas[counter], reasons[counter] = entry["sum"], None
        return Bucket(
            index=state["index"], start=start, end=start + width, n_rows=state["n_rows"],
            metrics=metrics, energy_delta=deltas, energy_reason=reasons,
            has_full_frame=state["flags"]["full"], has_backlog=state["flags"]["backlog"],
            has_untrusted=state["flags"]["untrusted"], phase_sum_skew_rows=state["flags"]["skew"],
            first_ts=state["first_ts"], last_ts=state["last_ts"], complete=complete,
        )

    def flush(self) -> list[Bucket]:
        """Close the bucket still filling (marked ``complete=False``)."""
        return [self._close(complete=False)] if self._open is not None else []

    # -- persistence --------------------------------------------------------
    def to_json(self) -> str:
        state = None
        if self._open is not None:
            state = {**self._open, "first_ts": _iso(self._open["first_ts"]),
                     "last_ts": _iso(self._open["last_ts"])}
        return json.dumps({
            "state_version": STATE_VERSION,
            "last_index": self._last_index,
            "open": state,
            "counter_prev": {k: [_iso(v[0]), v[1]] for k, v in self._counter_prev.items()},
            "counter_changed": {k: _iso(v) for k, v in self._counter_changed.items()},
            "runs": {k: [v[0], _iso(v[1]), _iso(v[2])] for k, v in self._runs.items()},
        }, separators=(",", ":"), allow_nan=False)

    @classmethod
    def from_json(cls, text: str, config: BucketConfig, cleaning: CleaningConfig) -> "BucketBuilder":
        body = json.loads(text)
        if body.get("state_version") != STATE_VERSION:
            raise ValueError(f"unsupported bucket state version: {body.get('state_version')!r}")
        builder = cls(config, cleaning)
        builder._last_index = body["last_index"]
        if body["open"] is not None:
            state = dict(body["open"])
            state["first_ts"] = _ts(state["first_ts"])
            state["last_ts"] = _ts(state["last_ts"])
            if set(state["acc"]) != set(config.metrics):
                raise ValueError("stored bucket state does not match the configured metrics")
            builder._open = state
        builder._counter_prev = {k: (_ts(v[0]), v[1]) for k, v in body["counter_prev"].items()}  # type: ignore[misc]
        builder._counter_changed = {k: _ts(v) for k, v in body["counter_changed"].items()}  # type: ignore[misc]
        if set(builder._counter_changed) != set(builder._counter_prev):
            raise ValueError("stored bucket state has counters without a change time")
        builder._runs = {k: [v[0], _ts(v[1]), _ts(v[2])] for k, v in body["runs"].items()}
        return builder


def build_buckets(rows: Iterable[CleanedRow], config: BucketConfig,
                  cleaning: CleaningConfig) -> Iterator[Bucket]:
    """Batch route: one builder over every row, final partial bucket included."""
    builder = BucketBuilder(config, cleaning)
    for row in rows:
        yield from builder.add(row)
    yield from builder.flush()


def metric_series(buckets: Sequence[Bucket], metric: str) -> list[tuple[Bucket, MetricBucket]]:
    return [(b, b.metrics[metric]) for b in buckets]


def dq_low_coverage_spans(buckets: Sequence[Bucket], stats: CleaningStats) -> None:
    """Append one ``low_coverage`` span per bucket where no configured metric is valid."""
    for bucket in buckets:
        if bucket.n_rows and not bucket.any_valid:
            stats.spans.append(DqSpan(REASON_LOW_COVERAGE, bucket.start, bucket.end, bucket.n_rows))


def dq_counter_spans(buckets: Sequence[Bucket], stats: CleaningStats) -> None:
    """Append one ``counter_jump`` span per bucket whose energy delta was rejected (R8)."""
    for bucket in buckets:
        if any(reason == REASON_COUNTER_JUMP for reason in bucket.energy_reason.values()):
            stats.spans.append(DqSpan(REASON_COUNTER_JUMP, bucket.start, bucket.end, bucket.n_rows))
"""Shared cleaning stage (S2) for the Tram Tong event pipeline.

One module decides, for every reading, whether it may be scored and why not.
The CSV runner and the L1 adapter both call it, so the same reading gets the
same quality and the same reason code whichever route it took.

Reason codes (one vocabulary, also used by the ``ems-dq-event-v1`` types):

  missing_value        R1  empty value, no word
  non_finite           R1  decoded to NaN/inf
  after_gap            R2  trust is not ``ok`` (possible stale word after a loss)
  stale_words          R2  L1 provenance ``stale``/``carried`` after a loss
  backlog_replay       R3  broker queue replay: timestamp is delivery time
  gap                  R4  silence longer than ``gap_seconds`` (resets history)
  pf_low_load          R5  power factor below the load floor
  duplicate_timestamp  R6  timestamp repeated or earlier than the last kept row
  rejected_frame       R7  frame rejected by the gateway mapper
  counter_jump         R8  energy counter step invalid
  phase_sum_skew       R9  context tag only; the reading is still scored
  frozen_register      R10 register that never changes; refused as a detector input

Nothing here prints or stores a measured value. Rows that are not scored keep
their reason; the first reason that applies wins: missing, pf_low_load,
backlog_replay, then the source's own estimate (after_gap/stale_words).
"""
from __future__ import annotations

import collections
import csv
from dataclasses import dataclass, field
from datetime import datetime
from math import isfinite
from typing import Iterable, Iterator, Mapping, Sequence

from .anomaly import Observation, Quality
from .pipeline_config import CleaningConfig, ConfigError


REASON_MISSING = "missing_value"
REASON_NON_FINITE = "non_finite"
REASON_AFTER_GAP = "after_gap"
REASON_STALE_WORDS = "stale_words"
REASON_BACKLOG = "backlog_replay"
REASON_GAP = "gap"
REASON_PF_LOW_LOAD = "pf_low_load"
REASON_DUPLICATE_TS = "duplicate_timestamp"
REASON_REJECTED_FRAME = "rejected_frame"
REASON_COUNTER_JUMP = "counter_jump"
REASON_LOW_COVERAGE = "low_coverage"
TAG_PHASE_SUM_SKEW = "phase_sum_skew"
REASON_FROZEN = "frozen_register"

DELIVERY_LIVE = "live"
DELIVERY_BACKLOG = "backlog_suspected"

PF_METRIC = "total_power_factor"
PF_GATE_ON = "average_current_a"
P_TOTAL = "total_active_power_kw"
P_PHASES = ("active_power_phase_a_kw", "active_power_phase_b_kw", "active_power_phase_c_kw")
IMPORT_COUNTER = "active_energy_import_kwh"
EXPORT_COUNTER = "active_energy_export_kwh"

# Row context bits kept for the false-alarm tags (T1..T7).
FLAG_BACKLOG = 1
FLAG_UNTRUSTED = 2
FLAG_FULL_FRAME = 4
FLAG_PHASE_SKEW = 8
FLAG_GAP_BEFORE = 16
FLAG_DUPLICATE_DROPPED = 32


@dataclass(frozen=True)
class CleanedValue:
    observation: Observation
    reason: str | None


@dataclass(frozen=True)
class CleanedRow:
    timestamp: datetime
    values: Mapping[str, CleanedValue]
    flags: int
    delivery: str | None
    frame_type: str | None


@dataclass(frozen=True)
class DqSpan:
    """One run of rows (or one silence) that the cleaning stage did not score."""

    type: str
    window_start: datetime
    window_end: datetime
    rows_affected: int


@dataclass
class CleaningStats:
    """Counts only: the cleaning stage keeps no measured value."""

    rows_read: int = 0
    rows_kept: int = 0
    rows_dropped: collections.Counter = field(default_factory=collections.Counter)
    metric_reasons: dict[str, collections.Counter] = field(default_factory=dict)
    row_reasons: collections.Counter = field(default_factory=collections.Counter)
    context: collections.Counter = field(default_factory=collections.Counter)
    flagged: list[tuple[datetime, int]] = field(default_factory=list)
    spans: list[DqSpan] = field(default_factory=list)
    gaps: int = 0
    _open: tuple[str, datetime, datetime, int] | None = None

    def _close(self) -> None:
        if self._open is not None:
            kind, start, end, rows = self._open
            self.spans.append(DqSpan(kind, start, end, rows))
            self._open = None

    def note_row(self, ts: datetime, row_reason: str | None) -> None:
        """Merge consecutive rows with the same row-level reason into one span."""
        if row_reason is None:
            self._close()
            return
        self.row_reasons[row_reason] += 1
        if self._open is not None and self._open[0] == row_reason:
            kind, start, _, rows = self._open
            self._open = (kind, start, ts, rows + 1)
            return
        self._close()
        self._open = (row_reason, ts, ts, 1)

    def finish(self) -> None:
        self._close()

    def reconciliation(self, scored_or_flagged: Mapping[str, int]) -> dict[str, int]:
        """S2-1: rows read = rows kept + rows dropped; each metric covers every kept row."""
        dropped = sum(self.rows_dropped.values())
        report = {"rows_read": self.rows_read, "rows_kept": self.rows_kept, "rows_dropped": dropped}
        if self.rows_read != self.rows_kept + dropped:
            raise ValueError("cleaning lost rows: read != kept + dropped")
        for metric, count in scored_or_flagged.items():
            if count != self.rows_kept:
                raise ValueError(f"{metric}: {count} detections for {self.rows_kept} kept rows")
        return report


def check_detector_metrics(metrics: Iterable[str], cfg: CleaningConfig) -> None:
    """R10: a register known to stay constant must not be configured for detection."""
    frozen = sorted(set(metrics) & set(cfg.frozen_metrics))
    if frozen:
        raise ConfigError(f"metrics are declared frozen_register and cannot be scored: {frozen}")


def classify_value(
    metric: str,
    value: float | None,
    *,
    ts: datetime,
    source_quality: Quality,
    source_reason: str | None,
    replayed: bool,
    current_a: float | None,
    cfg: CleaningConfig,
) -> CleanedValue:
    """Decide quality and reason of one reading (R1, R2, R3, R5)."""
    if value is None or source_quality in ("missing", "invalid"):
        quality: Quality = "invalid" if source_quality == "invalid" else "missing"
        reason = source_reason or (REASON_NON_FINITE if quality == "invalid" else REASON_MISSING)
        return CleanedValue(Observation(ts, None, quality), reason)
    if metric == PF_METRIC and (current_a is None or current_a < cfg.pf_min_current_a):
        return CleanedValue(Observation(ts, None, "missing"), REASON_PF_LOW_LOAD)
    if replayed and cfg.exclude_backlog:
        return CleanedValue(Observation(ts, value, "estimated"), REASON_BACKLOG)
    if source_quality == "estimated":
        return CleanedValue(Observation(ts, value, "estimated"), source_reason or REASON_AFTER_GAP)
    return CleanedValue(Observation(ts, value, source_quality), None)


def phase_sum_skewed(total: float | None, phases: Sequence[float | None],
                     cfg: CleaningConfig) -> bool:
    """R9: |P_total - sum(P_phase)| above the tolerance. Context tag, never a filter."""
    if total is None or any(p is None for p in phases):
        return False
    summed = sum(p for p in phases if p is not None)
    scale = max(abs(total), abs(summed))
    if scale < cfg.phase_sum_min_kw:
        return False
    return abs(total - summed) > cfg.phase_sum_tolerance * scale


def counter_step(previous: float | None, current: float | None, seconds: float,
                 cfg: CleaningConfig, *, since_change_seconds: float,
                 min_window_seconds: float) -> tuple[float | None, str | None]:
    """R8: energy counter delta between two readings, or why it is invalid.

    Invalid when the counter went backwards, when the readings lie farther
    apart than ``gap_seconds`` (energy during a silence cannot be attributed),
    or when the step exceeds what ``counter_max_power_kw`` allows.

    The ceiling is not judged over the pair of readings (``seconds``, at most
    ``gap_seconds``). The counter moves in coarse steps and holds its value
    between them, so a step is the energy of the whole time since the counter
    last changed (``since_change_seconds``), and at least ``min_window_seconds``
    (the bucket width) so that one rounding step seen a few seconds after the
    previous one is not read as a power spike. The longest of the three is used.
    A missing reading gives no delta and no reason (it is a data_quality case).
    """
    if previous is None or current is None:
        return None, None
    if seconds <= 0 or seconds > cfg.gap_seconds:
        return None, REASON_COUNTER_JUMP
    delta = current - previous
    window = max(seconds, since_change_seconds, min_window_seconds)
    if delta < 0 or delta > cfg.counter_max_power_kw * window / 3600.0:
        return None, REASON_COUNTER_JUMP
    return delta, None


def _parse_ts(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def _to_value(raw: str | None) -> float | None:
    try:
        value = float(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return value if isfinite(value) else None


def _positive_int(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


def iter_clean_csv(
    path: str,
    metrics: Sequence[str],
    cfg: CleaningConfig,
    stats: CleaningStats,
    *,
    max_rows: int,
    strict_order: bool,
) -> Iterator[CleanedRow]:
    """Stream cleaned rows of a (trust-annotated or plain) Tram Tong CSV.

    ``strict_order`` drops rows whose timestamp is not later than the last kept
    row (R6, ``duplicate_timestamp``): the first one stays, the rest are counted
    and reported, never silently selected. The legacy v0 runner passes False
    and keeps its sort-and-group behaviour. More than ``max_rows`` data rows
    stops with an error.
    """
    _positive_int(max_rows, "max_rows")
    metrics = list(metrics)
    for metric in metrics:
        stats.metric_reasons.setdefault(metric, collections.Counter())
    with open(path, encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        fields = reader.fieldnames or []
        missing_cols = [m for m in metrics if m not in fields]
        if missing_cols:
            raise KeyError(f"metrics not in CSV columns: {missing_cols}")
        has_delivery = "delivery" in fields
        has_trust = "trust" in fields
        skew_columns = (P_TOTAL, *P_PHASES)
        can_skew = all(name in fields for name in skew_columns)
        last_ts: datetime | None = None
        for count, row in enumerate(reader, start=1):
            if count > max_rows:
                raise ValueError(f"CSV holds more than max_rows={max_rows} data rows")
            stats.rows_read += 1
            ts = _parse_ts(row["timestamp"])
            if strict_order and last_ts is not None and ts <= last_ts:
                stats.rows_dropped[REASON_DUPLICATE_TS] += 1
                stats.flagged.append((ts, FLAG_DUPLICATE_DROPPED))
                stats.note_row(ts, REASON_DUPLICATE_TS)
                continue
            delivery = row.get("delivery") if has_delivery else None
            frame_type = row.get("frame_type") if has_delivery else None
            if has_delivery:
                stats.context[f"delivery={delivery}"] += 1
                stats.context[f"frame={frame_type}"] += 1
            replayed = has_delivery and delivery == DELIVERY_BACKLOG
            untrusted = has_trust and row.get("trust") != "ok"
            current = _to_value(row.get(PF_GATE_ON)) if PF_GATE_ON in fields else None
            flags = 0
            if replayed:
                flags |= FLAG_BACKLOG
            if untrusted:
                flags |= FLAG_UNTRUSTED
            if has_delivery and frame_type == "full":
                flags |= FLAG_FULL_FRAME
            if can_skew and phase_sum_skewed(
                    _to_value(row.get(P_TOTAL)), [_to_value(row.get(n)) for n in P_PHASES], cfg):
                flags |= FLAG_PHASE_SKEW
            if last_ts is not None and (ts - last_ts).total_seconds() > cfg.gap_seconds:
                flags |= FLAG_GAP_BEFORE
                stats.gaps += 1
                stats.spans.append(DqSpan(REASON_GAP, last_ts, ts, 0))
            values: dict[str, CleanedValue] = {}
            for metric in metrics:
                cleaned = classify_value(
                    metric, _to_value(row.get(metric)), ts=ts,
                    source_quality="estimated" if untrusted else "valid",
                    source_reason=REASON_AFTER_GAP if untrusted else None,
                    replayed=replayed, current_a=current, cfg=cfg,
                )
                values[metric] = cleaned
                if cleaned.reason is not None:
                    stats.metric_reasons[metric][cleaned.reason] += 1
            row_reason = (REASON_BACKLOG if replayed and cfg.exclude_backlog
                          else REASON_AFTER_GAP if untrusted else None)
            stats.note_row(ts, row_reason)
            if flags:
                stats.flagged.append((ts, flags))
            stats.rows_kept += 1
            last_ts = ts
            yield CleanedRow(ts, values, flags, delivery, frame_type)
    stats.finish()


def clean_csv(
    path: str,
    metrics: Sequence[str],
    cfg: CleaningConfig,
    *,
    max_rows: int,
    strict_order: bool = True,
) -> tuple[dict[str, list[Observation]], CleaningStats]:
    """Collect the cleaned series per metric (small inputs, tests, v0 runner)."""
    stats = CleaningStats()
    series: dict[str, list[Observation]] = {m: [] for m in metrics}
    for row in iter_clean_csv(path, metrics, cfg, stats, max_rows=max_rows,
                              strict_order=strict_order):
        for metric in metrics:
            series[metric].append(row.values[metric].observation)
    return series, stats

"""Bridge decoded L1 register-frame snapshots to the anomaly Observation inputs.

This is the missing link between the existing MQTT decode path
(`decode_worker` -> `tram_tong_map`, which produces one L1 body per gateway
frame) and the detectors in `anomaly.py`. The CSV flow analyzed earlier is an
export of exactly these snapshots, so this adapter lets the detectors run
straight off decoded L1 without the CSV round-trip.

Each L1 snapshot body carries, per metric, a ``value`` (decimal text or None)
and a ``words`` provenance tag. Provenance drives quality more precisely than
the CSV path could:

  in_message / carried + value   -> valid     (fresh or refreshed word)
  stale                          -> estimated (held word, may be out of date)
  missing_word                   -> missing   (never seen)
  issue: non_finite_float        -> invalid   (decoded to NaN/inf)

``tram_tong_map`` marks held words ``stale`` only once a full frame has
anchored the cache. In a snapshot whose ``status`` is ``no_full_frame_yet``
and which has a ``suspected_loss``, held words stay ``carried`` although they
may be out of date, so there ``carried`` maps to ``estimated`` too.

Pass only accepted register-frame bodies. A rejected L1 record (gateway status
frame, unmapped address, decode error) carries neither ``parameters`` nor
``received_at``. A rejection that suggests a data loss reaches the following
accepted snapshots as ``snapshot.suspected_loss`` and ``stale`` words instead.
Power-factor load-gating (PF_GATE_ON < PF_MIN_CURRENT_A) is applied here too,
matching the CSV path.
"""
from __future__ import annotations

import collections
from datetime import datetime
from typing import Iterable, Iterator, Mapping, Sequence

from .anomaly import Observation, Quality
from .cleaning import (
    DELIVERY_BACKLOG,
    DELIVERY_LIVE,
    FLAG_BACKLOG,
    FLAG_DUPLICATE_DROPPED,
    FLAG_FULL_FRAME,
    FLAG_GAP_BEFORE,
    FLAG_PHASE_SKEW,
    FLAG_UNTRUSTED,
    P_PHASES,
    P_TOTAL,
    PF_GATE_ON,
    REASON_AFTER_GAP,
    REASON_DUPLICATE_TS,
    REASON_GAP,
    REASON_BACKLOG,
    REASON_REJECTED_FRAME,
    CleanedRow,
    CleanedValue,
    CleaningStats,
    DqSpan,
    classify_value,
    phase_sum_skewed,
)
from .pipeline_config import CleaningConfig
from .tramtong_anomaly import V0_CLEANING

# Same rule as scripts/export_tram_tong_csv.py: 10-second windows anchored at the
# first L0 record; a window holding more than the declared count is a replay.
BACKLOG_WINDOW_SECONDS = 10


# L1 snapshot provenance tags (from tram_tong_map) -> anomaly quality flags.
_PROVENANCE_QUALITY: dict[str, Quality] = {
    "in_message": "valid",
    "carried": "valid",
    "stale": "estimated",
    "missing_word": "missing",
}


def _parse_received_at(body: Mapping[str, object]) -> datetime:
    text = body.get("received_at")
    if not isinstance(text, str):
        raise ValueError("L1 body missing received_at timestamp")
    ts = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if ts.tzinfo is None:
        raise ValueError("L1 received_at must carry a timezone")
    return ts


def _source(entry: Mapping[str, object] | None, carried_untrusted: bool
            ) -> tuple[float | None, Quality, str | None]:
    """Value, source quality and reason of one L1 parameter entry (before gating)."""
    if entry is None:
        return None, "missing", None
    if entry.get("issue") == "non_finite_float":
        return None, "invalid", None
    quality = _PROVENANCE_QUALITY.get(entry.get("words"), "invalid")
    if carried_untrusted and entry.get("words") == "carried":
        quality = "estimated"
    raw = entry.get("value")
    if quality == "missing" or raw is None:
        return None, "missing", None
    try:
        value = float(raw)  # L1 stores decimal text
    except (TypeError, ValueError):
        return None, "invalid", None
    return value, quality, (REASON_AFTER_GAP if quality == "estimated" else None)


def classify_snapshot(
    body: Mapping[str, object], metrics: Iterable[str], cfg: CleaningConfig | None = None
) -> tuple[dict[str, CleanedValue], int]:
    """Quality and reason of each requested metric of one accepted L1 body, plus row flags.

    Provenance drives the source quality: ``in_message``/``carried`` valid,
    ``stale`` estimated, ``missing_word`` missing, ``non_finite_float`` invalid.
    ``tram_tong_map`` marks held words ``stale`` only once a full frame has
    anchored the cache, so in a snapshot with status ``no_full_frame_yet`` and
    a ``suspected_loss`` ``carried`` words are estimated too. The shared
    cleaning rules then apply (power factor load gate, backlog replay).
    A body without ``parameters`` yields ``missing`` for every metric.
    """
    cfg = V0_CLEANING if cfg is None else cfg
    ts = _parse_received_at(body)
    metrics = list(metrics)
    parameters = body.get("parameters")
    if not isinstance(parameters, Mapping):
        return {m: CleanedValue(Observation(ts, None, "missing"), "missing_value") for m in metrics}, 0

    snapshot = body.get("snapshot")
    carried_untrusted = (isinstance(snapshot, Mapping)
                         and snapshot.get("status") == "no_full_frame_yet"
                         and snapshot.get("suspected_loss") is not None)
    replayed = body.get("delivery") == DELIVERY_BACKLOG
    current, _, _ = _source(parameters.get(PF_GATE_ON), False) if PF_GATE_ON in parameters else (None, "missing", None)
    result: dict[str, CleanedValue] = {}
    estimated = False
    for metric in metrics:
        value, quality, reason = _source(parameters.get(metric), carried_untrusted)
        cleaned = classify_value(metric, value, ts=ts, source_quality=quality,
                                 source_reason=reason, replayed=replayed,
                                 current_a=current, cfg=cfg)
        estimated = estimated or cleaned.observation.quality == "estimated"
        result[metric] = cleaned
    flags = 0
    if replayed:
        flags |= FLAG_BACKLOG
    if estimated and not replayed:
        flags |= FLAG_UNTRUSTED
    if isinstance(snapshot, Mapping) and snapshot.get("anchor_received_at") == body.get("received_at"):
        flags |= FLAG_FULL_FRAME  # this message is the anchoring full frame
    totals = [_source(parameters.get(name), False)[0] for name in (P_TOTAL, *P_PHASES)]
    if phase_sum_skewed(totals[0], totals[1:], cfg):
        flags |= FLAG_PHASE_SKEW
    return result, flags


def observations_from_snapshot(
    body: Mapping[str, object], metrics: Iterable[str], cfg: CleaningConfig | None = None
) -> dict[str, Observation]:
    """Map one decoded L1 snapshot body to one Observation per requested metric."""
    cleaned, _ = classify_snapshot(body, metrics, cfg)
    return {metric: value.observation for metric, value in cleaned.items()}


def iter_clean_l1(
    bodies: Iterable[Mapping[str, object]],
    metrics: Sequence[str],
    cfg: CleaningConfig,
    stats: CleaningStats,
    *,
    strict_order: bool = True,
) -> Iterator[CleanedRow]:
    """Stream cleaned rows from L1 bodies in L0 arrival order (same rules as the CSV route).

    A body with neither ``received_at`` nor ``parameters`` is a rejected frame
    (R7): it is counted under ``rejected_frame`` and skipped. With
    ``strict_order`` a timestamp not later than the last kept row is dropped as
    ``duplicate_timestamp`` (R6), exactly like the CSV route.
    """
    metrics = list(metrics)
    for metric in metrics:
        stats.metric_reasons.setdefault(metric, collections.Counter())
    last_ts: datetime | None = None
    for body in bodies:
        stats.rows_read += 1
        if "received_at" not in body and "parameters" not in body:
            stats.rows_dropped[REASON_REJECTED_FRAME] += 1
            continue
        ts = _parse_received_at(body)
        if strict_order and last_ts is not None and ts <= last_ts:
            stats.rows_dropped[REASON_DUPLICATE_TS] += 1
            stats.flagged.append((ts, FLAG_DUPLICATE_DROPPED))
            stats.note_row(ts, REASON_DUPLICATE_TS)
            continue
        values, flags = classify_snapshot(body, metrics, cfg)
        if last_ts is not None and (ts - last_ts).total_seconds() > cfg.gap_seconds:
            flags |= FLAG_GAP_BEFORE
            stats.gaps += 1
            stats.spans.append(DqSpan(REASON_GAP, last_ts, ts, 0))
        for metric, cleaned in values.items():
            if cleaned.reason is not None:
                stats.metric_reasons[metric][cleaned.reason] += 1
        row_reason = (REASON_BACKLOG if flags & FLAG_BACKLOG and cfg.exclude_backlog
                      else REASON_AFTER_GAP if flags & FLAG_UNTRUSTED else None)
        stats.note_row(ts, row_reason)
        if flags:
            stats.flagged.append((ts, flags))
        stats.rows_kept += 1
        last_ts = ts
        yield CleanedRow(ts, values, flags, body.get("delivery"), None)  # type: ignore[arg-type]
    stats.finish()

def annotate_delivery(
    bodies: Iterable[Mapping[str, object]],
    l0_received_at: Iterable[datetime],
    *,
    window_messages: int,
) -> list[dict[str, object]]:
    """Add ``delivery`` (``live`` or ``backlog_suspected``) to accepted L1 bodies.

    ``l0_received_at`` must hold the receive time of every L0 record of the
    capture (the exporter counts all records, not only accepted frames), and
    ``window_messages`` is the declared threshold. The input bodies are not
    modified. ``observations_from_snapshot`` then maps replayed bodies to
    ``estimated`` so they are never scored or kept as baseline history.
    """
    if isinstance(window_messages, bool) or not isinstance(window_messages, int) or window_messages < 1:
        raise ValueError("window_messages must be a positive integer")
    times = list(l0_received_at)
    if not times:
        raise ValueError("l0_received_at must not be empty")
    start = times[0]
    counts: dict[int, int] = {}
    for stamp in times:
        index = int((stamp - start).total_seconds() // BACKLOG_WINDOW_SECONDS)
        counts[index] = counts.get(index, 0) + 1
    replay = {index for index, count in counts.items() if count > window_messages}
    annotated: list[dict[str, object]] = []
    for body in bodies:
        index = int((_parse_received_at(body) - start).total_seconds() // BACKLOG_WINDOW_SECONDS)
        label = DELIVERY_BACKLOG if index in replay else DELIVERY_LIVE
        annotated.append({**body, "delivery": label})
    return annotated


def series_from_snapshots(
    bodies: Iterable[Mapping[str, object]], metrics: Iterable[str]
) -> dict[str, list[Observation]]:
    """Expand an ordered sequence of L1 snapshot bodies into per-metric series.

    Only ``accepted`` register-frame bodies carry parameters; pass accepted L1
    bodies in L0 arrival order. The output matches the shape `read_all` produces
    from CSV, so the same `analyze_metric` / IncrementalBaseline paths apply.
    """
    metrics = list(metrics)
    series: dict[str, list[Observation]] = {m: [] for m in metrics}
    for body in bodies:
        per_metric = observations_from_snapshot(body, metrics)
        for metric in metrics:
            series[metric].append(per_metric[metric])
    return series

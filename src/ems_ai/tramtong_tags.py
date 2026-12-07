"""False-alarm context tags (T1..T8) for incidents and v0 episodes.

A tag says "this window overlaps something that is known to produce look-alike
anomalies"; it never changes a detection and is not a verdict. T1-T4 and T6 are
data artefacts, T5 is operating context, T7 and T8 mark weak evidence (the
definitions of the W6 spec, section 5.3).

  T1 backlog_replay      a row of the window was replayed from the broker queue
  T2 untrusted_words     a row of the window had trust other than ok
  T3 near_reconnect      a silence longer than gap_seconds ended within 5 minutes before the window
  T4 pf_low_load         only power factor involved, load below the floor (v0 episodes only)
  T5 regime_transition   window starts in 06-09 or 16-19 local time, or the active power changes sign
  T6 phase_sum_skew      total power disagrees with the phase sum on a row of the window
  T7 full_frame_edge     the first row of the window is a full frame
  T8 single_metric       one metric only

Windows are UTC; local time is the UTC+7 assumption of ``tramtong_events``.
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from datetime import datetime, timedelta, timezone
from typing import Sequence

from .cleaning import (
    FLAG_BACKLOG,
    FLAG_FULL_FRAME,
    FLAG_GAP_BEFORE,
    FLAG_PHASE_SKEW,
    FLAG_UNTRUSTED,
    P_TOTAL,
    CleaningStats,
)
from .tramtong_buckets import Bucket
from .tramtong_incidents import Incident


TAG_BACKLOG = "backlog_replay"
TAG_UNTRUSTED = "untrusted_words"
TAG_RECONNECT = "near_reconnect"
TAG_PF_LOW_LOAD = "pf_low_load"
TAG_REGIME = "regime_transition"
TAG_PHASE_SKEW = "phase_sum_skew"
TAG_FULL_FRAME = "full_frame_edge"
TAG_SINGLE = "single_metric"

ARTEFACT_TAGS = frozenset({TAG_BACKLOG, TAG_UNTRUSTED, TAG_RECONNECT, TAG_PF_LOW_LOAD, TAG_PHASE_SKEW})
RECONNECT_LOOKBACK = timedelta(minutes=5)
VN_OFFSET = timedelta(hours=7)
REGIME_HOURS = frozenset({6, 7, 8, 9, 16, 17, 18, 19})


class FlagIndex:
    """Sorted row times per cleaning flag, for window queries."""

    def __init__(self, stats: CleaningStats) -> None:
        self._times: dict[int, list[datetime]] = {}
        for flag in (FLAG_BACKLOG, FLAG_UNTRUSTED, FLAG_GAP_BEFORE, FLAG_PHASE_SKEW, FLAG_FULL_FRAME):
            self._times[flag] = sorted(ts for ts, bits in stats.flagged if bits & flag)

    def any_between(self, flag: int, start: datetime, end: datetime) -> bool:
        times = self._times[flag]
        return bisect_left(times, start) < bisect_right(times, end)

    def contains(self, flag: int, ts: datetime) -> bool:
        times = self._times[flag]
        at = bisect_left(times, ts)
        return at < len(times) and times[at] == ts


def _regime_by_clock(start: datetime, end: datetime) -> bool:
    cursor = start
    while cursor <= end:
        if (cursor.astimezone(timezone.utc) + VN_OFFSET).hour in REGIME_HOURS:
            return True
        cursor += timedelta(minutes=30)
    return (end.astimezone(timezone.utc) + VN_OFFSET).hour in REGIME_HOURS


def tags_for_window(
    index: FlagIndex,
    start: datetime,
    end: datetime,
    metrics: Sequence[str],
    buckets: Sequence[Bucket],
    *,
    first_row_ts: datetime | None = None,
    pf_only_low_load: bool = False,
) -> list[str]:
    """Tags of one window; ``buckets`` are the buckets overlapping it (may be empty for v0)."""
    tags: list[str] = []
    if index.any_between(FLAG_BACKLOG, start, end):
        tags.append(TAG_BACKLOG)
    if index.any_between(FLAG_UNTRUSTED, start, end):
        tags.append(TAG_UNTRUSTED)
    if index.any_between(FLAG_GAP_BEFORE, start - RECONNECT_LOOKBACK, start):
        tags.append(TAG_RECONNECT)
    if pf_only_low_load:
        tags.append(TAG_PF_LOW_LOAD)
    sign_change = any(
        (view := b.metrics.get(P_TOTAL)) is not None and view.minimum is not None
        and view.maximum is not None and view.minimum < 0 < view.maximum
        for b in buckets)
    if _regime_by_clock(start, end) or sign_change:
        tags.append(TAG_REGIME)
    if index.any_between(FLAG_PHASE_SKEW, start, end):
        tags.append(TAG_PHASE_SKEW)
    first = first_row_ts if first_row_ts is not None else (buckets[0].first_ts if buckets else None)
    if first is not None and index.contains(FLAG_FULL_FRAME, first):
        tags.append(TAG_FULL_FRAME)
    if len(set(metrics)) == 1:
        tags.append(TAG_SINGLE)
    return tags


class IncidentTagger:
    """``TagsFn`` for the pipeline: builds the flag index once per cleaning run."""

    def __init__(self) -> None:
        self._index: FlagIndex | None = None
        self._owner: int | None = None

    def __call__(self, incident: Incident, stats: CleaningStats, buckets: Sequence[Bucket]) -> list[str]:
        if self._index is None or self._owner != id(stats):
            self._index, self._owner = FlagIndex(stats), id(stats)
        overlapping = [b for b in buckets
                       if b.end > incident.window_start and b.start < incident.window_end]
        return tags_for_window(self._index, incident.window_start, incident.window_end,
                               incident.metrics, overlapping)

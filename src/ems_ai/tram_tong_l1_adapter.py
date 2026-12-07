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

from datetime import datetime
from typing import Iterable, Mapping

from .anomaly import Observation, Quality
from .tramtong_anomaly import (
    DELIVERY_BACKLOG,
    PF_GATE_METRIC,
    PF_GATE_ON,
    PF_MIN_CURRENT_A,
)

# Same rule as scripts/export_tram_tong_csv.py: 10-second windows anchored at the
# first L0 record; a window holding more than the declared count is a replay.
BACKLOG_WINDOW_SECONDS = 10
DELIVERY_LIVE = "live"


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


def _metric_observation(entry: Mapping[str, object] | None, ts: datetime,
                        carried_untrusted: bool = False) -> Observation:
    """One metric's Observation from its L1 parameter entry (or None if absent).

    ``carried_untrusted`` maps ``carried`` to ``estimated``.
    """
    if entry is None:
        return Observation(timestamp=ts, value=None, quality="missing")
    if entry.get("issue") == "non_finite_float":
        return Observation(timestamp=ts, value=None, quality="invalid")
    quality = _PROVENANCE_QUALITY.get(entry.get("words"), "invalid")
    if carried_untrusted and entry.get("words") == "carried":
        quality = "estimated"
    raw = entry.get("value")
    if quality == "missing" or raw is None:
        return Observation(timestamp=ts, value=None, quality="missing")
    try:
        value = float(raw)  # L1 stores decimal text
    except (TypeError, ValueError):
        return Observation(timestamp=ts, value=None, quality="invalid")
    return Observation(timestamp=ts, value=value, quality=quality)


def observations_from_snapshot(
    body: Mapping[str, object], metrics: Iterable[str]
) -> dict[str, Observation]:
    """Map one decoded L1 snapshot body to one Observation per requested metric.

    A body without ``parameters`` yields ``missing`` for every metric.
    PF is gated to ``missing`` when average current is below the load floor.
    ``carried`` becomes ``estimated`` when the snapshot has no full frame yet
    but a suspected loss, because ``tram_tong_map`` marks held words ``stale``
    only once a full frame has anchored the cache.
    """
    ts = _parse_received_at(body)
    parameters = body.get("parameters")
    if not isinstance(parameters, Mapping):
        return {m: Observation(timestamp=ts, value=None, quality="missing") for m in metrics}

    snapshot = body.get("snapshot")
    carried_untrusted = (isinstance(snapshot, Mapping)
                         and snapshot.get("status") == "no_full_frame_yet"
                         and snapshot.get("suspected_loss") is not None)
    replayed = body.get("delivery") == DELIVERY_BACKLOG
    metrics = list(metrics)
    gate_obs = _metric_observation(parameters.get(PF_GATE_ON), ts) if PF_GATE_ON in parameters else None
    low_load = gate_obs is None or gate_obs.value is None or gate_obs.value < PF_MIN_CURRENT_A

    result: dict[str, Observation] = {}
    for metric in metrics:
        obs = _metric_observation(parameters.get(metric), ts, carried_untrusted)
        if replayed and obs.quality == "valid":
            obs = Observation(timestamp=ts, value=obs.value, quality="estimated")
        if metric == PF_GATE_METRIC and obs.value is not None and low_load:
            obs = Observation(timestamp=ts, value=None, quality="missing")  # gate
        result[metric] = obs
    return result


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

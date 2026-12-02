"""Export main-station (SELEC MFM384, ADDR=1) snapshots from L0 as a wide CSV.

One row per accepted gateway frame on the main-station topic, in L0 arrival
order, expanded with the full-frame/delta snapshot algorithm in
``tram_tong_map``. Columns:

* ``timestamp``: L0 receive time, UTC; the payload carries no measurement time.
* ``delivery``: ``backlog_suspected`` when the row's 10-second window holds
  more than ``--backlog-window-messages`` L0 records (window count >
  threshold): the broker session queue delivered at connect, so ``timestamp``
  is the delivery time, not the measurement time. ``live`` otherwise. Windows
  are consecutive 10-second intervals counted from the first L0 record,
  ``floor((received_at - first received_at) / 10 s)``; every L0 record in a
  window counts, whatever its topic and whether it is rejected. The caller
  declares the threshold, so a row's label depends only on its own window,
  not on the size or rate of the rest of the snapshot. The rule applies
  anywhere in the file, because a long capture can reconnect more than once.
* ``trust``: ``no_full_frame_yet`` before the first full frame; ``after_gap``
  from a suspected data loss until the next full frame, because carried words
  may be stale; ``ok`` otherwise. Suspected losses: a gateway status frame
  (gateway reconnect), entering or leaving a backlog run, a gap longer than
  ``--gap-seconds`` between two live main-station messages, or a rejected
  main-station frame other than ``register_address_not_mapped``
  (``tram_tong_map.mark_rejected_frame``: its words never reach the cache).
* ``frame_type`` (``full``/``delta``) and ``seconds_since_full_frame``.
* The 35 documented parameter names; a cell is empty when that value has never
  been seen or is not finite.

``--rows anchored`` writes only frames at or after the first full frame
(``isTotal: 1``); ``--rows all`` also writes earlier frames, whose values come
only from deltas seen since capture started.

The CSV contains measured values: protect it like EMS data. L0 is only read.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime
import math
from pathlib import Path
import sys
from typing import Iterator

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.ledger_adapter import parse_json_object  # noqa: E402
from ems_ai.storage import RawRecord, RawSnapshot, SQLiteLedger  # noqa: E402
from ems_ai import tram_tong_map  # noqa: E402


ROW_MODES = ("anchored", "all")
BACKLOG_WINDOW_SECONDS = 10
LOSS_BACKLOG_EDGE = "backlog_edge"
LOSS_ARRIVAL_GAP = "arrival_gap"


def _records(ledger: SQLiteLedger, snapshot: RawSnapshot, *, max_records: int,
             max_total_payload_bytes: int) -> Iterator[RawRecord]:
    """L0 records through the captured watermark, in arrival order."""
    cursor = seen = 0
    while cursor < snapshot.high_watermark:
        page = ledger.read_raw_page(
            after_rowid=cursor, through_rowid=snapshot.high_watermark,
            max_records=max_records, max_total_payload_bytes=max_total_payload_bytes,
        )
        if not page.items:
            break
        for item in page.items:
            seen += 1
            if seen > max_records:
                raise ValueError("L0 grew beyond max_records during export")
            yield item.record
        if page.next_after_rowid <= cursor:
            raise RuntimeError("export made no cursor progress")
        cursor = page.next_after_rowid


def _window(received_at: datetime, start: datetime) -> int:
    return int((received_at - start).total_seconds() // BACKLOG_WINDOW_SECONDS)


def _backlog_windows(records: Iterator[RawRecord], window_messages: int
                     ) -> tuple[datetime | None, frozenset[int]]:
    """First receive time and the windows holding more than window_messages records."""
    start: datetime | None = None
    windows: dict[int, int] = {}
    for record in records:
        if start is None:
            start = record.received_at
        index = _window(record.received_at, start)
        windows[index] = windows.get(index, 0) + 1
    return start, frozenset(index for index, count in windows.items()
                            if count > window_messages)


def _rejected(cache: tram_tong_map.RegisterCache, code: str, at: datetime,
              counts: dict[str, int]) -> tram_tong_map.RegisterCache:
    """Count a rejected main-station frame and apply its suspected data loss."""
    counts["rejected"] += 1
    if code not in tram_tong_map.REJECTIONS_WITHOUT_LOSS:
        counts["loss_rejected_frame"] += 1
    return tram_tong_map.mark_rejected_frame(cache, code=code, received_at=at)


def export_tram_tong(
    db_path: Path, output_path: Path, *, rows: str, gap_seconds: float,
    backlog_window_messages: int, max_records: int, max_total_payload_bytes: int,
) -> dict[str, int]:
    if rows not in ROW_MODES:
        raise ValueError(f"rows must be one of {ROW_MODES}")
    if (isinstance(gap_seconds, bool) or not isinstance(gap_seconds, (int, float))
            or not math.isfinite(gap_seconds) or gap_seconds <= 0):
        raise ValueError("gap_seconds must be a positive finite number")
    if (isinstance(backlog_window_messages, bool)
            or not isinstance(backlog_window_messages, int) or backlog_window_messages < 1):
        raise ValueError("backlog_window_messages must be a positive integer")
    for name, value in (("max_records", max_records),
                        ("max_total_payload_bytes", max_total_payload_bytes)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{name} must be positive")
    if not db_path.is_file():
        raise ValueError(f"ledger does not exist: {db_path}")
    if db_path.resolve() == output_path.resolve():
        raise ValueError("CSV output path must differ from the SQLite database")

    ledger = SQLiteLedger(db_path)
    snapshot = ledger.raw_snapshot()
    if snapshot.record_count > max_records:
        raise ValueError(f"L0 holds {snapshot.record_count} records, above max_records")
    if snapshot.total_payload_bytes > max_total_payload_bytes:
        raise ValueError("L0 payload bytes exceed max_total_payload_bytes")
    limits = {"max_records": max_records, "max_total_payload_bytes": max_total_payload_bytes}
    start, backlog_windows = _backlog_windows(_records(ledger, snapshot, **limits),
                                              backlog_window_messages)

    names = [name for _, name, _ in tram_tong_map.REGISTERS]
    counts = {"l0_records": 0, "station_frames": 0, "rejected": 0,
              "gateway_status_frames": 0, "loss_backlog_edge": 0, "loss_arrival_gap": 0,
              "loss_rejected_frame": 0, "skipped_before_full_frame": 0, "rows_written": 0,
              "full_frames": 0, "backlog_suspected": 0, "trust_ok": 0, "trust_after_gap": 0,
              "trust_no_full_frame_yet": 0}
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = output_path.with_name(output_path.name + ".tmp")
    cache = tram_tong_map.RegisterCache()
    previous_at: datetime | None = None
    previous_backlog: bool | None = None
    try:
        with temporary_path.open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["timestamp", "delivery", "trust", "frame_type",
                             "seconds_since_full_frame", *names])
            for record in _records(ledger, snapshot, **limits):
                counts["l0_records"] += 1
                if record.topic != tram_tong_map.TOPIC:
                    continue
                counts["station_frames"] += 1
                payload, error, _ = parse_json_object(record)
                if error is not None or payload is None:
                    cache = _rejected(cache, error, record.received_at, counts)
                    continue
                at = record.received_at
                backlog = _window(at, start) in backlog_windows
                if previous_backlog is not None and backlog != previous_backlog:
                    cache = tram_tong_map.mark_data_loss(
                        cache, reason=LOSS_BACKLOG_EDGE, received_at=at)
                    counts["loss_backlog_edge"] += 1
                elif (not backlog and previous_at is not None
                        and (at - previous_at).total_seconds() > gap_seconds):
                    cache = tram_tong_map.mark_data_loss(
                        cache, reason=LOSS_ARRIVAL_GAP, received_at=at)
                    counts["loss_arrival_gap"] += 1
                previous_at, previous_backlog = at, backlog
                mapped = tram_tong_map.map_frame(
                    payload.payload, cache, raw_event_id=record.event_id, received_at=at,
                )
                cache = mapped.cache
                if mapped.error == tram_tong_map.GATEWAY_STATUS_FRAME:
                    counts["gateway_status_frames"] += 1
                    continue
                if mapped.error is not None or mapped.body is None:
                    cache = _rejected(cache, mapped.error, at, counts)
                    continue
                body = mapped.body
                snap = body["snapshot"]
                if body["frame_type"] == "full":
                    counts["full_frames"] += 1
                if snap["status"] == tram_tong_map.SNAPSHOT_NO_FULL_FRAME:
                    if rows == "anchored":
                        counts["skipped_before_full_frame"] += 1
                        continue
                    trust = "no_full_frame_yet"
                elif snap["suspected_loss"] is not None:
                    trust = "after_gap"
                else:
                    trust = "ok"
                age = snap["anchor_age_seconds"]
                params = body["parameters"]
                writer.writerow([
                    tram_tong_map._utc_text(at),
                    "backlog_suspected" if backlog else "live",
                    trust,
                    body["frame_type"],
                    "" if age is None else f"{age:.1f}",
                    *("" if params[name]["value"] is None else params[name]["value"]
                      for name in names),
                ])
                counts["rows_written"] += 1
                counts["backlog_suspected"] += backlog
                counts[f"trust_{trust}"] += 1
            stream.flush()
        temporary_path.replace(output_path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise
    return counts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", type=Path, required=True, help="SQLite L0 ledger")
    parser.add_argument("--output", type=Path, required=True, help="CSV output path")
    parser.add_argument("--rows", choices=ROW_MODES, required=True)
    parser.add_argument("--gap-seconds", type=float, required=True,
                        help="gap between live main-station messages treated as possible data loss")
    parser.add_argument("--backlog-window-messages", type=int, required=True,
                        help="a 10-second window holding more than this many L0 records "
                             "is broker-queue delivery (backlog_suspected)")
    parser.add_argument("--max-records", type=int, required=True)
    parser.add_argument("--max-total-payload-bytes", type=int, required=True)
    args = parser.parse_args()
    try:
        counts = export_tram_tong(
            args.db, args.output, rows=args.rows, gap_seconds=args.gap_seconds,
            backlog_window_messages=args.backlog_window_messages,
            max_records=args.max_records,
            max_total_payload_bytes=args.max_total_payload_bytes,
        )
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(" ".join(f"{key}={value}" for key, value in counts.items())
          + f" output={args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

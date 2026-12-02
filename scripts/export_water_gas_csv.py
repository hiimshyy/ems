"""Export main-station (ADDR=1) water, LNG and CNG snapshots from L0 as wide CSVs.

One CSV per station (``nuoc-tong``, ``lng-tong``, ``cng-tong``), one row per
ADDR=1 message on that topic, in L0 arrival order. Encodings follow the
cross-check against real payloads documented in docs/MQTT_CONTRACT_DRAFT.md;
they are PoC findings still awaiting IoT confirmation, not an approved map.

Each message carries only changed words, so the latest word of every listed key
is carried forward. A full frame (no ``isTotal`` on these topics) is recognised
by many plain numeric keys. Columns besides the values:

* ``delivery``: ``backlog_suspected`` when the row's 10-second window holds
  more than ``--backlog-window-messages`` L0 records (window count >
  threshold): the broker session queue delivered at connect, so ``timestamp``
  is the delivery time, not the measurement time. ``live`` otherwise. Windows
  are consecutive 10-second intervals counted from the first L0 record,
  ``floor((received_at - first received_at) / 10 s)``; every L0 record in a
  window counts, whatever its topic or ADDR and whether it is rejected, so the
  threshold depends on the topics the capture subscribes to. A row's label
  depends only on its own window, and the rule applies anywhere in the file.
* ``trust``: ``no_full_frame_yet`` before the first full frame; ``after_gap``
  from a suspected data loss until the next full frame, because carried words
  may be stale; ``ok`` otherwise. Suspected losses, per station: entering or
  leaving a backlog run, a gap longer than ``--gap-seconds`` between two live
  ADDR=1 rows, or a rejected frame on the station topic unless it is
  addressed to another ADDR. An unreadable payload (``parse_json_object``
  error) may have been an ADDR=1 frame, and an ADDR=1 frame with an invalid
  word is dropped whole; either way its words never reach the cache. A
  readable frame for another ADDR (or none) carries no word of the main
  station and is not a loss.
* ``raw_<key>``: latest raw 16-bit word, so values can be re-checked by hand.

Empty cell: never seen. ``non_finite``: words decode to NaN/Inf.
The CSVs contain measured values: protect them like EMS data. L0 is only read.
"""

from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import math
from pathlib import Path
import struct
import sys
from typing import Callable

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.ledger_adapter import parse_json_object  # noqa: E402
from ems_ai.storage import SQLiteLedger  # noqa: E402
from ems_ai.tram_tong_map import float32_text  # noqa: E402


# Full frames observed with 23-50 plain numeric keys; deltas carry at most 2.
FULL_FRAME_MIN_PLAIN_KEYS = 10
BACKLOG_WINDOW_SECONDS = 10


def _f32_abcd(w: list[int]) -> str | None:
    return float32_text(w[0], w[1])


def _f32_cdab(w: list[int]) -> str | None:
    return float32_text(w[1], w[0])


def _f64_abcd(w: list[int]) -> str | None:
    value = struct.unpack(">d", struct.pack(">HHHH", *w))[0]
    return repr(value) if math.isfinite(value) else None


def _int16_div10(w: list[int]) -> str | None:
    value = w[0] - 65536 if w[0] >= 32768 else w[0]
    return format(value / 10, "g")


def _scaled(inner: Callable[[list[int]], str | None], factor: float) -> Callable[[list[int]], str | None]:
    def decode(w: list[int]) -> str | None:
        text = inner(w)
        return None if text is None else format(float(text) * factor, ".7g")
    return decode


def _times_3600(inner: Callable[[list[int]], str | None]) -> Callable[[list[int]], str | None]:
    return _scaled(inner, 3600)


@dataclass(frozen=True)
class Param:
    name: str
    keys: tuple[str, ...]
    decode: Callable[[list[int]], str | None]


@dataclass(frozen=True)
class Station:
    topic: str
    params: tuple[Param, ...]
    raw_keys: tuple[str, ...]


STATIONS: dict[str, Station] = {
    "nuoc-tong": Station(
        "iwoclouddat/DAT/DAT_COMMON_0000/PUMP001/r",
        (
            Param("water_flow_rate_m3h", ("a3874", "a3875"), _f32_cdab),
            Param("water_total_volume_m3", ("a2610", "a2611"), _f32_cdab),
        ),
        ("a3874", "a3875", "a2610", "a2611"),
    ),
    "lng-tong": Station(
        "iwoclouddat/DAT/DAT_COMMON_0000/GAS001/r",
        (
            Param("lng_actual_flow_m3s", ("a30000", "a30001"), _f32_abcd),
            Param("lng_actual_flow_m3h", ("a30000", "a30001"), _times_3600(_f32_abcd)),
            Param("lng_normal_flow_nm3s", ("a30002", "a30003"), _f32_abcd),
            Param("lng_normal_flow_nm3h", ("a30002", "a30003"), _times_3600(_f32_abcd)),
            Param("lng_absolute_pressure_bar", ("a30024", "a30025"), _scaled(_f32_abcd, 1e-5)),
            Param("lng_total_volume_m3", ("a30028", "a30029", "a30030", "a30031"), _f64_abcd),
            Param("lng_total_normal_volume_nm3", ("a30032", "a30033", "a30034", "a30035"),
                  _f64_abcd),
        ),
        ("a30000", "a30001", "a30002", "a30003", "a30022", "a30023", "a30024", "a30025",
         "a30028", "a30029", "a30030", "a30031", "a30032", "a30033", "a30034", "a30035"),
    ),
    "cng-tong": Station(
        "iwoclouddat/DAT/DAT_COMMON_0000/GAS002/r",
        (
            Param("cng_actual_flow_rate_m3h", ("a2013", "a2014"), _f32_cdab),
            Param("cng_normal_flow_rate_nm3h", ("a2009", "a2010"), _f32_cdab),
            Param("cng_temperature_c", ("a2017",), _int16_div10),
            Param("cng_total_volume_m3", ("a2610", "a2611"), _f32_cdab),
            Param("cng_total_normal_volume_nm3", ("a2810", "a2811"), _f32_cdab),
            Param("cng_absolute_pressure_bar", ("a32677", "a32678"), _f32_cdab),
        ),
        ("a2013", "a2014", "a2009", "a2010", "a2017", "a2610", "a2611",
         "a2810", "a2811", "a32677", "a32678"),
    ),
}


def _is_word(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 0xFFFF


def _utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _window(received_at: datetime, start: datetime) -> int:
    return int((received_at - start).total_seconds() // BACKLOG_WINDOW_SECONDS)


def export_water_gas(
    db_path: Path, output_dir: Path, *, gap_seconds: float, backlog_window_messages: int,
    max_records: int, max_total_payload_bytes: int,
) -> dict[str, dict[str, int]]:
    for name, value in (("max_records", max_records),
                        ("max_total_payload_bytes", max_total_payload_bytes)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{name} must be positive")
    if not (gap_seconds > 0):
        raise ValueError("gap_seconds must be positive")
    if (isinstance(backlog_window_messages, bool)
            or not isinstance(backlog_window_messages, int) or backlog_window_messages < 1):
        raise ValueError("backlog_window_messages must be a positive integer")
    if not db_path.is_file():
        raise ValueError(f"ledger does not exist: {db_path}")

    ledger = SQLiteLedger(db_path)
    snapshot = ledger.raw_snapshot()
    if snapshot.record_count > max_records:
        raise ValueError(f"L0 holds {snapshot.record_count} records, above max_records")
    if snapshot.total_payload_bytes > max_total_payload_bytes:
        raise ValueError("L0 payload bytes exceed max_total_payload_bytes")

    seen = 0
    start: datetime | None = None
    windows: dict[int, int] = {}
    # Per station topic, in L0 order: ADDR=1 payloads, and None for an
    # unreadable payload (its ADDR cannot be read).
    by_topic: dict[str, list[tuple[datetime, dict | None]]] = {
        s.topic: [] for s in STATIONS.values()}
    rejected = {s.topic: 0 for s in STATIONS.values()}
    cursor = 0
    while cursor < snapshot.high_watermark:
        page = ledger.read_raw_page(
            after_rowid=cursor, through_rowid=snapshot.high_watermark,
            max_records=max_records, max_total_payload_bytes=max_total_payload_bytes,
        )
        if not page.items:
            break
        for item in page.items:
            record = item.record
            seen += 1
            if seen > max_records:
                raise ValueError("L0 grew beyond max_records during export")
            if start is None:
                start = record.received_at
            index = _window(record.received_at, start)
            windows[index] = windows.get(index, 0) + 1
            if record.topic not in by_topic:
                continue
            payload, error, _ = parse_json_object(record)
            if error is not None or payload is None:
                rejected[record.topic] += 1
                by_topic[record.topic].append((record.received_at, None))
                continue
            addr = payload.payload.get("ADDR")
            if isinstance(addr, int) and not isinstance(addr, bool) and addr == 1:
                by_topic[record.topic].append((record.received_at, payload.payload))
        if page.next_after_rowid <= cursor:
            raise RuntimeError("export made no cursor progress")
        cursor = page.next_after_rowid
    backlog_windows = frozenset(index for index, count in windows.items()
                                if count > backlog_window_messages)

    output_dir.mkdir(parents=True, exist_ok=True)
    summary: dict[str, dict[str, int]] = {}
    for label, station in STATIONS.items():
        rows = by_topic[station.topic]
        path = output_dir / f"{label}-{db_path.stem}.csv"
        temporary = path.with_name(path.name + ".tmp")
        keys = {key for p in station.params for key in p.keys} | set(station.raw_keys)
        counts = {"rows": 0, "full_frames": 0, "invalid_word_rows": 0,
                  "rejected_json": rejected[station.topic], "backlog_suspected": 0,
                  "trust_ok": 0, "trust_after_gap": 0, "trust_no_full_frame_yet": 0}
        cache: dict[str, int] = {}
        anchored_at: datetime | None = None
        after_gap = False
        previous_time: datetime | None = None
        previous_backlog: bool | None = None
        try:
            with temporary.open("w", encoding="utf-8-sig", newline="") as stream:
                writer = csv.writer(stream)
                writer.writerow(["timestamp", "delivery", "trust", "frame_type",
                                 "seconds_since_full_frame",
                                 *(p.name for p in station.params),
                                 *(f"raw_{k}" for k in station.raw_keys)])
                for received_at, payload in rows:
                    # A rejected frame that may be addressed to ADDR=1 is a
                    # suspected loss: its words never reach the cache.
                    if payload is None:
                        after_gap = True
                        continue
                    if any(k in payload and not _is_word(payload[k]) for k in keys):
                        counts["invalid_word_rows"] += 1
                        after_gap = True
                        continue
                    for k in keys:
                        if k in payload:
                            cache[k] = payload[k]
                    backlog = _window(received_at, start) in backlog_windows
                    if previous_backlog is not None and backlog != previous_backlog:
                        after_gap = True
                    if (not backlog and previous_time is not None
                            and (received_at - previous_time).total_seconds() > gap_seconds):
                        after_gap = True
                    full = sum(1 for k in payload if k.isdigit()) >= FULL_FRAME_MIN_PLAIN_KEYS
                    if full:
                        anchored_at, after_gap = received_at, False
                        counts["full_frames"] += 1
                    trust = ("no_full_frame_yet" if anchored_at is None
                             else "after_gap" if after_gap else "ok")
                    values = []
                    for p in station.params:
                        if all(k in cache for k in p.keys):
                            text = p.decode([cache[k] for k in p.keys])
                            values.append("non_finite" if text is None else text)
                        else:
                            values.append("")
                    writer.writerow([
                        _utc(received_at),
                        "backlog_suspected" if backlog else "live",
                        trust,
                        "full" if full else "delta",
                        "" if anchored_at is None
                        else f"{(received_at - anchored_at).total_seconds():.1f}",
                        *values,
                        *(cache.get(k, "") for k in station.raw_keys),
                    ])
                    counts["rows"] += 1
                    counts["backlog_suspected"] += backlog
                    counts[f"trust_{trust}"] += 1
                    previous_time, previous_backlog = received_at, backlog
            temporary.replace(path)
        except Exception:
            temporary.unlink(missing_ok=True)
            raise
        summary[str(path)] = counts
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", type=Path, required=True, help="SQLite L0 ledger")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--gap-seconds", type=float, required=True,
                        help="live gap between ADDR=1 rows treated as possible data loss")
    parser.add_argument("--backlog-window-messages", type=int, required=True,
                        help="a 10-second window holding more than this many L0 records "
                             "(any topic or ADDR) is broker-queue delivery (backlog_suspected)")
    parser.add_argument("--max-records", type=int, required=True)
    parser.add_argument("--max-total-payload-bytes", type=int, required=True)
    args = parser.parse_args()
    try:
        summary = export_water_gas(
            args.db, args.output_dir, gap_seconds=args.gap_seconds,
            backlog_window_messages=args.backlog_window_messages,
            max_records=args.max_records,
            max_total_payload_bytes=args.max_total_payload_bytes,
        )
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    for path, counts in summary.items():
        print(path, " ".join(f"{k}={v}" for k, v in counts.items()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

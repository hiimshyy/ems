"""Stream a bounded SQLite L0 snapshot into a flat per-metric CSV for anomaly runs.

Read-only on the ledger: L0 is never mutated and no L1 worker tables are
written. Each confirmed main-station frame (SELEC MFM384, topic
``iwoclouddat/DAT/DAT_COMMON_0000/F06265036767/r``) is decoded in L0 arrival
order with exactly the committed mapper (``tram_tong_map``) and provenance
adapter (``tram_tong_l1_adapter``), then flattened to one CSV row per accepted
snapshot. A value is written only when the adapter rates it ``valid``; stale,
carried-after-loss, missing, non-finite and power-factor-gated values become an
empty cell so the downstream detector abstains instead of scoring a stale or
meaningless number. The CSV columns are exactly the metrics the Tram Tong
anomaly runner scores, so ``python -m ems_ai.tramtong_anomaly <csv> --max-rows
N`` consumes it directly.

No measured value is printed to stdout (AGENTS.md); only counts and the output
path are. ``--max-records`` is mandatory and caps the whole scan: a ledger with
more L0 rows than the cap stops with an error rather than silently truncating.

Usage:
    python scripts/decode_tram_tong_csv.py \
        --db data/ems-l0-capture-20261207-0915.sqlite \
        --output build/tram-tong-20261028-1207.csv \
        --max-records 1000000
"""

from __future__ import annotations

import argparse
import csv
from datetime import timezone
from pathlib import Path

from ems_ai import tram_tong_map
from ems_ai.ledger_adapter import parse_json_object
from ems_ai.tram_tong_l1_adapter import observations_from_snapshot
from ems_ai.tramtong_anomaly import BASELINE_METRICS, THRESHOLD_RULES
from ems_ai.storage import SQLiteLedger


# Same column order the anomaly runner iterates (thresholds first, then the
# baseline-only metrics), so the CSV lines up with its report sections.
METRICS: list[str] = list(THRESHOLD_RULES) + [
    metric for metric in BASELINE_METRICS if metric not in THRESHOLD_RULES
]


def _utc_text(value) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def export(
    db_path: Path,
    output_path: Path,
    *,
    max_records: int,
    page_records: int,
    page_payload_bytes: int,
) -> dict[str, int]:
    if max_records < 1 or page_records < 1 or page_payload_bytes < 1:
        raise ValueError("record and byte limits must be positive")
    if db_path.resolve() == output_path.resolve():
        raise ValueError("CSV output path must differ from the SQLite database")

    ledger = SQLiteLedger(db_path)
    snapshot = ledger.raw_snapshot()
    if snapshot.record_count > max_records:
        raise ValueError(
            f"ledger holds {snapshot.record_count} L0 rows, more than "
            f"max_records={max_records}; raise the cap deliberately"
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = output_path.with_name(output_path.name + ".tmp")

    cache = tram_tong_map.RegisterCache()
    seen = accepted = rejected = off_topic = 0
    valid_cells = 0
    cursor = 0

    try:
        with temporary_path.open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["timestamp", *METRICS])
            while cursor < snapshot.high_watermark:
                page = ledger.read_raw_page(
                    after_rowid=cursor,
                    through_rowid=snapshot.high_watermark,
                    max_records=page_records,
                    max_total_payload_bytes=page_payload_bytes,
                )
                if not page.items:
                    break
                for item in page.items:
                    record = item.record
                    seen += 1
                    if record.topic != tram_tong_map.TOPIC:
                        off_topic += 1
                        continue
                    measurement, error, _ = parse_json_object(record)
                    if error is not None or measurement is None:
                        cache = tram_tong_map.mark_rejected_frame(
                            cache, code=error, received_at=record.received_at
                        )
                        rejected += 1
                        continue
                    mapped = tram_tong_map.map_frame(
                        measurement.payload, cache,
                        raw_event_id=record.event_id, received_at=record.received_at,
                    )
                    cache = mapped.cache
                    if mapped.error is not None:
                        cache = tram_tong_map.mark_rejected_frame(
                            cache, code=mapped.error, received_at=record.received_at
                        )
                        rejected += 1
                        continue
                    assert mapped.body is not None
                    body = {**mapped.body, "received_at": _utc_text(record.received_at)}
                    observations = observations_from_snapshot(body, METRICS)
                    row = [body["received_at"]]
                    for metric in METRICS:
                        obs = observations[metric]
                        if obs.quality == "valid" and obs.value is not None:
                            row.append(repr(obs.value))
                            valid_cells += 1
                        else:
                            row.append("")
                    writer.writerow(row)
                    accepted += 1
                if page.next_after_rowid <= cursor:
                    raise RuntimeError("L0 scan made no cursor progress")
                cursor = page.next_after_rowid
            stream.flush()
        temporary_path.replace(output_path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise

    return {
        "l0_rows_scanned": seen,
        "accepted_snapshots": accepted,
        "rejected_frames": rejected,
        "off_topic": off_topic,
        "valid_cells": valid_cells,
        "csv_rows": accepted,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True, help="SQLite L0 ledger")
    parser.add_argument("--output", type=Path, required=True, help="flat CSV output path")
    parser.add_argument("--max-records", type=int, required=True,
                        help="stop with an error when the ledger holds more L0 rows than this")
    parser.add_argument("--page-records", type=int, default=5000)
    parser.add_argument("--page-payload-bytes", type=int, default=16 * 1024 * 1024)
    args = parser.parse_args()
    summary = export(
        args.db, args.output,
        max_records=args.max_records,
        page_records=args.page_records,
        page_payload_bytes=args.page_payload_bytes,
    )
    summary["output"] = str(args.output)
    print(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

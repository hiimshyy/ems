"""Export a bounded, consistent SQLite L0 snapshot as a raw-payload CSV."""

from __future__ import annotations

import argparse
import base64
import csv
from pathlib import Path

from ems_ai.storage import SQLiteLedger


def export_snapshot(
    db_path: Path,
    output_path: Path,
    *,
    page_records: int = 500,
    page_payload_bytes: int = 10 * 1024 * 1024,
) -> tuple[int, int]:
    if page_records < 1 or page_payload_bytes < 1:
        raise ValueError("page limits must be positive")
    if db_path.resolve() == output_path.resolve():
        raise ValueError("CSV output path must differ from the SQLite database")

    ledger = SQLiteLedger(db_path)
    snapshot = ledger.raw_snapshot()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = output_path.with_name(output_path.name + ".tmp")
    exported = 0
    cursor = 0

    try:
        with temporary_path.open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow((
                "l0_rowid", "snapshot_high_watermark", "event_id", "received_at",
                "topic", "qos", "retained", "dup", "payload_bytes",
                "payload_encoding", "raw_payload",
            ))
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
                    try:
                        payload = record.payload.decode("utf-8")
                        encoding = "utf-8"
                    except UnicodeDecodeError:
                        payload = base64.b64encode(record.payload).decode("ascii")
                        encoding = "base64"
                    writer.writerow((
                        item.rowid,
                        snapshot.high_watermark,
                        record.event_id,
                        record.received_at.isoformat(),
                        record.topic,
                        record.qos,
                        str(record.retained).lower(),
                        "unknown" if record.dup is None else str(record.dup).lower(),
                        len(record.payload),
                        encoding,
                        payload,
                    ))
                    exported += 1
                if page.next_after_rowid <= cursor:
                    raise RuntimeError("L0 CSV export made no cursor progress")
                cursor = page.next_after_rowid
            stream.flush()

        temporary_path.replace(output_path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise
    return exported, snapshot.high_watermark


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True, help="SQLite L0 ledger")
    parser.add_argument("--output", type=Path, required=True, help="CSV output path")
    parser.add_argument("--page-records", type=int, default=500)
    parser.add_argument("--page-payload-bytes", type=int, default=10 * 1024 * 1024)
    args = parser.parse_args()
    exported, watermark = export_snapshot(
        args.db, args.output, page_records=args.page_records,
        page_payload_bytes=args.page_payload_bytes,
    )
    print(f"exported_records={exported} snapshot_high_watermark={watermark} output={args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

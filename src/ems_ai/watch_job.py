"""Poll L0 and rerun bounded analysis with a durable replay checkpoint.

This deliberately replays the full finite ledger so counter deltas, forecast
history, and condition reference windows are not silently cut at a cursor.
It fails when the configured memory bound is exceeded. A production streaming
worker needs an agreed gateway schema and indexed per-stream state.
"""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json

from .batch_job import BatchJobResult, analyze_ledger
from .delivery_outbox import queue_report
from .engine import EngineConfig, config_to_jsonable
from .ledger_adapter import DECODER_VERSION
from .report_store import REPORT_SCHEMA_VERSION, engine_code_hash
from .storage import InsertOutcome, SQLiteLedger


@dataclass(frozen=True)
class DurablePollResult:
    analyzed: BatchJobResult
    delivery: InsertOutcome | None


def watch_checkpoint_key(config: EngineConfig, *, queue_results: bool) -> str:
    """Separate cursors for each effective analysis and outbox mode."""
    body = {
        "config": config_to_jsonable(config),
        "decoder_version": DECODER_VERSION,
        "engine_code_hash": engine_code_hash(),
        "report_schema_version": REPORT_SCHEMA_VERSION,
        "queue_results": queue_results,
    }
    encoded = json.dumps(body, sort_keys=True, ensure_ascii=False,
                         separators=(",", ":"), allow_nan=False)
    return sha256(encoded.encode("utf-8")).hexdigest()


def poll_durable_analysis(
    ledger: SQLiteLedger,
    config: EngineConfig,
    *,
    max_records: int,
    max_total_payload_bytes: int,
    queue_results: bool = False,
) -> DurablePollResult | None:
    """Skip completed snapshots across restarts; replay a new finite snapshot.

    The checkpoint advances only after the report, labels, and requested draft
    outbox entry are durable. It is not an incremental model-state checkpoint:
    every new L0 boundary still invokes a complete, bounded replay.
    """
    if not isinstance(queue_results, bool):
        raise ValueError("queue_results must be boolean")
    if isinstance(max_records, bool) or not isinstance(max_records, int) or max_records < 1:
        raise ValueError("max_records must be a positive integer")
    if (isinstance(max_total_payload_bytes, bool)
            or not isinstance(max_total_payload_bytes, int)
            or max_total_payload_bytes < 1):
        raise ValueError("max_total_payload_bytes must be a positive integer")
    snapshot = ledger.raw_snapshot()
    if snapshot.record_count > max_records:
        raise ValueError("ledger exceeds configured max_records; bounded PoC watch cannot continue")
    if snapshot.total_payload_bytes > max_total_payload_bytes:
        raise ValueError("ledger exceeds configured max_total_payload_bytes; bounded PoC watch cannot continue")
    if snapshot.record_count == 0:
        return None
    key = watch_checkpoint_key(config, queue_results=queue_results)
    checkpoint = ledger.get_watch_checkpoint(key)
    if checkpoint is not None and checkpoint.high_watermark >= snapshot.high_watermark:
        return None
    analyzed = analyze_ledger(
        ledger, config, max_records=max_records,
        max_total_payload_bytes=max_total_payload_bytes, snapshot=snapshot,
    )
    delivery = queue_report(ledger, analyzed.persisted.report_id) if queue_results else None
    ledger.commit_watch_checkpoint(key, snapshot.high_watermark, analyzed.persisted.report_id)
    return DurablePollResult(analyzed, delivery)


def poll_analysis(
    ledger: SQLiteLedger,
    config: EngineConfig,
    *,
    max_records: int,
    max_total_payload_bytes: int,
    previous_count: int | None,
) -> tuple[int, BatchJobResult | None]:
    """Analyze after L0 grows; return the new count only after persistence.

    A failed analysis raises and leaves the caller's previous count untouched.
    Restarting may replay a snapshot, but report IDs and rule labels are
    content-addressed, so an identical rerun does not duplicate documents.
    """
    if isinstance(max_records, bool) or not isinstance(max_records, int) or max_records < 1:
        raise ValueError("max_records must be a positive integer")
    if (isinstance(max_total_payload_bytes, bool)
            or not isinstance(max_total_payload_bytes, int)
            or max_total_payload_bytes < 1):
        raise ValueError("max_total_payload_bytes must be a positive integer")
    if previous_count is not None and (
        isinstance(previous_count, bool) or not isinstance(previous_count, int)
        or previous_count < 0
    ):
        raise ValueError("previous_count must be a nonnegative integer or None")
    count = ledger.raw_count()
    if count > max_records:
        raise ValueError("ledger exceeds configured max_records; bounded PoC watch cannot continue")
    if count == 0 or count == previous_count:
        return count, None
    result = analyze_ledger(
        ledger, config, max_records=max_records,
        max_total_payload_bytes=max_total_payload_bytes,
    )
    return count, result

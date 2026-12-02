"""Bounded replay from durable MQTT L0 into the analysis engine."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from .engine import EngineConfig, EngineResult, run_batch
from .ledger_adapter import DECODER_VERSION, DecodedRecord, decode_record
from .report_store import PersistedReport, persist_report
from .storage import RawRecord, RawSnapshot, SQLiteLedger


@dataclass(frozen=True)
class BatchJobResult:
    analyzed: EngineResult
    persisted: PersistedReport
    raw_decode_errors: tuple[dict[str, str], ...]
    snapshot: RawSnapshot


@dataclass(frozen=True)
class ReplayResult:
    analyzed: EngineResult
    raw_event_ids: tuple[str, ...]
    raw_decode_errors: tuple[dict[str, str], ...]
    snapshot: RawSnapshot


def replay_ledger(
    ledger: SQLiteLedger,
    config: EngineConfig,
    *,
    max_records: int,
    max_total_payload_bytes: int,
    snapshot: RawSnapshot | None = None,
    decoder: Callable[[RawRecord], DecodedRecord] = decode_record,
) -> ReplayResult:
    """Analyze a fixed, bounded L0 snapshot without writing results or labels."""
    if not isinstance(max_records, int) or isinstance(max_records, bool) or max_records < 1:
        raise ValueError("max_records must be a positive integer")
    if (not isinstance(max_total_payload_bytes, int) or isinstance(max_total_payload_bytes, bool)
            or max_total_payload_bytes < 1):
        raise ValueError("max_total_payload_bytes must be a positive integer")
    if snapshot is None:
        snapshot = ledger.raw_snapshot()
    if snapshot.record_count > max_records:
        raise ValueError("ledger snapshot exceeds configured max_records")
    if snapshot.total_payload_bytes > max_total_payload_bytes:
        raise ValueError("ledger snapshot exceeds configured max_total_payload_bytes")
    raw_measurements = []
    raw_ids: list[str] = []
    decode_errors: list[dict[str, str]] = []
    for record in ledger.iter_raw(through_rowid=snapshot.high_watermark):
        if len(raw_ids) >= max_records:
            raise ValueError("ledger snapshot exceeds configured max_records")
        raw_ids.append(record.event_id)
        decoded = decoder(record)
        if decoded.event_id != record.event_id:
            raise ValueError("decoder changed raw event ID")
        if decoded.measurement is None:
            decode_errors.append({"event_id": record.event_id, "code": decoded.error or "unknown_decode_error"})
        else:
            raw_measurements.append(decoded.measurement)
    result = run_batch(raw_measurements, config)
    return ReplayResult(result, tuple(raw_ids), tuple(decode_errors), snapshot)


def analyze_ledger(
    ledger: SQLiteLedger,
    config: EngineConfig,
    *,
    max_records: int,
    max_total_payload_bytes: int,
    decoder: Callable[[RawRecord], DecodedRecord] = decode_record,
    decoder_version: str | None = None,
    snapshot: RawSnapshot | None = None,
) -> BatchJobResult:
    """Replay a finite L0 snapshot; replace `decoder` for the real gateway schema.

    Both limits are mandatory so the in-memory PoC cannot silently consume an
    unbounded historical ledger on an 8 GB Jetson. The L0 high watermark and
    byte counts come from one SQL snapshot before any payload is read.
    """

    if decoder_version is None:
        if decoder is not decode_record:
            raise ValueError("custom decoder requires an explicit decoder_version")
        decoder_version = DECODER_VERSION
    replay = replay_ledger(
        ledger, config, max_records=max_records,
        max_total_payload_bytes=max_total_payload_bytes, decoder=decoder,
        snapshot=snapshot,
    )
    persisted = persist_report(
        ledger, replay.analyzed, config=config, decoder_version=decoder_version,
        raw_event_ids=replay.raw_event_ids, raw_decode_errors=replay.raw_decode_errors,
    )
    return BatchJobResult(replay.analyzed, persisted, replay.raw_decode_errors, replay.snapshot)

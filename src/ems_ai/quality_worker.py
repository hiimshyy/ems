"""Arrival-order quality hints over versioned schema-only L1 pages.

This stage records only event-time reversals and configured arrival lateness.
It does not resolve duplicate/conflicting measurements, finalize buckets, or
emit operational anomalies. Those steps require an agreed revision policy.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path

from .engine import EngineConfig
from .storage import SQLiteLedger, WorkerQualityEventInput, WorkerStateUpdate


QUALITY_WORKER_VERSION = "quality-hints-v1"
QUALITY_STATE_VERSION = "quality-max-seen-v1"


@dataclass(frozen=True)
class QualityPageResult:
    worker_key: str
    cursor_rowid: int
    accepted: int
    rejected: int
    out_of_order: int
    late: int
    has_more_at_snapshot: bool
    register_frames_skipped: int = 0


def quality_worker_key(source_l1_key: str, config: EngineConfig) -> str:
    if not isinstance(source_l1_key, str) or not source_l1_key:
        raise ValueError("source_l1_key is required")
    identity = {
        "version": QUALITY_WORKER_VERSION,
        "source_l1_key": source_l1_key,
        "allowed_lateness_seconds": (
            config.allowed_lateness.total_seconds()
            if config.allowed_lateness is not None else None
        ),
        "code_sha256": sha256(Path(__file__).read_bytes()).hexdigest(),
    }
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":"),
                         allow_nan=False)
    return f"quality:{sha256(encoded.encode('utf-8')).hexdigest()}"


def _utc(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("L1 timestamp must be a UTC string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("L1 timestamp is invalid") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError("L1 timestamp must be UTC")
    return parsed.astimezone(timezone.utc)


def _text(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _stream_key(body: dict[str, object]) -> str:
    fields = ("source_id", "meter_id", "utility", "metric", "kind")
    parts = [body.get(field) for field in fields]
    if any(not isinstance(part, str) or not part for part in parts):
        raise ValueError("accepted L1 has an invalid stream identity")
    return json.dumps(parts, ensure_ascii=False, separators=(",", ":"))


def poll_quality_page(
    ledger: SQLiteLedger, source_l1_key: str, config: EngineConfig, *,
    max_page_records: int, max_page_body_bytes: int,
    max_output_records: int, max_total_output_bytes: int,
) -> QualityPageResult | None:
    """Advance one L1 page; quality hints and max-seen state commit together."""
    key = quality_worker_key(source_l1_key, config)
    source = ledger.get_worker_checkpoint(source_l1_key)
    if source is None:
        return None
    current = ledger.get_worker_checkpoint(key)
    after = current.cursor_rowid if current is not None else 0
    if after >= source.cursor_rowid:
        return None
    page = ledger.read_worker_l1_page(
        worker_key=source_l1_key, after_rowid=after,
        through_rowid=source.cursor_rowid,
        max_records=max_page_records, max_total_body_bytes=max_page_body_bytes,
    )
    if not page.items:
        return None
    previous: dict[str, datetime | None] = {}
    changed: set[str] = set()
    events: list[WorkerQualityEventInput] = []
    accepted = rejected = out_of_order = late = register_frames = 0
    for item in page.items:
        if item.status == "rejected":
            rejected += 1
            continue
        if item.body.get("validation_scope") == "register_frame":
            # Register frames carry no event timestamp; ordering hints need one.
            register_frames += 1
            continue
        accepted += 1
        stream = _stream_key(item.body)
        observed = _utc(item.body.get("observed_at"))
        received = _utc(item.body.get("received_at"))
        if stream not in previous:
            saved = ledger.get_worker_state(key, stream)
            if saved is not None and saved.state_version != QUALITY_STATE_VERSION:
                raise ValueError("quality state version differs from worker version")
            previous[stream] = (_utc(saved.body.get("max_seen_at"))
                                if saved is not None else None)
        maximum = previous[stream]
        if maximum is not None and observed < maximum:
            out_of_order += 1
            events.append(WorkerQualityEventInput(
                item.raw_event_id, "out_of_order",
                {"observed_at": _text(observed), "previous_max_observed_at": _text(maximum)},
            ))
        if (config.allowed_lateness is not None
                and received - observed > config.allowed_lateness):
            late += 1
            events.append(WorkerQualityEventInput(
                item.raw_event_id, "late",
                {"observed_at": _text(observed), "received_at": _text(received),
                 "allowed_lateness_seconds": config.allowed_lateness.total_seconds()},
            ))
        if maximum is None or observed > maximum:
            previous[stream] = observed
            changed.add(stream)
    states = [
        WorkerStateUpdate(stream, QUALITY_STATE_VERSION,
                          {"max_seen_at": _text(previous[stream])})
        for stream in sorted(changed)
    ]
    committed = ledger.commit_worker_l1_page(
        source_worker_key=source_l1_key, worker_key=key,
        expected_after_rowid=after, page=page,
        state_updates=states, quality_events=events,
        max_page_records=max_page_records, max_page_body_bytes=max_page_body_bytes,
        max_output_records=max_output_records,
        max_total_output_bytes=max_total_output_bytes,
    )
    return QualityPageResult(
        key, committed.cursor_rowid, accepted, rejected,
        out_of_order, late, page.has_more, register_frames,
    )

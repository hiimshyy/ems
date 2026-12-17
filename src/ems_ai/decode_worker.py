"""Bounded L0-to-L1 schema materialization for the draft gateway contract.

This stage is deliberately independent of event-time finalization. It does
not resolve duplicates, calculate consumption, or run AI inference. A later
worker can consume versioned L1 while preserving immutable L0 for replay.
"""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
from typing import Callable, Mapping

from .contract import CONTRACT_VERSION, Measurement, parse_measurement
from .engine import EngineConfig
from .ledger_adapter import decode_record, parse_json_object
from .storage import RawRecord, SQLiteLedger, WorkerL1Input, WorkerStateUpdate
from . import tram_tong_map, water_gas_map


DECODER_VERSION = "draft-l1-page-v6"
DECODER_SOURCE_FILES = ("contract.py", "ledger_adapter.py", "decode_worker.py",
                        "tram_tong_map.py", "water_gas_map.py")


@dataclass(frozen=True)
class DecodePageResult:
    worker_key: str
    cursor_rowid: int
    accepted: int
    rejected: int
    payload_bytes: int
    has_more_at_snapshot: bool


def decode_worker_key(config: EngineConfig) -> str:
    """Separate replays when the draft contract or effective registry changes."""
    source_hash = sha256()
    for name in DECODER_SOURCE_FILES:
        source_hash.update(name.encode("utf-8"))
        source_hash.update(b"\0")
        source_hash.update(sha256((Path(__file__).parent / name).read_bytes()).digest())
    registry = None if config.metric_registry is None else [
        {
            "key": [utility.value, metric, kind.value],
            "canonical_unit": spec.canonical_unit,
            "unit_factors": {unit: str(factor)
                             for unit, factor in sorted(spec.unit_factors.items())},
        }
        for (utility, metric, kind), spec in sorted(
            config.metric_registry.items(),
            key=lambda pair: (pair[0][0].value, pair[0][1], pair[0][2].value),
        )
    ]
    identity = {
        "decoder_version": DECODER_VERSION,
        "contract_version": CONTRACT_VERSION,
        "decoder_source_hash": source_hash.hexdigest(),
        "metric_registry": registry,
    }
    canonical = json.dumps(identity, sort_keys=True, ensure_ascii=False,
                           separators=(",", ":"), allow_nan=False)
    return f"decode:{sha256(canonical.encode('utf-8')).hexdigest()}"


def _utc_text(value):
    return value.isoformat().replace("+00:00", "Z") if value is not None else None


def _measurement_body(item: Measurement, normalization: str | None = None) -> dict[str, object]:
    body: dict[str, object] = {
        "validation_scope": "schema_only",
        "schema_version": item.schema_version,
        "measurement_id": item.measurement_id,
        "source_id": item.source_id,
        "meter_id": item.meter_id,
        "utility": item.utility.value,
        "metric": item.metric,
        "kind": item.kind.value,
        "value": str(item.value),
        "unit": item.unit,
        "observed_at": _utc_text(item.observed_at),
        "received_at": _utc_text(item.received_at),
        "interval_start": _utc_text(item.interval_start),
    }
    if normalization is not None:
        body["normalization"] = normalization
    return body


@dataclass(frozen=True)
class _RegisterMapper:
    """One register-frame topic: its mapper, cache stream key and cache state."""

    cache_key: str
    cache_state_version: str
    register_map_version: str
    map_frame: Callable[..., tram_tong_map.FrameMapping]
    cache_from_state: Callable[[Mapping[str, object]], tram_tong_map.RegisterCache]


_REGISTER_MAPPERS: dict[str, _RegisterMapper] = {
    tram_tong_map.TOPIC: _RegisterMapper(
        tram_tong_map.cache_stream_key(), tram_tong_map.CACHE_STATE_VERSION,
        tram_tong_map.REGISTER_MAP_VERSION, tram_tong_map.map_frame,
        tram_tong_map.RegisterCache.from_state_body,
    ),
    **{
        station.topic: _RegisterMapper(
            station.cache_stream_key(), water_gas_map.CACHE_STATE_VERSION,
            water_gas_map.REGISTER_MAP_VERSION, station.map_frame,
            station.cache_from_state_body,
        )
        for station in water_gas_map.STATIONS
    },
}


def _register_frame_output(record: RawRecord, cached: tram_tong_map.RegisterCache,
                           mapper: _RegisterMapper
                           ) -> tuple[str, dict[str, object], tram_tong_map.RegisterCache]:
    """Map one main-station frame; return (status, L1 body, updated cache).

    Every rejection goes through ``tram_tong_map.mark_rejected_frame``, which
    decides whether it marks a suspected data loss. The station only changes
    which ``map_frame`` reads the payload.
    """
    payload, error, normalization = parse_json_object(record)
    if error is not None or payload is None:
        body: dict[str, object] = {
            "stage": "decode", "issues": [{"code": error, "field": None}],
        }
        status = "rejected"
        cache = tram_tong_map.mark_rejected_frame(
            cached, code=error, received_at=record.received_at)
    else:
        mapped = mapper.map_frame(
            payload.payload, cached,
            raw_event_id=record.event_id, received_at=record.received_at,
        )
        cache = mapped.cache
        if mapped.error is not None:
            status = "rejected"
            cache = tram_tong_map.mark_rejected_frame(
                cache, code=mapped.error, received_at=record.received_at)
            body = {
                "stage": "gateway_mapping",
                "register_map_version": mapper.register_map_version,
                "issues": [{"code": mapped.error, "field": mapped.field}],
            }
        else:
            assert mapped.body is not None
            status = "accepted"
            body = {**mapped.body, "received_at": _utc_text(record.received_at)}
    if normalization is not None:
        body["normalization"] = normalization
    return status, body, cache


def poll_decode_page(
    ledger: SQLiteLedger, config: EngineConfig, *,
    max_page_records: int, max_page_payload_bytes: int,
    max_total_body_bytes: int,
) -> DecodePageResult | None:
    """Decode one snapshot page and atomically persist L1 plus its L0 cursor.

    Returns None only when there are no new L0 rows at the captured boundary.
    Unknown or invalid messages get a rejection record without copying payload.
    Oversized messages or outputs fail before the cursor advances.
    """
    key = decode_worker_key(config)
    checkpoint = ledger.get_worker_checkpoint(key)
    after = checkpoint.cursor_rowid if checkpoint is not None else 0
    snapshot = ledger.raw_snapshot()
    if after >= snapshot.high_watermark:
        return None
    page = ledger.read_raw_page(
        after_rowid=after, through_rowid=snapshot.high_watermark,
        max_records=max_page_records,
        max_total_payload_bytes=max_page_payload_bytes,
    )
    if not page.items:
        return None
    outputs: list[WorkerL1Input] = []
    accepted = 0
    # One word cache per register-frame topic, loaded on first use in this page.
    caches: dict[str, tram_tong_map.RegisterCache] = {}
    mappers_used: dict[str, _RegisterMapper] = {}
    changed_caches: set[str] = set()
    for raw_item in page.items:
        mapper = _REGISTER_MAPPERS.get(raw_item.record.topic)
        if mapper is not None:
            cache = caches.get(mapper.cache_key)
            if cache is None:
                saved = ledger.get_worker_state(key, mapper.cache_key)
                if saved is None:
                    cache = tram_tong_map.RegisterCache()
                elif saved.state_version != mapper.cache_state_version:
                    raise ValueError("register cache state version differs from mapper")
                else:
                    cache = mapper.cache_from_state(saved.body)
                caches[mapper.cache_key] = cache
                mappers_used[mapper.cache_key] = mapper
            status, body, updated = _register_frame_output(raw_item.record, cache, mapper)
            if updated != cache:
                caches[mapper.cache_key] = updated
                changed_caches.add(mapper.cache_key)
            if status == "accepted":
                accepted += 1
            outputs.append(WorkerL1Input(
                raw_item.rowid, raw_item.record.event_id, status, body,
            ))
            continue
        decoded = decode_record(raw_item.record)
        if decoded.error is not None:
            status = "rejected"
            if decoded.error == "payload_unmapped_register_frame":
                body = {
                    "stage": "gateway_mapping",
                    "issues": [{"code": decoded.error, "field": None}],
                    "payload_profile": decoded.payload_profile,
                }
            else:
                body = {
                    "stage": "decode", "issues": [{"code": decoded.error, "field": None}],
                }
            if decoded.normalization is not None:
                body["normalization"] = decoded.normalization
        else:
            assert decoded.measurement is not None
            parsed = parse_measurement(decoded.measurement,
                                       metric_registry=config.metric_registry)
            if parsed.measurement is None:
                status = "rejected"
                body = {
                    "stage": "schema_validation",
                    "issues": [{"code": issue.code, "field": issue.field}
                               for issue in parsed.issues],
                }
                if decoded.normalization is not None:
                    body["normalization"] = decoded.normalization
            else:
                status = "accepted"
                accepted += 1
                body = _measurement_body(parsed.measurement, decoded.normalization)
        outputs.append(WorkerL1Input(
            raw_item.rowid, raw_item.record.event_id, status, body,
        ))
    states = [
        WorkerStateUpdate(cache_key, mappers_used[cache_key].cache_state_version,
                          caches[cache_key].to_state_body())
        for cache_key in sorted(changed_caches)
    ]
    committed = ledger.commit_worker_page(
        worker_key=key, expected_after_rowid=after, page=page,
        state_updates=states, l1_records=outputs,
        max_page_records=max_page_records,
        max_page_payload_bytes=max_page_payload_bytes,
        max_output_records=max_page_records + len(states),
        max_total_body_bytes=max_total_body_bytes,
    )
    return DecodePageResult(
        key, committed.cursor_rowid, accepted, len(outputs) - accepted,
        page.total_payload_bytes, page.has_more,
    )

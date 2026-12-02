"""Import a bounded, offline MQTT message export into the append-only L0 ledger.

This format is a proposed interchange for IoT engineers, not a claim about the
gateway's live payload contract. It preserves message payload bytes exactly.
"""

from __future__ import annotations

from base64 import b64decode
from binascii import Error as Base64Error
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path

from .storage import RawInput, SQLiteLedger


@dataclass(frozen=True)
class ImportSummary:
    export_sha256: str
    records: int
    inserted: int
    already_present: int
    total_payload_bytes: int


@dataclass(frozen=True)
class _Message:
    topic: str
    payload: bytes
    qos: int
    retained: bool


def _unique_object_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def import_sample(
    ledger: SQLiteLedger,
    path: str | Path,
    *,
    max_records: int,
    max_export_bytes: int,
    max_total_payload_bytes: int,
) -> ImportSummary:
    """Validate the entire export before writing; retries use stable row IDs."""
    for name, value in (
        ("max_records", max_records),
        ("max_export_bytes", max_export_bytes),
        ("max_total_payload_bytes", max_total_payload_bytes),
    ):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{name} must be a positive integer")

    source = Path(path)
    if source.stat().st_size > max_export_bytes:
        raise ValueError("export exceeds max_export_bytes")
    raw_export = source.read_bytes()
    if len(raw_export) > max_export_bytes:
        raise ValueError("export exceeds max_export_bytes")
    lines = raw_export.splitlines()
    if not lines:
        raise ValueError("export contains no records")
    if len(lines) > max_records:
        raise ValueError("export exceeds max_records")

    messages: list[_Message] = []
    total_payload_bytes = 0
    for number, line in enumerate(lines, 1):
        try:
            document = json.loads(line.decode("utf-8"), object_pairs_hook=_unique_object_pairs)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"line {number}: invalid UTF-8 JSON") from exc
        except ValueError as exc:
            raise ValueError(f"line {number}: duplicate JSON key") from exc
        if not isinstance(document, dict) or set(document) != {"topic", "payload_b64", "qos", "retained"}:
            raise ValueError(f"line {number}: expected topic, payload_b64, qos, retained")
        topic = document["topic"]
        if not isinstance(topic, str) or not topic or any(ch in topic for ch in ("+", "#", "\x00")):
            raise ValueError(f"line {number}: invalid MQTT publish topic")
        encoded = document["payload_b64"]
        if not isinstance(encoded, str) or not encoded.isascii():
            raise ValueError(f"line {number}: payload_b64 must be ASCII base64")
        try:
            payload = b64decode(encoded, validate=True)
        except Base64Error as exc:
            raise ValueError(f"line {number}: invalid payload_b64") from exc
        qos = document["qos"]
        if isinstance(qos, bool) or not isinstance(qos, int) or qos not in (0, 1, 2):
            raise ValueError(f"line {number}: qos must be 0, 1, or 2")
        retained = document["retained"]
        if not isinstance(retained, bool):
            raise ValueError(f"line {number}: retained must be boolean")
        total_payload_bytes += len(payload)
        if total_payload_bytes > max_total_payload_bytes:
            raise ValueError("export exceeds max_total_payload_bytes")
        messages.append(_Message(topic, payload, qos, retained))

    digest = sha256(raw_export).hexdigest()
    outcomes = ledger.append_raw_batch([
        RawInput(
            message.payload, event_id=f"offline-sample-v1:{digest}:{number}",
            topic=message.topic, qos=message.qos, retained=message.retained,
        )
        for number, message in enumerate(messages, 1)
    ], max_records=max_records)
    inserted = sum(outcome.inserted for outcome in outcomes)
    return ImportSummary(digest, len(messages), inserted, len(messages) - inserted, total_payload_bytes)

"""Decode preserved MQTT L0 records into the draft contract without mutation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterator

from .contract import DuplicateJSONObjectKey, RawMeasurement
from .storage import RawRecord, SQLiteLedger


DECODER_VERSION = "draft_mqtt_register_frame_v1"
TRAILING_COMMA_TOPIC = "iwoclouddat/DAT/DAT_COMMON_0000/F06265036767/r"
_REGISTER_PROFILE_FIELD_LIMIT = 256


@dataclass(frozen=True)
class DecodedRecord:
    event_id: str
    measurement: RawMeasurement | None
    error: str | None
    normalization: str | None = None
    payload_profile: dict[str, object] | None = None


def _strip_json_trailing_commas(payload: str) -> str:
    """Remove commas before closing braces/brackets outside JSON strings."""
    output: list[str] = []
    in_string = False
    escaped = False
    index = 0
    while index < len(payload):
        current = payload[index]
        if in_string:
            output.append(current)
            if escaped:
                escaped = False
            elif current == "\\":
                escaped = True
            elif current == '"':
                in_string = False
        elif current == '"':
            in_string = True
            output.append(current)
        elif current == ",":
            lookahead = index + 1
            while lookahead < len(payload) and payload[lookahead] in " \t\r\n":
                lookahead += 1
            if lookahead >= len(payload) or payload[lookahead] not in "}]":
                output.append(current)
        else:
            output.append(current)
        index += 1
    return "".join(output)


def _construct_measurement(payload: str, record: RawRecord) -> tuple[RawMeasurement | None, str | None]:
    try:
        return RawMeasurement(payload, record.received_at, record.event_id), None
    except DuplicateJSONObjectKey:
        return None, "payload_duplicate_json_key"
    except RecursionError:
        return None, "payload_excessive_nesting"
    except (ValueError, TypeError):
        return None, "payload_not_json_object"


def _register_frame_profile(record: RawRecord, measurement: RawMeasurement) -> dict[str, object] | None:
    """Identify the confirmed register-object shape without assigning meaning."""
    if record.topic != TRAILING_COMMA_TOPIC:
        return None
    payload = measurement.payload
    metadata = ("type", "ADDR", "sign")
    if any(not isinstance(payload.get(name), str) for name in metadata):
        return None
    keys = tuple(payload)
    register_fields = [
        key for key, value in payload.items()
        if (isinstance(key, str) and key.startswith("a")
            and key[1:].isascii() and key[1:].isdigit()
            and isinstance(value, int) and not isinstance(value, bool))
    ]
    if not register_fields or len(register_fields) + len(metadata) != len(keys):
        return None
    preview = sorted(register_fields)[:_REGISTER_PROFILE_FIELD_LIMIT]
    preview = [name[:128] for name in preview]
    return {
        "format": "unmapped_register_object",
        "metadata_fields": list(metadata),
        "register_field_count": len(register_fields),
        "register_fields_preview": preview,
        "register_fields_truncated": (
            len(register_fields) > _REGISTER_PROFILE_FIELD_LIMIT
            or any(len(name) > 128 for name in register_fields)
        ),
    }


def parse_json_object(record: RawRecord) -> tuple[RawMeasurement | None, str | None, str | None]:
    """Parse L0 bytes into a strict JSON object: (object, error, normalization).

    Trailing commas are removed in memory only for the confirmed topic; the
    stored L0 bytes are never modified.
    """
    try:
        payload_text = record.payload.decode("utf-8")
    except UnicodeDecodeError:
        return None, "payload_not_utf8", None
    measurement, error = _construct_measurement(payload_text, record)
    normalization = None
    if error == "payload_not_json_object" and record.topic == TRAILING_COMMA_TOPIC:
        normalized = _strip_json_trailing_commas(payload_text)
        if normalized != payload_text:
            measurement, error = _construct_measurement(normalized, record)
            if error is None:
                normalization = "trailing_commas_removed"
    return measurement, error, normalization


def decode_record(record: RawRecord) -> DecodedRecord:
    """Return a rejected record instead of crashing on unknown gateway payloads.

    The MQTT wire bytes remain in the ledger. A future gateway-specific mapper
    can replace this draft JSON decoder and replay the same L0 history.
    """

    measurement, error, normalization = parse_json_object(record)
    if error == "payload_not_utf8":
        return DecodedRecord(record.event_id, None, error)
    if error is None and measurement is not None:
        profile = _register_frame_profile(record, measurement)
        if profile is not None:
            return DecodedRecord(record.event_id, None,
                                 "payload_unmapped_register_frame",
                                 normalization, profile)
    return DecodedRecord(record.event_id, measurement, error, normalization)


def iter_decoded(ledger: SQLiteLedger) -> Iterator[DecodedRecord]:
    for record in ledger.iter_raw():
        yield decode_record(record)

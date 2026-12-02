"""Bounded, value-free structural profile of captured MQTT L0 messages.

This is a diagnostic for negotiating the gateway data contract, not a decoder
or a claim that gateway messages are JSON measurements.
"""

from __future__ import annotations

import json
from typing import Any

from .contract import reject_duplicate_object_keys
from .storage import SQLiteLedger


def _json_type(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    return "object"


def _reject_non_json_constant(value: str) -> None:
    raise ValueError(f"non-JSON numeric constant: {value}")


def profile_ledger(
    ledger: SQLiteLedger, *, max_records: int, max_payload_bytes: int
) -> dict[str, Any]:
    """Profile a finite L0 snapshot without emitting any payload values.

    An oversized payload is counted but never decoded. The caller must set
    explicit limits for both record count and bytes parsed per payload.
    """
    for name, value in (("max_records", max_records), ("max_payload_bytes", max_payload_bytes)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{name} must be a positive integer")

    topics: dict[str, dict[str, Any]] = {}
    count = 0
    for record in ledger.iter_raw():
        if count >= max_records:
            raise ValueError("ledger snapshot exceeds configured max_records")
        count += 1
        topic = topics.setdefault(record.topic, {
            "messages": 0,
            "qos_counts": {"0": 0, "1": 0, "2": 0},
            "retained_messages": 0,
            "mqtt_dup_flag_counts": {"true": 0, "false": 0, "unknown": 0},
            "payload_format_counts": {
                "json": 0, "invalid_json": 0, "non_utf8": 0, "oversize": 0,
            },
            "json_root_types": {},
            "object_fields": {},
        })
        topic["messages"] += 1
        topic["qos_counts"][str(record.qos)] += 1
        topic["retained_messages"] += int(record.retained)
        topic["mqtt_dup_flag_counts"][
            "unknown" if record.dup is None else "true" if record.dup else "false"
        ] += 1
        if len(record.payload) > max_payload_bytes:
            topic["payload_format_counts"]["oversize"] += 1
            continue
        try:
            decoded = record.payload.decode("utf-8")
        except UnicodeDecodeError:
            topic["payload_format_counts"]["non_utf8"] += 1
            continue
        try:
            body = json.loads(
                decoded, parse_constant=_reject_non_json_constant,
                object_pairs_hook=reject_duplicate_object_keys,
            )
        except (ValueError, TypeError, RecursionError):
            topic["payload_format_counts"]["invalid_json"] += 1
            continue
        topic["payload_format_counts"]["json"] += 1
        root_type = _json_type(body)
        topic["json_root_types"][root_type] = topic["json_root_types"].get(root_type, 0) + 1
        if isinstance(body, dict):
            for field, value in body.items():
                topic["object_fields"].setdefault(field, set()).add(_json_type(value))

    for topic in topics.values():
        topic["json_root_types"] = dict(sorted(topic["json_root_types"].items()))
        topic["object_fields"] = {
            field: sorted(types)
            for field, types in sorted(topic["object_fields"].items())
        }
    return {"raw_records": count, "topics": dict(sorted(topics.items()))}

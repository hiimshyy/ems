"""Build a bounded, clearly synthetic three-utility L0 benchmark fixture.

This is for repeatable resource measurement only. It is not representative of
plant demand, gateway payloads, data quality, or Jetson capacity by itself.
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

from .config import load_engine_config, parse_engine_config
from .contract import CONTRACT_VERSION
from .storage import RawInput, SQLiteLedger


@dataclass(frozen=True)
class FixtureSummary:
    records: int
    total_payload_bytes: int
    streams: int
    steps: int
    synthetic: bool = True


def _positive(name: str, value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer")


def generate_synthetic_load(
    template_path: str | Path,
    database_path: str | Path,
    config_output_path: str | Path,
    *,
    start: datetime,
    steps: int,
    copies: int,
    max_records: int,
    max_total_payload_bytes: int,
) -> FixtureSummary:
    """Copy synthetic stream plans, generate messages, then write new files."""
    for name, value in (("steps", steps), ("copies", copies),
                        ("max_records", max_records),
                        ("max_total_payload_bytes", max_total_payload_bytes)):
        _positive(name, value)
    if steps < 4:
        raise ValueError("steps must be at least 4 for this fixture")
    if not isinstance(start, datetime) or start.tzinfo is None or start.utcoffset() != timedelta(0):
        raise ValueError("start must be a timezone-aware UTC datetime")
    template = Path(template_path)
    db_path = Path(database_path)
    config_path = Path(config_output_path)
    if db_path.resolve() == config_path.resolve():
        raise ValueError("database and config output paths must differ")
    if db_path.exists() or config_path.exists():
        raise ValueError("synthetic outputs must not already exist")
    original = load_engine_config(template)
    document = json.loads(template.read_text(encoding="utf-8"))
    source_streams = document["streams"]
    if {stream["utility"] for stream in source_streams} != {"electric", "water", "gas"}:
        raise ValueError("synthetic template must contain Electric, Water and Gas")
    if any(not stream["source_id"].startswith("synthetic-") for stream in source_streams):
        raise ValueError("synthetic template must use synthetic- source IDs")
    width = original.bucket_width
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    if (start - epoch) % width != timedelta(0):
        raise ValueError("start must align to the configured bucket width")
    expected = len(source_streams) * copies * steps
    if expected > max_records:
        raise ValueError("fixture exceeds max_records")

    generated = deepcopy(document)
    generated["allowed_lateness_seconds"] = None  # historical fixture, not a live latency test
    generated["streams"] = []
    messages: list[RawInput] = []
    total_payload_bytes = 0
    for copy_index in range(copies):
        for stream_index, source in enumerate(source_streams):
            stream = deepcopy(source)
            stream["meter_id"] = f'{source["meter_id"]}-synthetic-{copy_index + 1:04d}'
            if "condition" in stream:
                reference_end = start + width * max(3, steps // 4)
                stream["condition"]["reference_start"] = start.isoformat().replace("+00:00", "Z")
                stream["condition"]["reference_end"] = reference_end.isoformat().replace("+00:00", "Z")
            generated["streams"].append(stream)
            representation = stream["representation"]
            kind = {"instant": "instant", "counter_delta": "counter",
                    "interval_total": "interval"}[representation]
            for step in range(steps):
                bucket_start = start + width * step
                if kind == "instant":
                    observed_at = bucket_start + width / 2
                    value = 36 if step and step % 50 == 0 else 20 + step % 5
                elif kind == "counter":
                    observed_at = bucket_start
                    value = 1000 + 2 * step + step // 24
                else:
                    observed_at = bucket_start + width
                    value = 5 + step % 3
                payload = {
                    "schema_version": CONTRACT_VERSION,
                    "measurement_id": f"synthetic-load-{copy_index}-{stream_index}-{step}",
                    "source_id": stream["source_id"], "meter_id": stream["meter_id"],
                    "utility": stream["utility"], "metric": stream["metric"],
                    "kind": kind, "value": value, "unit": stream["unit"],
                    "observed_at": observed_at.isoformat().replace("+00:00", "Z"),
                    "synthetic_benchmark": True,
                }
                if kind == "interval":
                    payload["interval_start"] = bucket_start.isoformat().replace("+00:00", "Z")
                encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                total_payload_bytes += len(encoded)
                if total_payload_bytes > max_total_payload_bytes:
                    raise ValueError("fixture exceeds max_total_payload_bytes")
                event_id = f"synthetic-load-v1:{copy_index}:{stream_index}:{step}"
                topic = f'synthetic/{stream["utility"]}/{stream["meter_id"]}'
                messages.append(RawInput(encoded, event_id=event_id, topic=topic))

    parse_engine_config(generated)
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(json.dumps(generated, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    ledger = SQLiteLedger(db_path)
    ledger.append_raw_batch(messages, max_records=max_records)
    return FixtureSummary(len(messages), total_payload_bytes, len(generated["streams"]), steps)

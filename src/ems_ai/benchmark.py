"""Read-only timing probe for a fixed L0 analysis snapshot.

Results describe this machine and this captured workload only. They are not
Jetson capacity or EMS latency commitments until run on the target device.
"""

from __future__ import annotations

import platform
from hashlib import sha256
import json
from pathlib import Path
import sys
from time import perf_counter, process_time
from typing import Any

from . import __version__
from .batch_job import replay_ledger
from .ledger_adapter import DECODER_VERSION
from .engine import EngineConfig, config_to_jsonable
from .report_store import engine_code_hash
from .storage import SQLiteLedger


def _linux_memory_bytes() -> dict[str, int | None]:
    result: dict[str, int | None] = {"rss_bytes": None, "process_peak_rss_bytes": None}
    if sys.platform != "linux":
        return result
    try:
        for line in Path("/proc/self/status").read_text(encoding="ascii").splitlines():
            name, separator, value = line.partition(":")
            if not separator or name not in {"VmRSS", "VmHWM"}:
                continue
            kilobytes = int(value.strip().split()[0])
            result["rss_bytes" if name == "VmRSS" else "process_peak_rss_bytes"] = kilobytes * 1024
    except (OSError, ValueError, IndexError):
        pass
    return result


def benchmark_ledger(
    ledger: SQLiteLedger,
    config: EngineConfig,
    *,
    max_records: int,
    max_total_payload_bytes: int,
    iterations: int,
) -> dict[str, Any]:
    """Repeat replay of one snapshot without writing reports or labels."""
    if isinstance(iterations, bool) or not isinstance(iterations, int) or iterations < 1:
        raise ValueError("iterations must be a positive integer")
    snapshot = ledger.raw_snapshot()
    if snapshot.record_count == 0:
        raise ValueError("benchmark requires at least one L0 record")
    encoded_config = json.dumps(
        config_to_jsonable(config), sort_keys=True, ensure_ascii=False,
        separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    config_sha256 = sha256(encoded_config).hexdigest()
    runs: list[dict[str, Any]] = []
    input_ids_sha256: str | None = None
    for _ in range(iterations):
        start_wall = perf_counter()
        start_cpu = process_time()
        replay = replay_ledger(
            ledger, config, max_records=max_records,
            max_total_payload_bytes=max_total_payload_bytes, snapshot=snapshot,
        )
        cpu_seconds = process_time() - start_cpu
        wall_seconds = perf_counter() - start_wall
        if len(replay.raw_event_ids) != snapshot.record_count:
            raise RuntimeError("benchmark snapshot changed during replay")
        digest = sha256()
        for event_id in replay.raw_event_ids:
            digest.update(event_id.encode("utf-8"))
            digest.update(b"\0")
        current_input_ids_sha256 = digest.hexdigest()
        if input_ids_sha256 is None:
            input_ids_sha256 = current_input_ids_sha256
        elif input_ids_sha256 != current_input_ids_sha256:
            raise RuntimeError("benchmark input IDs changed between runs")
        runs.append({
            "wall_seconds": wall_seconds,
            "cpu_seconds": cpu_seconds,
            "decoded_measurements": replay.analyzed.raw_count,
            "raw_decode_errors": len(replay.raw_decode_errors),
            "rejected_measurements": len(replay.analyzed.rejected),
            **_linux_memory_bytes(),
        })
    return {
        "platform": {"system": platform.system(), "machine": platform.machine(),
                     "python": platform.python_version()},
        "engine_version": __version__,
        "engine_code_hash": engine_code_hash(),
        "config_sha256": config_sha256,
        "input_event_ids_sha256": input_ids_sha256,
        "decoder_version": DECODER_VERSION,
        "snapshot": {"raw_records": snapshot.record_count,
                     "total_payload_bytes": snapshot.total_payload_bytes,
                     "largest_payload_bytes": snapshot.largest_payload_bytes},
        "memory_note": "Linux process_peak_rss_bytes is process lifetime high-water mark; null when unavailable",
        "runs": runs,
    }

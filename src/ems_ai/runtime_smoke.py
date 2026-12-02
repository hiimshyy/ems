"""Offline three-utility runtime smoke test for a target Python environment.

The generated workload is synthetic. A successful run checks packaging and
local pipeline wiring, not live MQTT, real EMS accuracy, or Jetson capacity.
"""

from __future__ import annotations

from datetime import datetime
from importlib import resources
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from typing import Any

from .benchmark import benchmark_ledger
from .config import load_engine_config
from .storage import SQLiteLedger
from .synthetic_load import generate_synthetic_load
from .watch_job import poll_durable_analysis


def smoke_test_runtime(
    template: str | Path | None,
    work_dir: str | Path,
    *,
    start: datetime,
    steps: int,
    copies: int,
    max_records: int,
    max_total_payload_bytes: int,
    iterations: int,
) -> dict[str, Any]:
    """Exercise the installed pipeline in disposable storage under work_dir."""
    work = Path(work_dir)
    if not work.is_dir():
        raise ValueError("work_dir must be an existing writable directory")
    if isinstance(iterations, bool) or not isinstance(iterations, int) or iterations < 1:
        raise ValueError("iterations must be a positive integer")
    disk_free_before = shutil.disk_usage(work).free
    with TemporaryDirectory(prefix="ems-ai-smoke-", dir=work) as directory:
        root = Path(directory)
        db = root / "smoke.sqlite"
        config_path = root / "smoke-config.json"
        if template is None:
            resource = resources.files("ems_ai").joinpath("fixtures", "synthetic-config.json")
            with resources.as_file(resource) as packaged_template:
                fixture = generate_synthetic_load(
                    packaged_template, db, config_path, start=start, steps=steps,
                    copies=copies, max_records=max_records,
                    max_total_payload_bytes=max_total_payload_bytes,
                )
        else:
            fixture = generate_synthetic_load(
                template, db, config_path, start=start, steps=steps, copies=copies,
                max_records=max_records,
                max_total_payload_bytes=max_total_payload_bytes,
            )
        config = load_engine_config(config_path)
        plans = tuple(config.plans.values())
        if not (any(plan.threshold_rules or plan.baseline for plan in plans)
                and any(plan.forecast for plan in plans)
                and any(plan.condition for plan in plans)):
            raise RuntimeError("smoke template must exercise anomaly, forecast, and condition")
        ledger = SQLiteLedger(db)
        usage = ledger.raw_usage()
        if (usage.record_count != fixture.records
                or usage.total_payload_bytes != fixture.total_payload_bytes):
            raise RuntimeError("L0 usage differs from generated fixture")
        benchmark = benchmark_ledger(
            ledger, config, max_records=max_records,
            max_total_payload_bytes=max_total_payload_bytes, iterations=iterations,
        )
        first = poll_durable_analysis(
            ledger, config, max_records=max_records,
            max_total_payload_bytes=max_total_payload_bytes, queue_results=True,
        )
        if first is None or first.delivery is None:
            raise RuntimeError("first smoke analysis did not persist and queue results")
        analyzed = first.analyzed
        utilities = {item.stream.utility.value for item in analyzed.analyzed.streams}
        if utilities != {"electric", "water", "gas"}:
            raise RuntimeError("smoke analysis did not cover all three utilities")
        if any(item.status != "ok" for item in analyzed.analyzed.streams):
            raise RuntimeError("synthetic smoke produced an unavailable or empty stream")
        if not (any(item.threshold_detections or item.baseline_detections
                    for item in analyzed.analyzed.streams)
                and any(item.forecast is not None for item in analyzed.analyzed.streams)
                and any(item.condition is not None for item in analyzed.analyzed.streams)):
            raise RuntimeError("smoke analysis did not exercise every AI capability")
        if analyzed.snapshot.record_count != fixture.records:
            raise RuntimeError("analysis snapshot differs from generated fixture")
        if ledger.get_document("results", analyzed.persisted.report_id) is None:
            raise RuntimeError("analysis report was not persisted")
        reopened = SQLiteLedger(db)
        if poll_durable_analysis(
            reopened, config, max_records=max_records,
            max_total_payload_bytes=max_total_payload_bytes, queue_results=True,
        ) is not None:
            raise RuntimeError("completed snapshot was replayed after reopening SQLite")
        if reopened.pending_delivery_count() != 1:
            raise RuntimeError("draft result outbox does not contain one pending item")
        db_bytes = db.stat().st_size
        disk_free_after_write = shutil.disk_usage(work).free
        return {
            "status": "passed",
            "scope": "offline_synthetic_pipeline_only",
            "synthetic": True,
            "fixture": {"raw_records": fixture.records,
                        "total_payload_bytes": fixture.total_payload_bytes,
                        "streams": fixture.streams, "steps": fixture.steps},
            "analysis": {
                "report_id": analyzed.persisted.report_id,
                "rule_labels": len(analyzed.persisted.label_ids),
                "stream_statuses": [
                    {"utility": item.stream.utility.value,
                     "meter_id": item.stream.meter_id, "status": item.status,
                     "forecast_status": item.forecast.status if item.forecast else None,
                     "condition_status": item.condition.status if item.condition else None}
                    for item in analyzed.analyzed.streams
                ],
                "draft_delivery_id": first.delivery.identifier,
                "restart_skipped_completed_snapshot": True,
            },
            "storage": {"sqlite_main_file_bytes": db_bytes,
                        "free_bytes_before": disk_free_before,
                        "free_bytes_after_write": disk_free_after_write},
            "benchmark": benchmark,
        }

"""One complete, invented pipeline configuration and helpers shared by the pipeline tests.

All numbers are test values, not proposals for the plant.
"""

from __future__ import annotations

from pathlib import Path
import sys
import tempfile


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from ems_ai.bucket_detector import BucketRobustZDetector  # noqa: E402
from ems_ai.cleaning import CleaningStats, iter_clean_csv  # noqa: E402
from ems_ai.pipeline_config import PipelineConfig, parse_pipeline_config  # noqa: E402
from ems_ai.tramtong_buckets import build_buckets  # noqa: E402
from synthetic_tramtong import write_csv  # noqa: E402


LOAD = ["average_current_a", "total_active_power_kw", "total_apparent_power_kva"]
COUNTERS = ["active_energy_import_kwh", "active_energy_export_kwh"]

CONFIG_BODY = {
    "config_id": "test-config-1",
    "cleaning": {
        "gap_seconds": 60.0, "pf_min_current_a": 1.0, "exclude_backlog": True,
        "phase_sum_tolerance": 0.01, "phase_sum_min_kw": 0.3, "counter_max_power_kw": 2000.0,
        "frozen_metrics": ["daily_max_active_power_kw"],
    },
    "buckets": {
        "bucket_seconds": 900, "reference_rows_per_bucket": 30, "min_bucket_coverage": 0.5,
        "metrics": LOAD, "energy_counters": COUNTERS,
    },
    "detector": {
        "detector_id": "bucket_robust_z", "model_version": "test-bucket-z-1", "metrics": LOAD,
        "lookback_buckets": 96, "min_history_buckets": 24, "max_gap_buckets": 2,
        "watch_score": 3.5, "medium_score": 6.0, "high_score": 10.0,
        "persist_buckets": 2, "same_direction": True,
        "min_scale_absolute": {"average_current_a": 0.5, "total_active_power_kw": 0.3,
                               "total_apparent_power_kva": 0.3},
        "min_scale_relative": 0.05, "flatline_metrics": LOAD, "flatline_seconds": 600.0,
        "flatline_severity": "medium",
    },
    "grouping": {
        "source_id": "SRC-TEST", "meter_id": "meter_test", "utility": "electric",
        "ruleset_id": "test-grouping-1", "episode_gap_seconds": 3600.0,
        "incident_gap_seconds": 3600.0, "report_min_severity": "medium",
    },
}


def config(**sections: dict) -> PipelineConfig:
    body = {key: ({**value, **sections[key]} if key in sections else value)
            for key, value in CONFIG_BODY.items()}
    return parse_pipeline_config(body)


def run_rows(rows, cfg: PipelineConfig | None = None):
    """Rows -> (cleaned stats, buckets, detections) through the whole S2..S4 chain."""
    cfg = cfg or config()
    with tempfile.TemporaryDirectory() as directory:
        path = write_csv(Path(directory) / "s.csv", rows)
        stats = CleaningStats()
        metrics = list(dict.fromkeys([*cfg.buckets.metrics, *cfg.buckets.energy_counters]))
        cleaned = list(iter_clean_csv(path, metrics, cfg.cleaning, stats,
                                      max_rows=1_000_000, strict_order=True))
    buckets = list(build_buckets(cleaned, cfg.buckets, cfg.cleaning))
    detections = BucketRobustZDetector(cfg.detector, cfg.cleaning).score(buckets)
    return stats, buckets, detections

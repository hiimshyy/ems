"""Behavioral tests for system-level detection with noisy EMS time series."""

from __future__ import annotations

import unittest
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.anomaly import (
    BaselineConfig,
    Observation,
    SeverityBands,
    ThresholdRule,
    detect_baseline_residuals,
    detect_thresholds,
)
from ems_ai.condition import ConditionConfig, monitor_system_condition


START = datetime(2026, 10, 1, tzinfo=timezone.utc)


def obs(minutes: int, value: float | None, quality: str = "valid") -> Observation:
    return Observation(START + timedelta(minutes=minutes), value, quality)  # type: ignore[arg-type]


class ThresholdTests(unittest.TestCase):
    def test_boundaries_severity_and_quality_are_distinct(self) -> None:
        rule = ThresholdRule(
            rule_id="engineering-pressure-range",
            version="rules-2026-10-01",
            lower=5,
            upper=15,
            scale=2,
            severity=SeverityBands(medium_at=2, high_at=4),
        )
        readings = [
            obs(0, 5),
            obs(1, 15),
            obs(2, 3),
            obs(3, 25),
            obs(4, 100, "invalid"),
            obs(5, 0),
            obs(5, 10),
        ]
        results = detect_thresholds(readings, rule)
        self.assertEqual([item.status for item in results], [
            "normal", "normal", "anomaly", "anomaly", "data_quality", "data_quality"
        ])
        self.assertEqual(results[2].event_type, "threshold_low")
        self.assertEqual(results[2].score, 1)
        self.assertEqual(results[2].severity, "low")
        self.assertEqual(results[3].severity, "high")
        self.assertEqual(results[3].evidence["rule_id"], rule.rule_id)
        self.assertEqual(results[3].model_version, rule.version)
        self.assertEqual(results[4].evidence["issue"], "quality_invalid")
        self.assertEqual(results[5].evidence["issue"], "duplicate_timestamp")
        self.assertIsNone(results[5].score)

    def test_rule_requires_engineering_configuration_and_aware_timestamps(self) -> None:
        with self.assertRaises(ValueError):
            ThresholdRule("r", "v", 0, SeverityBands(2, 4), upper=10)
        rule = ThresholdRule("r", "v", 1, SeverityBands(2, 4), upper=10)
        with self.assertRaises(ValueError):
            detect_thresholds([Observation(datetime(2026, 1, 1), 11)], rule)

    def test_malformed_numeric_value_is_data_quality_not_anomaly(self) -> None:
        rule = ThresholdRule("r", "v", 1, SeverityBands(2, 4), upper=10)
        bad = Observation(START, "99")  # type: ignore[arg-type]
        result = detect_thresholds([bad], rule)[0]
        self.assertEqual(result.status, "data_quality")
        self.assertEqual(result.evidence["issue"], "non_finite_or_missing_value")


class BaselineTests(unittest.TestCase):
    def test_causal_warmup_and_robust_deviation(self) -> None:
        config = BaselineConfig(
            version="median-mad-v1",
            lookback=5,
            min_history=3,
            score_threshold=3,
            min_scale=1,
            severity=SeverityBands(medium_at=5, high_at=8),
        )
        readings = [obs(0, 10), obs(1, 10), obs(2, 10), obs(3, 10), obs(4, 20)]
        results = detect_baseline_residuals(readings, config)
        self.assertEqual([item.status for item in results], [
            "insufficient_data", "insufficient_data", "insufficient_data", "normal", "anomaly"
        ])
        self.assertEqual(results[4].evidence["baseline_median"], 10)
        self.assertEqual(results[4].evidence["history_count"], 4)
        self.assertEqual(results[4].score, 10)
        self.assertEqual(results[4].severity, "high")
        self.assertEqual(results[4].window_start, readings[0].timestamp)

    def test_duplicate_and_bad_values_do_not_enter_history(self) -> None:
        config = BaselineConfig(
            version="v1", lookback=4, min_history=3,
            score_threshold=3, min_scale=1,
            severity=SeverityBands(medium_at=4, high_at=7),
        )
        readings = [
            obs(0, 10), obs(1, 10), obs(2, 999), obs(2, 999),
            obs(3, 999, "estimated"), obs(4, 10), obs(5, 20),
        ]
        results = detect_baseline_residuals(readings, config)
        self.assertEqual(results[2].status, "data_quality")
        self.assertEqual(results[3].status, "data_quality")
        self.assertEqual(results[4].status, "insufficient_data")
        self.assertEqual(results[5].status, "anomaly")
        self.assertEqual(results[5].evidence["history_count"], 3)
        self.assertEqual(results[5].evidence["baseline_median"], 10)


class ConditionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.reference = [obs(i * 15, 10) for i in range(12)]

    def config(self, **kwargs: object) -> ConditionConfig:
        values: dict[str, object] = {
            "version": "condition-v1",
            "window": timedelta(hours=1),
            "expected_interval": timedelta(minutes=15),
            "persistence_windows": 2,
            "min_coverage": 1,
            "min_reference": 8,
            "min_scale": 1,
            "shift_threshold": 3,
            "severity": SeverityBands(medium_at=5, high_at=8),
        }
        values.update(kwargs)
        return ConditionConfig(**values)  # type: ignore[arg-type]

    def recent(self, values: list[float | None], first_minute: int = 375) -> list[Observation]:
        return [obs(first_minute + index * 15, value) for index, value in enumerate(values)]

    def test_persistent_level_shift_is_system_change(self) -> None:
        readings = self.recent([20] * 8)
        result = monitor_system_condition(self.reference, readings, self.config())
        self.assertEqual(result.status, "change")
        self.assertEqual(result.event_type, "persistent_system_shift")
        self.assertEqual(result.investigation_priority, "high")
        self.assertEqual(result.score, 10)
        self.assertEqual(result.evidence["direction"], "increase")
        self.assertEqual(result.evidence["window_medians"], [20, 20])
        self.assertEqual(result.evidence["window_coverage"], [1, 1])
        self.assertEqual(result.model_version, "condition-v1")

    def test_single_changed_window_only_watches(self) -> None:
        result = monitor_system_condition(
            self.reference, self.recent([10] * 4 + [20] * 4), self.config()
        )
        self.assertEqual(result.status, "watch")
        self.assertEqual(result.event_type, "unconfirmed_system_change")
        self.assertEqual(result.investigation_priority, "none")

    def test_persistent_trend_is_distinct_from_level_shift(self) -> None:
        result = monitor_system_condition(
            self.reference,
            self.recent([11] * 4 + [13] * 4 + [15] * 4, first_minute=315),
            self.config(persistence_windows=3, shift_threshold=6, trend_threshold=1.5),
        )
        self.assertEqual(result.status, "change")
        self.assertEqual(result.event_type, "persistent_system_trend")
        self.assertEqual(result.evidence["window_medians"], [11, 13, 15])
        self.assertEqual(result.evidence["direction"], "increase")

    def test_missing_window_prevents_condition_claim(self) -> None:
        readings = self.recent([20] * 8)
        readings[1] = obs(390, None, "missing")
        result = monitor_system_condition(self.reference, readings, self.config())
        self.assertEqual(result.status, "insufficient_data")
        self.assertEqual(result.evidence["reason"], "insufficient_window_coverage")
        self.assertEqual(result.evidence["excluded_timestamps_by_window"], [1, 0])
        self.assertIsNone(result.score)
        json.dumps(result.evidence, allow_nan=False)

    def test_empty_window_has_json_safe_evidence(self) -> None:
        result = monitor_system_condition(
            self.reference, self.recent([None] * 4 + [20] * 4), self.config()
        )
        self.assertEqual(result.status, "insufficient_data")
        self.assertEqual(result.evidence["window_medians"], [None, 20])
        json.dumps(result.evidence, allow_nan=False)

    def test_clustered_points_do_not_fake_time_coverage(self) -> None:
        readings = [
            obs(375, 20), obs(376, 20), obs(377, 20), obs(378, 20),
            obs(435, 20), obs(436, 20), obs(437, 20), obs(438, 20),
        ]
        result = monitor_system_condition(self.reference, readings, self.config())
        self.assertEqual(result.status, "insufficient_data")
        self.assertEqual(result.evidence["window_coverage"], [0.25, 0.25])

    def test_reference_must_precede_monitored_windows(self) -> None:
        with self.assertRaises(ValueError):
            monitor_system_condition(
                self.reference + [obs(400, 10)], self.recent([20] * 8), self.config()
            )


if __name__ == "__main__":
    unittest.main()

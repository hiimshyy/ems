"""Strict JSON configuration checks using a synthetic, nondeployment fixture."""

from datetime import timedelta
from decimal import Decimal
import json
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.config import (  # noqa: E402
    ConfigError,
    load_engine_config,
    parse_engine_config,
    parse_engine_config_json,
)
from ems_ai.contract import MeasurementKind, Utility  # noqa: E402
from ems_ai.engine import StreamKey  # noqa: E402


# Every meter ID, interval, threshold and date below is synthetic test data.
# This document is not a recommended or approved plant configuration.
SYNTHETIC_JSON = r"""
{
  "config_version": "1.0",
  "bucket_width_seconds": 3600,
  "allowed_lateness_seconds": 300,
  "metric_specs": [
    {
      "utility": "electric", "metric": "active_power", "kind": "instant",
      "canonical_unit": "kW", "unit_factors": {"W": "0.001"}
    },
    {
      "utility": "water", "metric": "volume", "kind": "counter",
      "canonical_unit": "m3", "unit_factors": {"L": "0.001"}
    },
    {
      "utility": "gas", "metric": "volume", "kind": "interval",
      "canonical_unit": "Nm3", "unit_factors": {}
    }
  ],
  "streams": [
    {
      "source_id": "synthetic-ems", "meter_id": "electric-main",
      "utility": "electric", "metric": "active_power",
      "representation": "instant", "unit": "kW", "expected_period_seconds": 3600,
      "min_bucket_coverage": 1.0,
      "threshold_rules": [
        {
          "rule_id": "synthetic-power-limit", "version": "rule-test-1",
          "upper": 30, "scale": 1,
          "severity": {"medium_at": 3, "high_at": 5}
        }
      ],
      "baseline": {
        "version": "baseline-test-1", "lookback": 12, "min_history": 3,
        "score_threshold": 2, "min_scale": 1,
        "severity": {"medium_at": 3, "high_at": 5}
      },
      "forecast": {
        "version": "forecast-test-1", "model": "last_value",
        "horizon": 2, "history_buckets": 12, "min_history": 3,
        "value_domain": "signed"
      }
    },
    {
      "source_id": "synthetic-ems", "meter_id": "water-main",
      "utility": "water", "metric": "volume",
      "representation": "counter_delta", "unit": "m3", "expected_period_seconds": 3600,
      "min_bucket_coverage": 1.0,
      "allocation": "uniform",
      "forecast": {
        "version": "forecast-test-2", "model": "moving_average",
        "horizon": 1, "history_buckets": 6, "window": 3,
        "value_domain": "nonnegative"
      }
    },
    {
      "source_id": "synthetic-ems", "meter_id": "gas-main",
      "utility": "gas", "metric": "volume",
      "representation": "interval_total", "unit": "Nm3", "expected_period_seconds": 3600,
      "min_bucket_coverage": 1.0,
      "condition": {
        "reference_start": "2026-10-01T00:00:00Z",
        "reference_end": "2026-10-10T00:00:00Z",
        "config": {
          "version": "condition-test-1", "window_seconds": 86400,
          "expected_interval_seconds": 3600, "persistence_windows": 3,
          "min_coverage": 0.8, "min_reference": 3,
          "min_scale": 1, "shift_threshold": 2, "trend_threshold": 1,
          "severity": {"medium_at": 3, "high_at": 5}
        }
      }
    }
  ]
}
"""


class ConfigTests(unittest.TestCase):
    def test_full_synthetic_document_parses_exact_stream_plans(self) -> None:
        config = parse_engine_config_json(SYNTHETIC_JSON)
        self.assertEqual(config.bucket_width, timedelta(hours=1))
        self.assertEqual(config.allowed_lateness, timedelta(minutes=5))
        self.assertEqual(len(config.plans), 3)
        electric = StreamKey("synthetic-ems", "electric-main", Utility.ELECTRIC, "active_power", "instant")
        water = StreamKey("synthetic-ems", "water-main", Utility.WATER, "volume", "counter_delta")
        gas = StreamKey("synthetic-ems", "gas-main", Utility.GAS, "volume", "interval_total")
        self.assertEqual(config.expected_periods[electric.series_key], timedelta(hours=1))
        self.assertEqual(config.metric_registry[(Utility.ELECTRIC, "active_power", MeasurementKind.INSTANT)].unit_factors["W"], Decimal("0.001"))
        self.assertEqual(config.plans[electric].threshold_rules[0].upper, 30)
        self.assertEqual(config.plans[electric].forecast.model, "last_value")
        self.assertEqual(config.plans[water].allocation, "uniform")
        self.assertEqual(config.plans[water].forecast.window, 3)
        self.assertEqual(config.plans[water].threshold_rules, ())
        self.assertEqual(config.plans[gas].condition.config.persistence_windows, 3)
        self.assertIsNone(config.plans[gas].forecast)

    def test_load_from_utf8_file_inside_workspace(self) -> None:
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            path = Path(folder) / "synthetic-config.json"
            path.write_text(SYNTHETIC_JSON, encoding="utf-8")
            self.assertEqual(len(load_engine_config(path).plans), 3)
        example = Path(__file__).resolve().parents[1] / "examples" / "synthetic-config.json"
        self.assertEqual(len(load_engine_config(example).plans), 3)

    def test_duplicate_json_object_key_and_unknown_fields_are_rejected(self) -> None:
        with self.assertRaisesRegex(ConfigError, "duplicate JSON object key"):
            parse_engine_config_json('{"config_version":"1.0","config_version":"1.0"}')
        document = json.loads(SYNTHETIC_JSON)
        document["silently_ignored"] = True
        with self.assertRaisesRegex(ConfigError, "unknown field.*silently_ignored"):
            parse_engine_config(document)
        document = json.loads(SYNTHETIC_JSON)
        document["streams"][0]["forecast"]["typo_horison"] = 2
        with self.assertRaisesRegex(ConfigError, r"streams\[0\]\.forecast: unknown field"):
            parse_engine_config(document)

    def test_duplicate_stream_and_metric_keys_are_rejected(self) -> None:
        document = json.loads(SYNTHETIC_JSON)
        document["streams"].append(dict(document["streams"][0]))
        with self.assertRaisesRegex(ConfigError, "duplicate exact stream key"):
            parse_engine_config(document)
        document = json.loads(SYNTHETIC_JSON)
        document["metric_specs"].append(dict(document["metric_specs"][0]))
        with self.assertRaisesRegex(ConfigError, "duplicate metric spec"):
            parse_engine_config(document)

    def test_missing_cadence_horizon_reference_and_unit_mismatch_are_rejected(self) -> None:
        cases = [
            (lambda doc: doc["streams"][0].pop("expected_period_seconds"), "expected_period_seconds"),
            (lambda doc: doc["streams"][0].pop("min_bucket_coverage"), "min_bucket_coverage"),
            (lambda doc: doc["streams"][0]["forecast"].pop("horizon"), "horizon"),
            (lambda doc: doc["streams"][0]["forecast"].pop("value_domain"), "value_domain"),
            (lambda doc: doc["streams"][2]["condition"].pop("reference_end"), "reference_end"),
            (lambda doc: doc["streams"][0].update(unit="m3"), "canonical unit"),
            (lambda doc: doc["metric_specs"][0]["unit_factors"].update(W="-0.001"), "unit factor must be positive"),
        ]
        for mutate, expected in cases:
            with self.subTest(expected=expected):
                document = json.loads(SYNTHETIC_JSON)
                mutate(document)
                with self.assertRaisesRegex(ConfigError, expected):
                    parse_engine_config(document)

    def test_explicit_null_lateness_disables_late_flag_and_naive_reference_is_invalid(self) -> None:
        document = json.loads(SYNTHETIC_JSON)
        document["allowed_lateness_seconds"] = None
        self.assertIsNone(parse_engine_config(document).allowed_lateness)
        document["streams"][2]["condition"]["reference_start"] = "2026-10-01T00:00:00"
        with self.assertRaisesRegex(ConfigError, "reference_start.*timezone offset"):
            parse_engine_config(document)


if __name__ == "__main__":
    unittest.main()

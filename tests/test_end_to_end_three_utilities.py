"""Exercise capture-shaped L0 through configuration, analytics, and L3 output."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.batch_job import analyze_ledger
from ems_ai.config import load_engine_config
from ems_ai.storage import SQLiteLedger
from ems_ai.result_projection import project_report


BASE = datetime(2026, 10, 20, tzinfo=timezone.utc)
HOUR = timedelta(hours=1)


def _message(meter: str, utility: str, kind: str, metric: str, unit: str,
             hour: int, value: int) -> dict:
    end = BASE + hour * HOUR
    body = {
        "schema_version": "1.0",
        "measurement_id": f"{meter}-{hour}",
        "source_id": "synthetic-ems",
        "meter_id": meter,
        "utility": utility,
        "metric": metric,
        "kind": kind,
        "value": value,
        "unit": unit,
        "observed_at": end.isoformat(),
    }
    if kind == "interval":
        body["interval_start"] = (end - HOUR).isoformat()
    return body


class ThreeUtilityIntegrationTests(unittest.TestCase):
    def test_l0_to_l3_with_forecast_and_system_condition(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            root = Path(directory)
            db = root / "ledger.sqlite"
            config_path = root / "config.json"
            config_path.write_text(json.dumps({
                "config_version": "1.0",
                "bucket_width_seconds": 3600,
                "allowed_lateness_seconds": None,
                "metric_specs": [
                    {"utility": "electric", "metric": "power", "kind": "instant",
                     "canonical_unit": "kW", "unit_factors": {}},
                    {"utility": "water", "metric": "volume", "kind": "counter",
                     "canonical_unit": "m3", "unit_factors": {}},
                    {"utility": "gas", "metric": "volume", "kind": "interval",
                     "canonical_unit": "Nm3", "unit_factors": {}},
                ],
                "streams": [
                    {"source_id": "synthetic-ems", "meter_id": "electric-main",
                     "utility": "electric", "metric": "power", "representation": "instant",
                     "unit": "kW", "expected_period_seconds": 3600,
                     "min_bucket_coverage": 1.0,
                     "threshold_rules": [{"rule_id": "power-upper", "version": "r1",
                                          "upper": 20, "scale": 1,
                                          "severity": {"medium_at": 3, "high_at": 5}}],
                     "forecast": {"version": "f-electric", "model": "last_value",
                                  "horizon": 1, "history_buckets": 4,
                                  "min_history": 3, "value_domain": "signed"}},
                    {"source_id": "synthetic-ems", "meter_id": "water-main",
                     "utility": "water", "metric": "volume",
                     "representation": "counter_delta", "unit": "m3",
                     "expected_period_seconds": 3600, "min_bucket_coverage": 1.0,
                     "threshold_rules": [{"rule_id": "water-upper", "version": "r1",
                                          "upper": 20, "scale": 1,
                                          "severity": {"medium_at": 3, "high_at": 5}}],
                     "forecast": {"version": "f-water", "model": "moving_average",
                                  "horizon": 1, "history_buckets": 3,
                                  "window": 2, "value_domain": "nonnegative"}},
                    {"source_id": "synthetic-ems", "meter_id": "gas-main",
                     "utility": "gas", "metric": "volume",
                     "representation": "interval_total", "unit": "Nm3",
                     "expected_period_seconds": 3600, "min_bucket_coverage": 1.0,
                     "threshold_rules": [{"rule_id": "gas-upper", "version": "r1",
                                          "upper": 6, "scale": 1,
                                          "severity": {"medium_at": 3, "high_at": 5}}],
                     "forecast": {"version": "f-gas", "model": "last_value",
                                  "horizon": 1, "history_buckets": 5,
                                  "min_history": 3, "value_domain": "nonnegative"},
                     "condition": {"reference_start": (BASE + HOUR).isoformat(),
                                   "reference_end": (BASE + 3 * HOUR).isoformat(),
                                   "config": {"version": "c-gas", "window_seconds": 3600,
                                              "expected_interval_seconds": 3600,
                                              "persistence_windows": 2,
                                              "min_coverage": 1.0, "min_reference": 3,
                                              "min_scale": 1, "shift_threshold": 2,
                                              "severity": {"medium_at": 3, "high_at": 5}}}},
                ],
            }), encoding="utf-8")
            ledger = SQLiteLedger(db)
            messages = [
                *(_message("electric-main", "electric", "instant", "power", "kW", h, v)
                  for h, v in enumerate((10, 10, 10, 50))),
                *(_message("water-main", "water", "counter", "volume", "m3", h, v)
                  for h, v in enumerate((100, 110, 120, 130))),
                *(_message("gas-main", "gas", "interval", "volume", "Nm3", h, v)
                  for h, v in enumerate((3, 3, 3, 10, 10), start=1)),
            ]
            originals = [json.dumps(body).encode("utf-8") for body in messages]
            for body, payload in zip(messages, originals):
                ledger.append_raw(payload, topic=f"synthetic/{body['utility']}", qos=1)

            result = analyze_ledger(
                ledger, load_engine_config(config_path), max_records=13,
                max_total_payload_bytes=100000,
            )
            report = ledger.get_document("results", result.persisted.report_id)
            streams = {item["stream"]["utility"]: item for item in report["analysis"]["streams"]}
            self.assertEqual(result.analyzed.raw_count, 13)
            self.assertEqual(result.raw_decode_errors, ())
            self.assertEqual({item["status"] for item in streams.values()}, {"ok"})
            self.assertEqual(streams["electric"]["threshold_detections"][-1]["status"], "anomaly")
            self.assertEqual(streams["electric"]["forecast"]["status"], "ok")
            self.assertEqual(streams["water"]["threshold_detections"][-1]["status"], "normal")
            self.assertEqual(streams["water"]["forecast"]["status"], "ok")
            self.assertEqual(streams["gas"]["threshold_detections"][-1]["status"], "anomaly")
            self.assertEqual(streams["gas"]["forecast"]["status"], "ok")
            self.assertEqual(streams["gas"]["condition"]["event_type"], "persistent_system_shift")
            self.assertTrue(result.persisted.label_ids)
            self.assertEqual([item.payload for item in ledger.iter_raw()], originals)
            projection = project_report(result.persisted.report_id, report)
            kinds = {item["kind"] for item in projection["results"]}
            self.assertEqual(kinds, {"anomaly", "forecast", "condition"})
            self.assertEqual(len({item["result_id"] for item in projection["results"]}),
                             len(projection["results"]))
            self.assertEqual(project_report(result.persisted.report_id, report), projection)
            gas_forecast = next(item for item in projection["results"]
                                if item["kind"] == "forecast" and item["stream"]["utility"] == "gas")
            self.assertEqual(gas_forecast["status"], "ok")
            self.assertEqual(len(gas_forecast["points"]), 1)
            malformed = json.loads(json.dumps(report))
            malformed["analysis"]["streams"][0]["threshold_detections"][0].pop("severity")
            with self.assertRaisesRegex(ValueError, "severity is missing"):
                project_report(result.persisted.report_id, malformed)


if __name__ == "__main__":
    unittest.main()

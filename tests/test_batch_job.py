from datetime import timedelta
import json
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.anomaly import SeverityBands, ThresholdRule
from ems_ai.batch_job import analyze_ledger
from ems_ai.contract import Utility
from ems_ai.engine import EngineConfig, StreamKey, StreamPlan
from ems_ai.storage import SQLiteLedger


class BatchJobTests(unittest.TestCase):
    def test_replay_keeps_unknown_raw_and_persists_rule_labels(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            payload = {
                "schema_version": "1.0", "measurement_id": "m1-1", "source_id": "gw1",
                "meter_id": "m1", "utility": "electric", "metric": "power",
                "kind": "instant", "value": 20, "unit": "kW",
                "observed_at": "2026-10-20T01:00:00Z",
            }
            ledger.append_raw(json.dumps(payload), topic="ems/m1")
            ledger.append_raw(b"unknown gateway format", topic="ems/unknown")
            key = StreamKey("gw1", "m1", Utility.ELECTRIC, "power", "instant")
            config = EngineConfig(
                timedelta(hours=1),
                {key: StreamPlan("kW", (ThresholdRule("max", "r1", 1, SeverityBands(3, 5), upper=10),))},
            )
            result = analyze_ledger(ledger, config, max_records=2, max_total_payload_bytes=4096)
            self.assertEqual(result.analyzed.raw_count, 1)
            self.assertEqual(len(result.raw_decode_errors), 1)
            self.assertEqual(len(list(ledger.iter_documents("labels"))), 1)
            saved = ledger.get_document("results", result.persisted.report_id)
            self.assertEqual(len(saved["input_event_ids"]), 2)
            self.assertEqual(saved["raw_decode_errors"][0]["code"], "payload_not_json_object")
            with self.assertRaisesRegex(ValueError, "max_records"):
                analyze_ledger(ledger, config, max_records=1, max_total_payload_bytes=4096)
            with self.assertRaisesRegex(ValueError, "max_total_payload_bytes"):
                analyze_ledger(ledger, config, max_records=2, max_total_payload_bytes=1)

    def test_rejected_measurement_report_references_l0_without_copying_payload(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            payload = json.dumps({
                "schema_version": "1.0", "measurement_id": "bad-1", "source_id": "gw1",
                "meter_id": "m1", "utility": "electric", "metric": "power",
                "kind": "instant", "value": "not-a-number", "unit": "kW",
                "observed_at": "2026-10-20T01:00:00Z",
                "metadata": {"token": "sensitive-value"},
            }).encode("utf-8")
            event_id = ledger.append_raw(payload, topic="ems/m1").identifier
            key = StreamKey("gw1", "m1", Utility.ELECTRIC, "power", "instant")
            config = EngineConfig(timedelta(hours=1), {key: StreamPlan("kW")})
            result = analyze_ledger(
                ledger, config, max_records=1, max_total_payload_bytes=4096,
            )
            report = ledger.get_document("results", result.persisted.report_id)
            rejected = report["analysis"]["rejected"][0]
            self.assertEqual(rejected["raw_event_id"], event_id)
            self.assertEqual(len(rejected["payload_sha256"]), 64)
            self.assertEqual(rejected["issues"][0]["code"], "invalid_value")
            self.assertNotIn("sensitive-value", json.dumps(report))
            self.assertEqual(ledger.get_raw(event_id).payload, payload)


if __name__ == "__main__":
    unittest.main()

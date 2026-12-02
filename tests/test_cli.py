from contextlib import redirect_stdout
import base64
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.cli import main
from ems_ai.storage import SQLiteLedger


class CLITests(unittest.TestCase):
    def test_decode_l1_command_advances_only_new_pages(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            db = Path(directory) / "ledger.sqlite"
            config = Path(__file__).resolve().parents[1] / "src/ems_ai/fixtures/synthetic-config.json"
            ledger = SQLiteLedger(db)
            ledger.append_raw(json.dumps({
                "schema_version": "1.0", "measurement_id": "sample-1",
                "source_id": "synthetic-ems", "meter_id": "electric-main",
                "utility": "electric", "metric": "active_power", "kind": "instant",
                "value": 1000, "unit": "W", "observed_at": "2026-10-20T01:00:00Z",
            }))
            args = ["decode-l1", "--db", str(db), "--config", str(config),
                    "--max-page-records", "1", "--max-page-payload-bytes", "4096",
                    "--max-total-body-bytes", "4096", "--max-pages", "2"]
            output = StringIO()
            with redirect_stdout(output):
                self.assertEqual(main(args), 0)
            first = json.loads(output.getvalue())
            self.assertEqual((first["pages"], first["accepted"], first["rejected"]),
                             (1, 1, 0))
            self.assertEqual(ledger.get_worker_l1(first["worker_key"],
                                                   next(ledger.iter_raw()).event_id).body["value"], "1.000")
            output = StringIO()
            with redirect_stdout(output):
                self.assertEqual(main(args), 0)
            self.assertEqual(json.loads(output.getvalue())["pages"], 0)
            output = StringIO()
            with redirect_stdout(output):
                self.assertEqual(main([
                    "quality-l1", "--db", str(db), "--config", str(config),
                    "--max-page-records", "1", "--max-page-body-bytes", "4096",
                    "--max-output-records", "2", "--max-total-output-bytes", "4096",
                    "--max-pages", "2",
                ]), 0)
            quality = json.loads(output.getvalue())
            self.assertEqual((quality["pages"], quality["accepted"],
                              quality["out_of_order"]), (1, 1, 0))
            self.assertEqual(quality["scope"], "arrival_order_quality_hints_only")

    def test_import_sample_then_profile(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            root = Path(directory)
            db = root / "ledger.sqlite"
            sample = root / "sample.jsonl"
            sample.write_text(json.dumps({
                "topic": "sample/electric", "payload_b64": base64.b64encode(b'{"value":7}').decode(),
                "qos": 1, "retained": False,
            }) + "\n", encoding="utf-8")
            output = StringIO()
            args = ["import-sample", "--db", str(db), "--file", str(sample),
                    "--max-records", "10", "--max-export-bytes", "4096",
                    "--max-total-payload-bytes", "1024"]
            with redirect_stdout(output):
                self.assertEqual(main(args), 0)
            self.assertEqual(json.loads(output.getvalue())["inserted"], 1)
            self.assertEqual(SQLiteLedger(db).raw_count(), 1)

    def test_inspect_reports_count_without_payload(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            SQLiteLedger(path).append_raw(b'{"secret":"not printed"}')
            output = StringIO()
            with redirect_stdout(output):
                status = main(["inspect", "--db", str(path)])
            self.assertEqual(status, 0)
            self.assertEqual(json.loads(output.getvalue()),
                             {"raw_records": 1, "raw_payload_bytes": 24})

    def test_profile_reports_structure_without_field_values(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            SQLiteLedger(path).append_raw(b'{"meter_id":"private-123","value":7}', topic="sample/electric")
            output = StringIO()
            with redirect_stdout(output):
                status = main(["profile", "--db", str(path), "--max-records", "1",
                               "--max-payload-bytes", "1024"])
            self.assertEqual(status, 0)
            result = json.loads(output.getvalue())
            self.assertEqual(result["topics"]["sample/electric"]["object_fields"],
                             {"meter_id": ["string"], "value": ["number"]})
            self.assertNotIn("private-123", output.getvalue())

    def test_analyze_and_report_replay_synthetic_payload(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            root = Path(directory)
            db = root / "ledger.sqlite"
            config = root / "synthetic-config.json"
            config.write_text(json.dumps({
                "config_version": "1.0",
                "bucket_width_seconds": 3600,
                "allowed_lateness_seconds": None,
                "metric_specs": [{
                    "utility": "electric", "metric": "active_power", "kind": "instant",
                    "canonical_unit": "kW", "unit_factors": {},
                }],
                "streams": [{
                    "source_id": "synthetic-gateway", "meter_id": "synthetic-meter",
                    "utility": "electric", "metric": "active_power",
                    "representation": "instant", "unit": "kW",
                    "expected_period_seconds": 3600,
                    "min_bucket_coverage": 1.0,
                    "threshold_rules": [{
                        "rule_id": "synthetic-limit", "version": "test-1", "upper": 10,
                        "scale": 1, "severity": {"medium_at": 3, "high_at": 5},
                    }],
                }],
            }), encoding="utf-8")
            ledger = SQLiteLedger(db)
            ledger.append_raw(json.dumps({
                "schema_version": "1.0", "measurement_id": "synthetic-1",
                "source_id": "synthetic-gateway", "meter_id": "synthetic-meter",
                "utility": "electric", "metric": "active_power", "kind": "instant",
                "value": 20, "unit": "kW", "observed_at": "2026-10-20T01:00:00Z",
            }))
            ledger.append_raw(b"unknown gateway format")
            output = StringIO()
            with redirect_stdout(output):
                status = main(["analyze", "--db", str(db), "--config", str(config),
                               "--max-records", "2", "--max-total-payload-bytes", "4096",
                               "--queue-results"])
            self.assertEqual(status, 0)
            summary = json.loads(output.getvalue())
            self.assertEqual(summary["raw_records"], 2)
            self.assertEqual(summary["decoded_measurements"], 1)
            self.assertEqual(summary["raw_decode_errors"], 1)
            self.assertEqual(summary["rule_labels"], 1)
            self.assertEqual(summary["streams"][0]["status"], "ok")
            self.assertTrue(summary["delivery_inserted"])
            self.assertEqual(ledger.pending_delivery_count(), 1)
            output = StringIO()
            with redirect_stdout(output):
                status = main(["report", "--db", str(db), "--id", summary["report_id"]])
            self.assertEqual(status, 0)
            report = json.loads(output.getvalue())
            self.assertEqual(len(report["input_event_ids"]), 2)
            self.assertEqual(report["analysis"]["labels"][0]["label"], "anomaly")
            self.assertEqual(len(report["raw_decode_errors"]), 1)
            output = StringIO()
            with redirect_stdout(output):
                self.assertEqual(main(["events", "--db", str(db), "--id", summary["report_id"]]), 0)
            projection = json.loads(output.getvalue())
            self.assertEqual(projection["projection_version"], "draft-1")
            self.assertEqual(projection["results"][0]["kind"], "anomaly")
            self.assertEqual(projection["results"][0]["status"], "anomaly")
            self.assertEqual(len(projection["raw_decode_errors"]), 1)
            output = StringIO()
            with redirect_stdout(output):
                self.assertEqual(main(["analyze", "--db", str(db), "--config", str(config),
                                       "--max-records", "2", "--max-total-payload-bytes", "4096",
                                       "--queue-results"]), 0)
            repeated = json.loads(output.getvalue())
            self.assertEqual(repeated["report_id"], summary["report_id"])
            self.assertEqual(repeated["delivery_id"], summary["delivery_id"])
            self.assertFalse(repeated["delivery_inserted"])
            self.assertEqual(len(list(ledger.iter_documents("results"))), 1)
            output = StringIO()
            with redirect_stdout(output):
                status = main(["benchmark", "--db", str(db), "--config", str(config),
                               "--max-records", "2", "--max-total-payload-bytes", "4096",
                               "--iterations", "2"])
            self.assertEqual(status, 0)
            benchmark = json.loads(output.getvalue())
            self.assertEqual(benchmark["snapshot"]["raw_records"], 2)
            self.assertEqual(len(benchmark["runs"]), 2)
            self.assertEqual([run["decoded_measurements"] for run in benchmark["runs"]], [1, 1])
            self.assertEqual(len(benchmark["config_sha256"]), 64)
            self.assertEqual(len(list(ledger.iter_documents("results"))), 1)
            output = StringIO()
            with redirect_stdout(output):
                status = main([
                    "evaluate-forecast", "--db", str(db), "--report-id", summary["report_id"],
                    "--source-id", "synthetic-gateway", "--meter-id", "synthetic-meter",
                    "--utility", "electric", "--metric", "active_power",
                    "--representation", "instant", "--steps-ahead", "1",
                    "--moving-window", "1", "--seasonal-period", "1",
                    "--min-evaluated", "1", "--max-points", "10",
                    "--value-domain", "signed",
                ])
            self.assertEqual(status, 0)
            evaluation = json.loads(output.getvalue())
            self.assertEqual(evaluation["status"], "insufficient_data")
            output = StringIO()
            with redirect_stdout(output):
                self.assertEqual(main(["model", "--db", str(db), "--id", evaluation["model_doc_id"]]), 0)
            self.assertEqual(json.loads(output.getvalue())["activation_status"], "not_deployed")
            output = StringIO()
            with patch("ems_ai.cli.time.sleep", side_effect=KeyboardInterrupt), redirect_stdout(output):
                status = main(["watch", "--db", str(db), "--config", str(config),
                               "--max-records", "2", "--max-total-payload-bytes", "4096",
                               "--poll-seconds", "0.1", "--queue-results"])
            self.assertEqual(status, 130)
            self.assertEqual(json.loads(output.getvalue())["report_id"], summary["report_id"])
            self.assertEqual(len(list(ledger.iter_documents("results"))), 1)
            self.assertEqual(ledger.pending_delivery_count(), 1)


if __name__ == "__main__":
    unittest.main()

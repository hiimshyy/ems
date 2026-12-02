from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.anomaly import SeverityBands, ThresholdRule
from ems_ai.contract import RawMeasurement, Utility
from ems_ai.engine import EngineConfig, StreamKey, StreamPlan, run_batch
from ems_ai.report_store import ANALYSIS_SOURCE_FILES, engine_code_hash, persist_report
from ems_ai.storage import SQLiteLedger


class ReportStoreTests(unittest.TestCase):
    def test_engine_hash_ignores_cli_but_tracks_analysis_code(self):
        self.assertIn("engine.py", ANALYSIS_SOURCE_FILES)
        self.assertNotIn("cli.py", ANALYSIS_SOURCE_FILES)
        baseline = engine_code_hash()
        original = Path.read_bytes

        def changed_cli(path):
            if path.name == "cli.py":
                return b"changed CLI"
            return original(path)

        def changed_engine(path):
            if path.name == "engine.py":
                return b"changed analysis"
            return original(path)

        with patch.object(Path, "read_bytes", changed_cli):
            self.assertEqual(engine_code_hash(), baseline)
        with patch.object(Path, "read_bytes", changed_engine):
            self.assertNotEqual(engine_code_hash(), baseline)

    def test_rerun_is_idempotent_and_rule_version_creates_new_label(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            raw_doc = {
                "schema_version": "1.0", "measurement_id": "m1-1", "source_id": "gw1",
                "meter_id": "m1", "utility": "electric", "metric": "power",
                "kind": "instant", "value": 20, "unit": "kW",
                "observed_at": "2026-10-20T01:00:00Z",
            }
            event = ledger.append_raw(json.dumps(raw_doc))
            measurement = RawMeasurement.from_payload(
                raw_doc, datetime(2026, 10, 20, 1, 1, tzinfo=timezone.utc)
            )
            key = StreamKey("gw1", "m1", Utility.ELECTRIC, "power", "instant")

            def analyze(version):
                rule = ThresholdRule("max-power", version, 1, SeverityBands(3, 5), upper=10)
                config = EngineConfig(timedelta(hours=1), {key: StreamPlan("kW", (rule,))})
                return run_batch([measurement], config), config

            result, config = analyze("rule-v1")
            first = persist_report(ledger, result, config=config, decoder_version="test-mapper-v1", raw_event_ids=[event.identifier])
            original_read = Path.read_bytes

            def changed_cli(path):
                return b"unrelated CLI edit" if path.name == "cli.py" else original_read(path)

            with patch.object(Path, "read_bytes", changed_cli):
                repeat = persist_report(ledger, result, config=config,
                                        decoder_version="test-mapper-v1",
                                        raw_event_ids=[event.identifier])
            second_result, second_config = analyze("rule-v2")
            second = persist_report(ledger, second_result, config=second_config, decoder_version="test-mapper-v1", raw_event_ids=[event.identifier])
            self.assertEqual(first, repeat)
            self.assertNotEqual(first.report_id, second.report_id)
            self.assertEqual(len(list(ledger.iter_documents("labels"))), 2)
            self.assertEqual(len(list(ledger.iter_documents("results"))), 2)
            self.assertEqual(ledger.raw_count(), 1)
            self.assertEqual(ledger.get_document("labels", first.label_ids[0])["report_id"], first.report_id)

    def test_configuration_or_mapper_change_creates_distinct_report_with_same_analysis(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            key = StreamKey("gw1", "m1", Utility.ELECTRIC, "power", "instant")
            measurement = RawMeasurement.from_payload({
                "schema_version": "1.0", "measurement_id": "m1-1", "source_id": "gw1",
                "meter_id": "m1", "utility": "electric", "metric": "power",
                "kind": "instant", "value": 20, "unit": "kW",
                "observed_at": "2026-10-20T01:00:00Z",
            }, datetime(2026, 10, 20, 1, 1, tzinfo=timezone.utc))
            first_config = EngineConfig(timedelta(hours=1), {key: StreamPlan("kW")})
            second_config = EngineConfig(timedelta(hours=1), {key: StreamPlan("kW")}, allowed_lateness=timedelta(hours=2))
            first_result = run_batch([measurement], first_config)
            second_result = run_batch([measurement], second_config)
            self.assertEqual(first_result.to_jsonable(), second_result.to_jsonable())
            first = persist_report(ledger, first_result, config=first_config, decoder_version="mapper-v1", raw_event_ids=["raw-1"])
            second = persist_report(ledger, second_result, config=second_config, decoder_version="mapper-v1", raw_event_ids=["raw-1"])
            third = persist_report(ledger, first_result, config=first_config, decoder_version="mapper-v2", raw_event_ids=["raw-1"])
            self.assertEqual(len({first.report_id, second.report_id, third.report_id}), 3)
            saved = ledger.get_document("results", first.report_id)
            self.assertEqual(saved["decoder_version"], "mapper-v1")
            self.assertIn("engine_code_hash", saved)
            self.assertEqual(saved["report_schema_version"], "1")
            self.assertEqual(saved["engine_code_hash_scope"], list(ANALYSIS_SOURCE_FILES))
            self.assertIn("streams", saved["config"])


if __name__ == "__main__":
    unittest.main()

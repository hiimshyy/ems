from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.contract import RawMeasurement, Utility
from ems_ai.engine import EngineConfig, ForecastPlan, StreamKey, StreamPlan, run_batch
from ems_ai.forecast_evaluation import (
    EVALUATION_SOURCE_FILES, ForecastEvaluationError,
    evaluate_forecast_report, evaluation_code_hash,
)
from ems_ai.report_store import persist_report
from ems_ai.storage import SQLiteLedger


class ForecastEvaluationTests(unittest.TestCase):
    def test_domain_must_match_plan_and_negative_valid_targets_are_rejected(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            key = StreamKey("gw", "meter", Utility.WATER, "flow", "instant")
            config = EngineConfig(timedelta(hours=1), {
                key: StreamPlan("m3/h", forecast=ForecastPlan(
                    "test", "last_value", 1, 4, value_domain="nonnegative",
                )),
            })

            def report_for(values):
                raw = [RawMeasurement.from_payload({
                    "schema_version": "1.0", "measurement_id": f"m-{index}",
                    "source_id": "gw", "meter_id": "meter", "utility": "water",
                    "metric": "flow", "kind": "instant", "value": value,
                    "unit": "m3/h", "observed_at": (datetime(2026, 10, 20, tzinfo=timezone.utc)
                                                   + index * timedelta(hours=1)).isoformat(),
                }, datetime(2026, 10, 20, tzinfo=timezone.utc))
                       for index, value in enumerate(values)]
                return persist_report(
                    ledger, run_batch(raw, config), config=config,
                    decoder_version="test-v1", raw_event_ids=[f"raw-{i}" for i in range(len(raw))],
                ).report_id

            good_report = report_for([1, 2, 3, 4, 5, 6])
            args = dict(ledger=ledger, report_id=good_report, stream_key=key,
                        steps_ahead=1, moving_window=2, seasonal_period=2,
                        min_evaluated=1, max_points=10)
            with self.assertRaisesRegex(ForecastEvaluationError, "differs"):
                evaluate_forecast_report(**args, value_domain="signed")
            outcome = evaluate_forecast_report(**args, value_domain="nonnegative")
            self.assertEqual(ledger.get_document("models", outcome.model_doc_id)["value_domain"],
                             "nonnegative")
            declining_report = report_for([10, 8, 6, 4, 2, 0, 0, 0, 0])
            declining = evaluate_forecast_report(
                **{**args, "report_id": declining_report}, value_domain="nonnegative",
            )
            card = ledger.get_document("models", declining.model_doc_id)
            by_model = {item["model"]: item for item in card["candidates"]}
            self.assertGreater(by_model["ets"]["out_of_domain_predictions"], 0)
            self.assertNotEqual(card["best_mae_model"], "ets")
            negative_report = report_for([1, 2, -1, 4, 5, 6])
            with self.assertRaisesRegex(ForecastEvaluationError, "negative valid observation"):
                evaluate_forecast_report(**{**args, "report_id": negative_report},
                                         value_domain="nonnegative")

    def test_evaluation_hash_tracks_evaluator_not_unrelated_engine_code(self):
        self.assertEqual(EVALUATION_SOURCE_FILES, ("forecast.py", "forecast_evaluation.py"))
        baseline = evaluation_code_hash()
        original = Path.read_bytes

        def changed_engine(path):
            return b"unrelated engine edit" if path.name == "engine.py" else original(path)

        def changed_evaluation(path):
            return b"changed fold selection" if path.name == "forecast_evaluation.py" else original(path)

        with patch.object(Path, "read_bytes", changed_engine):
            self.assertEqual(evaluation_code_hash(), baseline)
        with patch.object(Path, "read_bytes", changed_evaluation):
            self.assertNotEqual(evaluation_code_hash(), baseline)

    def test_walk_forward_card_is_idempotent_and_abstains_when_folds_are_few(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            start = datetime(2026, 10, 20, tzinfo=timezone.utc)
            hour = timedelta(hours=1)
            key = StreamKey("gw", "electric-main", Utility.ELECTRIC, "power", "instant")
            config = EngineConfig(hour, {key: StreamPlan("kW")})
            measurements = []
            ids = []
            for index, value in enumerate((10, 20, 12, 22, 14, 24, 16, 26, 18, 28)):
                stamp = start + index * hour
                body = {
                    "schema_version": "1.0", "measurement_id": f"e-{index}",
                    "source_id": "gw", "meter_id": "electric-main",
                    "utility": "electric", "metric": "power", "kind": "instant",
                    "value": value, "unit": "kW", "observed_at": stamp.isoformat(),
                }
                ids.append(ledger.append_raw(json.dumps(body)).identifier)
                measurements.append(RawMeasurement.from_payload(body, stamp + timedelta(minutes=1)))
            report = persist_report(
                ledger, run_batch(measurements, config), config=config,
                decoder_version="test-v1", raw_event_ids=ids,
            )
            args = dict(report_id=report.report_id, stream_key=key, steps_ahead=1,
                        moving_window=2, seasonal_period=2, max_points=10,
                        value_domain="signed")
            selected = evaluate_forecast_report(ledger, min_evaluated=2, **args)
            repeat = evaluate_forecast_report(ledger, min_evaluated=2, **args)
            self.assertEqual(selected, repeat)
            self.assertEqual(selected.status, "evaluated")
            self.assertIsNotNone(selected.best_mae_model)
            card = ledger.get_document("models", selected.model_doc_id)
            self.assertEqual(card["card_version"], "forecast-baselines-v3")
            self.assertEqual(card["evaluation_code_hash_scope"], list(EVALUATION_SOURCE_FILES))
            self.assertEqual({item["evaluated"] for item in card["candidates"]}, {6})
            self.assertEqual(card["activation_status"], "not_deployed")
            abstained = evaluate_forecast_report(ledger, min_evaluated=7, **args)
            self.assertEqual(abstained.status, "insufficient_data")
            self.assertIsNone(abstained.best_mae_model)
            self.assertEqual(len(list(ledger.iter_documents("models"))), 2)
            self.assertEqual(ledger.raw_count(), 10)


if __name__ == "__main__":
    unittest.main()

from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.anomaly import BaselineConfig, SeverityBands
from ems_ai.batch_job import analyze_ledger
from ems_ai.cli import main
from ems_ai.contract import Utility
from ems_ai.engine import EngineConfig, StreamKey, StreamPlan
from ems_ai.observation_review import (
    EVALUATION_SOURCE_FILES, ObservationReviewError, evaluate_baseline_reviews,
    evaluation_code_hash,
    load_observation_review_set, record_observation_review,
)
from ems_ai.storage import SQLiteLedger


class ObservationReviewTests(unittest.TestCase):
    def test_evaluation_hash_tracks_review_logic(self):
        baseline = evaluation_code_hash()
        self.assertEqual(EVALUATION_SOURCE_FILES,
                         ("observation_review.py", "dataset_adapter.py"))
        original = Path.read_bytes

        def altered(path):
            return b"different evaluation" if path.name == "observation_review.py" else original(path)

        with patch.object(Path, "read_bytes", altered):
            self.assertNotEqual(evaluation_code_hash(), baseline)

    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        self.addCleanup(directory.cleanup)
        self.ledger = SQLiteLedger(Path(directory.name) / "ledger.sqlite")
        self.key = StreamKey("gw", "meter", Utility.WATER, "flow", "instant")
        self.start = datetime(2026, 10, 20, tzinfo=timezone.utc)
        for index, value in enumerate((10, 10, 10, 10, 10, 30, 10), 1):
            self.ledger.append_raw(json.dumps({
                "schema_version": "1.0", "measurement_id": f"w-{index}",
                "source_id": "gw", "meter_id": "meter", "utility": "water",
                "metric": "flow", "kind": "instant", "value": value,
                "unit": "m3/h", "observed_at": self.stamp(index).isoformat(),
            }))
        baseline = BaselineConfig("median-test-1", 4, 3, 3, 1, SeverityBands(3, 5))
        config = EngineConfig(timedelta(hours=1), {
            self.key: StreamPlan("m3/h", baseline=baseline),
        })
        outcome = analyze_ledger(
            self.ledger, config, max_records=10, max_total_payload_bytes=8192,
        )
        self.report_id = outcome.persisted.report_id
        self.assertEqual(outcome.persisted.label_ids, ())  # No auto-rule labels.

    def stamp(self, hour):
        return self.start + timedelta(hours=hour)

    def review(self, hour, value, *, review_id=None):
        return record_observation_review(
            self.ledger, review_id=review_id or f"bucket-{hour}",
            report_id=self.report_id, stream_key=self.key,
            timestamp=self.stamp(hour), reviewer_id="operator-1",
            value=value, selection_basis="systematic sample",
            reason="synthetic independent inspection",
        ).identifier

    def test_baseline_review_without_rule_label_counts_abstentions(self):
        selected = [self.review(2, "anomaly"), self.review(3, "unresolved"),
                    self.review(5, "normal"), self.review(7, "anomaly"),
                    self.review(8, "anomaly")]
        labels = load_observation_review_set(self.ledger, selected, max_reviews=5)
        self.assertEqual(len(labels.labels), 4)
        self.assertEqual(labels.unresolved_count, 1)
        self.assertEqual({label.source for label in labels.labels}, {"operator"})
        result = evaluate_baseline_reviews(
            self.ledger, selected, max_reviews=5, max_eligible_observations=7,
        )
        overall = result["overall"]
        self.assertEqual(overall["eligible_observations"], 7)
        self.assertEqual(overall["resolved_reviews"], 4)
        self.assertEqual(overall["scored_reviews"], 3)
        self.assertEqual(overall["abstained_reviews"], 1)
        self.assertEqual([overall[name] for name in ("tp", "fp", "fn", "tn")],
                         [1, 0, 1, 1])
        self.assertEqual(overall["recall_on_scored_reviews"], 0.5)
        self.assertFalse(result["sampling_independence_verified"])
        self.assertEqual(len(result["evaluation_code_hash"]), 64)
        self.assertEqual(self.ledger.raw_count(), 7)

    def test_review_is_idempotent_and_selected_conflicts_fail(self):
        first = self.review(5, "normal")
        self.assertEqual(first, self.review(5, "normal"))
        second = self.review(5, "anomaly", review_id="amendment")
        with self.assertRaisesRegex(ObservationReviewError, "same stream bucket"):
            load_observation_review_set(self.ledger, [first, second], max_reviews=2)
        with self.assertRaisesRegex(ObservationReviewError, "exactly one observed bucket"):
            self.review(9, "normal")
        with self.assertRaisesRegex(ObservationReviewError, "max_eligible_observations"):
            evaluate_baseline_reviews(
                self.ledger, [first], max_reviews=2, max_eligible_observations=6,
            )

    def test_cli_records_review_and_evaluates_without_exposing_reason(self):
        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(main([
                "review-observation", "--db", str(self.ledger.path),
                "--review-id", "cli-1", "--report-id", self.report_id,
                "--source-id", "gw", "--meter-id", "meter", "--utility", "water",
                "--metric", "flow", "--representation", "instant",
                "--timestamp", self.stamp(7).isoformat(),
                "--reviewer-id", "operator-1", "--value", "anomaly",
                "--selection-basis", "systematic sample", "--reason", "private note",
            ]), 0)
        review_id = json.loads(output.getvalue())["review_doc_id"]
        self.assertNotIn("private note", output.getvalue())
        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(main([
                "evaluate-baseline", "--db", str(self.ledger.path),
                "--review-id", review_id, "--max-reviews", "1",
                "--max-eligible-observations", "7",
            ]), 0)
        self.assertEqual(json.loads(output.getvalue())["overall"]["tp"], 1)

    def test_nonvalid_bucket_only_allows_unresolved_review(self):
        identity = {"source_id": "gw", "meter_id": "meter", "utility": "water",
                    "metric": "flow", "representation": "instant"}
        stamp = self.stamp(9)
        self.ledger.append_document("results", "quality-report", {
            "config": {"bucket_width_seconds": 3600},
            "analysis": {"streams": [{
                "stream": identity,
                "observations": [{"timestamp": stamp.isoformat(), "value": None,
                                  "quality": "missing"}],
                "baseline_detections": [{"timestamp": stamp.isoformat(),
                                         "status": "data_quality", "model_version": "test"}],
            }]},
        })
        kwargs = dict(ledger=self.ledger, review_id="quality", report_id="quality-report",
                      stream_key=self.key, timestamp=stamp, reviewer_id="operator-1",
                      selection_basis="quality audit", reason="missing sample")
        with self.assertRaisesRegex(ObservationReviewError, "unresolved"):
            record_observation_review(**kwargs, value="anomaly")
        identifier = record_observation_review(**kwargs, value="unresolved").identifier
        evaluated = evaluate_baseline_reviews(
            self.ledger, [identifier], max_reviews=1, max_eligible_observations=1,
        )
        overall = evaluated["overall"]
        self.assertEqual(overall["eligible_observations"], 1)
        self.assertEqual(overall["eligible_valid_observations"], 0)
        self.assertEqual(overall["unresolved_reviews"], 1)
        self.assertIsNone(overall["precision_on_scored_reviews"])


if __name__ == "__main__":
    unittest.main()

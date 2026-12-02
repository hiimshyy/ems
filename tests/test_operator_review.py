from datetime import datetime, timedelta, timezone
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.anomaly import SeverityBands, ThresholdRule
from ems_ai.anomaly_evaluation import evaluate_reviewed_anomalies
from ems_ai.batch_job import analyze_ledger
from ems_ai.cli import main
from ems_ai.contract import Utility
from ems_ai.dataset import build_labeled_dataset
from ems_ai.engine import EngineConfig, StreamKey, StreamPlan
from ems_ai.features import FeatureRow
from ems_ai.forecast import Sample
from ems_ai.operator_review import ReviewError, load_review_set, record_review
from ems_ai.storage import ImmutableConflict, SQLiteLedger


class OperatorReviewTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        self.addCleanup(self.directory.cleanup)
        self.ledger = SQLiteLedger(Path(self.directory.name) / "raw.sqlite")
        for index, value in enumerate((20, 20, 5, 5), 1):
            inserted = self.ledger.append_raw(json.dumps({
                "schema_version": "1.0", "measurement_id": f"synthetic-{index}",
                "source_id": "gateway", "meter_id": "meter", "utility": "electric",
                "metric": "power", "kind": "instant", "value": value,
                "unit": "kW", "observed_at": f"2026-10-20T0{index}:00:00Z",
            }))
            if index == 1:
                self.raw = inserted
        key = StreamKey("gateway", "meter", Utility.ELECTRIC, "power", "instant")
        rule = ThresholdRule("limit", "test-1", 1, SeverityBands(3, 5), upper=10)
        config = EngineConfig(timedelta(hours=1), {key: StreamPlan("kW", threshold_rules=(rule,))})
        result = analyze_ledger(self.ledger, config, max_records=10, max_total_payload_bytes=4096)
        self.label_ids = result.persisted.label_ids
        self.label_id = self.label_ids[0]

    def test_review_overrides_provisional_label_without_mutating_l0(self):
        first = record_review(self.ledger, review_id="ticket-1", source_label_id=self.label_id,
                              reviewer_id="operator-1", value="normal", reason="startup test")
        again = record_review(self.ledger, review_id="ticket-1", source_label_id=self.label_id,
                              reviewer_id="operator-1", value="normal", reason="startup test")
        self.assertTrue(first.inserted)
        self.assertFalse(again.inserted)
        selection = load_review_set(self.ledger, [first.identifier], max_reviews=10)
        self.assertEqual(selection.labels[0].value, "normal")
        self.assertEqual(selection.labels[0].source, "operator")
        self.assertEqual(selection.labels[0].version, selection.version)
        self.assertEqual(selection.labels[0].provenance["source_label_id"], self.label_id)
        label = selection.labels[0]
        row = FeatureRow(label.stream_id, Sample(label.start, 20, True), {"lag_1": None})
        dataset = build_labeled_dataset(
            [row], selection.labels, label_version=selection.version,
            split_at=datetime.now(timezone.utc) + timedelta(days=1),
        )
        self.assertEqual(dataset.train[0].target, "normal")
        self.assertEqual(self.ledger.get_document("labels", self.label_id)["label"], "anomaly")
        self.assertIsNotNone(self.ledger.get_raw(self.raw.identifier))
        with self.assertRaises(ImmutableConflict):
            record_review(self.ledger, review_id="ticket-1", source_label_id=self.label_id,
                          reviewer_id="operator-1", value="anomaly", reason="changed opinion")

    def test_conflicting_review_selection_is_rejected(self):
        one = record_review(self.ledger, review_id="ticket-1", source_label_id=self.label_id,
                            reviewer_id="operator-1", value="normal", reason="first review")
        two = record_review(self.ledger, review_id="ticket-2", source_label_id=self.label_id,
                            reviewer_id="operator-2", value="anomaly", reason="second review")
        with self.assertRaisesRegex(ReviewError, "multiple selected reviews"):
            load_review_set(self.ledger, [one.identifier, two.identifier], max_reviews=10)

    def test_unresolved_is_not_training_target(self):
        item = record_review(self.ledger, review_id="ticket-3", source_label_id=self.label_id,
                             reviewer_id="operator-1", value="unresolved", reason="needs inspection")
        selection = load_review_set(self.ledger, [item.identifier], max_reviews=10)
        self.assertEqual(selection.unresolved_count, 1)
        self.assertEqual(selection.labels, ())

    def test_rule_label_required(self):
        with self.assertRaisesRegex(ReviewError, "auto-rule label"):
            record_review(self.ledger, review_id="ticket-4", source_label_id="missing",
                          reviewer_id="operator-1", value="normal", reason="no source")

    def test_cli_records_review_without_printing_reason(self):
        output = StringIO()
        with redirect_stdout(output):
            status = main([
                "review-label", "--db", str(self.ledger.path),
                "--review-id", "ticket-cli", "--source-label-id", self.label_id,
                "--reviewer-id", "operator-1", "--value", "anomaly",
                "--reason", "sensitive site note",
            ])
        self.assertEqual(status, 0)
        self.assertEqual(json.loads(output.getvalue())["review_doc_id"], "operator-review-v1:ticket-cli")
        self.assertNotIn("sensitive site note", output.getvalue())

    def test_evaluation_counts_all_outcomes_and_reports_coverage(self):
        self.assertEqual([self.ledger.get_document("labels", item)["label"] for item in self.label_ids],
                         ["anomaly", "anomaly", "normal", "normal"])
        review_ids = []
        for index, (source_id, value) in enumerate(zip(self.label_ids, ("anomaly", "normal", "anomaly", "normal")), 1):
            review_ids.append(record_review(
                self.ledger, review_id=f"ticket-{index}", source_label_id=source_id,
                reviewer_id="operator-1", value=value, reason="synthetic check",
            ).identifier)
        result = evaluate_reviewed_anomalies(
            self.ledger, review_ids, max_reviews=10, max_eligible_labels=10,
        )
        overall = result["overall"]
        self.assertEqual([overall[name] for name in ("tp", "fp", "fn", "tn")], [1, 1, 1, 1])
        self.assertEqual(overall["eligible_rule_labels"], 4)
        self.assertEqual(overall["review_coverage"], 1.0)
        self.assertEqual(overall["precision_on_reviewed"], 0.5)
        self.assertEqual(overall["recall_on_reviewed"], 0.5)
        self.assertFalse(result["operator_identity_verified"])
        output = StringIO()
        with redirect_stdout(output):
            status = main([
                "evaluate-anomaly", "--db", str(self.ledger.path),
                *[part for review_id in review_ids for part in ("--review-id", review_id)],
                "--max-reviews", "10", "--max-eligible-labels", "10",
            ])
        self.assertEqual(status, 0)
        self.assertEqual(json.loads(output.getvalue())["overall"]["tp"], 1)
        with self.assertRaisesRegex(ReviewError, "max_eligible_labels"):
            evaluate_reviewed_anomalies(
                self.ledger, review_ids, max_reviews=10, max_eligible_labels=3,
            )

    def test_unresolved_review_has_no_implied_normal_or_accuracy(self):
        item = record_review(self.ledger, review_id="unresolved", source_label_id=self.label_id,
                             reviewer_id="operator-1", value="unresolved", reason="inspect later")
        result = evaluate_reviewed_anomalies(
            self.ledger, [item.identifier], max_reviews=10, max_eligible_labels=10,
        )
        overall = result["overall"]
        self.assertEqual(overall["eligible_rule_labels"], 4)
        self.assertEqual(overall["review_coverage"], 0.25)
        self.assertEqual(overall["resolved_reviews"], 0)
        self.assertIsNone(overall["precision_on_reviewed"])
        self.assertIsNone(overall["recall_on_reviewed"])


if __name__ == "__main__":
    unittest.main()

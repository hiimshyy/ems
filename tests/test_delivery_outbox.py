from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.cli import main
from ems_ai.delivery_outbox import queue_report
from ems_ai.storage import ImmutableConflict, SQLiteLedger


class DeliveryOutboxTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        self.addCleanup(self.directory.cleanup)
        self.ledger = SQLiteLedger(Path(self.directory.name) / "ledger.sqlite")
        self.ledger.append_document("results", "report-1", {
            "analysis": {"streams": [], "data_quality_events": []},
            "raw_decode_errors": [],
        })

    def test_staging_retry_and_ack_are_durable_and_idempotent(self):
        first = queue_report(self.ledger, "report-1")
        repeat = queue_report(self.ledger, "report-1")
        self.assertTrue(first.inserted)
        self.assertFalse(repeat.inserted)
        self.assertEqual(first.identifier, repeat.identifier)
        batch = self.ledger.pending_deliveries(max_records=2, max_total_body_bytes=4096)
        self.assertEqual(len(batch), 1)
        self.assertEqual(batch[0].body["projection_version"], "draft-1")
        self.assertEqual(batch[0].body["report_id"], "report-1")
        self.assertTrue(self.ledger.acknowledge_delivery(first.identifier, "external-ack-1"))
        self.assertFalse(self.ledger.acknowledge_delivery(first.identifier, "external-ack-1"))
        self.assertEqual(self.ledger.pending_delivery_count(), 0)
        self.assertEqual(self.ledger.pending_deliveries(max_records=2, max_total_body_bytes=4096), ())
        with self.assertRaises(ImmutableConflict):
            self.ledger.acknowledge_delivery(first.identifier, "different-ack")
        with self.assertRaises(ImmutableConflict):
            self.ledger.enqueue_delivery(first.identifier, "report-1", "draft-1", {"changed": True})

    def test_bounded_read_and_cli_metadata(self):
        queue_report(self.ledger, "report-1")
        with self.assertRaisesRegex(ValueError, "max_total_body_bytes"):
            self.ledger.pending_deliveries(max_records=1, max_total_body_bytes=1)
        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(main([
                "pending-deliveries", "--db", str(self.ledger.path),
                "--max-records", "1", "--max-total-body-bytes", "4096",
            ]), 0)
        result = json.loads(output.getvalue())
        self.assertEqual(result["pending_total"], 1)
        self.assertEqual(len(result["batch"]), 1)
        self.assertNotIn("raw_decode_errors", output.getvalue())
        self.assertNotIn("analysis", output.getvalue())

    def test_cli_queue_report(self):
        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(["queue-report", "--db", str(self.ledger.path),
                                   "--id", "report-1"]), 0)
        self.assertTrue(json.loads(output.getvalue())["inserted"])
        self.assertEqual(self.ledger.pending_delivery_count(), 1)


if __name__ == "__main__":
    unittest.main()

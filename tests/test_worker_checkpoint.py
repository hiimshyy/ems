"""Atomic cursor/state/output storage for a future incremental worker."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.anomaly import BaselineConfig, Observation, SeverityBands
from ems_ai.incremental_baseline import advance_baseline, initial_baseline_state, restore_baseline_state
from ems_ai.storage import (
    DeliveryInput, DocumentInput, RawPage, RawPageItem, RawRecord,
    SQLiteLedger, WorkerCursorConflict, WorkerL1Input, WorkerQualityEventInput,
    WorkerStateUpdate,
)


class WorkerCheckpointTests(unittest.TestCase):
    def test_downstream_l1_cursor_state_report_and_outbox_commit_across_restart(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            ledger = SQLiteLedger(path)
            first_id = ledger.append_raw(b"one").identifier
            second_id = ledger.append_raw(b"two").identifier
            watermark = ledger.raw_snapshot().high_watermark
            for after in (0, 1):
                raw_page = ledger.read_raw_page(
                    after_rowid=after, through_rowid=watermark,
                    max_records=1, max_total_payload_bytes=10,
                )
                ledger.commit_worker_page(
                    worker_key="source-l1", expected_after_rowid=after, page=raw_page,
                    state_updates=[], l1_records=[WorkerL1Input(
                        raw_page.items[0].rowid, raw_page.items[0].record.event_id,
                        "accepted", {"value": str(after + 1)},
                    )], max_page_records=1, max_page_payload_bytes=10,
                    max_output_records=1, max_total_body_bytes=100,
                )
            l1_first = ledger.read_worker_l1_page(
                worker_key="source-l1", after_rowid=0, through_rowid=watermark,
                max_records=1, max_total_body_bytes=100,
            )
            with self.assertRaisesRegex(ValueError, "source watermark is not committed"):
                ledger.commit_worker_l1_page(
                    source_worker_key="unknown-source", worker_key="downstream-v1",
                    expected_after_rowid=0, page=l1_first,
                    state_updates=[], max_page_records=1, max_page_body_bytes=100,
                    max_output_records=1, max_total_output_bytes=100,
                )
            self.assertIsNone(ledger.get_worker_checkpoint("downstream-v1"))
            outcome = ledger.commit_worker_l1_page(
                source_worker_key="source-l1", worker_key="downstream-v1",
                expected_after_rowid=0, page=l1_first,
                state_updates=[WorkerStateUpdate("electric/m1", "v1", {"last": 1})],
                documents=[DocumentInput("results", "l1-report", {"status": "ready"})],
                deliveries=[DeliveryInput("l1-delivery", "l1-report", "draft-1",
                                          {"report_id": "l1-report"})],
                max_page_records=1, max_page_body_bytes=100,
                max_output_records=3, max_total_output_bytes=1000,
            )
            reopened = SQLiteLedger(path)
            self.assertEqual(outcome.cursor_rowid, 1)
            self.assertEqual(reopened.get_worker_checkpoint("downstream-v1"), outcome)
            self.assertEqual(reopened.get_worker_state("downstream-v1", "electric/m1").body,
                             {"last": 1})
            self.assertEqual(reopened.get_document("results", "l1-report"),
                             {"status": "ready"})
            self.assertEqual(reopened.pending_delivery_count(), 1)
            self.assertEqual(reopened.get_raw(first_id).payload, b"one")
            second = reopened.read_worker_l1_page(
                worker_key="source-l1", after_rowid=outcome.cursor_rowid,
                through_rowid=watermark, max_records=1,
                max_total_body_bytes=100,
            )
            self.assertEqual(second.items[0].raw_event_id, second_id)
            with self.assertRaisesRegex(ValueError, "existing result report"):
                reopened.commit_worker_l1_page(
                    source_worker_key="source-l1", worker_key="downstream-v1",
                    expected_after_rowid=outcome.cursor_rowid, page=second,
                    state_updates=[WorkerStateUpdate("electric/m1", "v1", {"last": 2})],
                    quality_events=[WorkerQualityEventInput(second_id, "late", {})],
                    documents=[DocumentInput("labels", "rolled-back-label", {})],
                    deliveries=[DeliveryInput("bad", "missing", "draft-1", {})],
                    max_page_records=1, max_page_body_bytes=100,
                    max_output_records=4, max_total_output_bytes=1000,
                )
            self.assertEqual(reopened.get_worker_checkpoint("downstream-v1"), outcome)
            self.assertEqual(reopened.get_worker_state("downstream-v1", "electric/m1").body,
                             {"last": 1})
            self.assertIsNone(reopened.get_document("labels", "rolled-back-label"))
            self.assertEqual(reopened.get_worker_quality_events("downstream-v1", second_id), ())

            forged = replace(second, items=(replace(second.items[0], body={"value": "9"}),))
            with self.assertRaisesRegex(ValueError, "L1 page body bytes|L1 page differs"):
                reopened.commit_worker_l1_page(
                    source_worker_key="source-l1", worker_key="downstream-v1",
                    expected_after_rowid=outcome.cursor_rowid, page=forged,
                    state_updates=[], max_page_records=1, max_page_body_bytes=100,
                    max_output_records=1, max_total_output_bytes=100,
                )
            advanced = reopened.commit_worker_l1_page(
                source_worker_key="source-l1", worker_key="downstream-v1",
                expected_after_rowid=outcome.cursor_rowid, page=second,
                state_updates=[], max_page_records=1, max_page_body_bytes=100,
                max_output_records=1, max_total_output_bytes=100,
            )
            self.assertEqual(advanced.cursor_rowid, watermark)
            with self.assertRaises(WorkerCursorConflict):
                reopened.commit_worker_l1_page(
                    source_worker_key="source-l1", worker_key="downstream-v1",
                    expected_after_rowid=outcome.cursor_rowid, page=second,
                    state_updates=[], max_page_records=1, max_page_body_bytes=100,
                    max_output_records=1, max_total_output_bytes=100,
                )

    def test_page_state_report_and_outbox_commit_together_across_restart(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            ledger = SQLiteLedger(path)
            first_id = ledger.append_raw(b"one").identifier
            ledger.append_raw(b"two")
            snapshot = ledger.raw_snapshot()
            page = ledger.read_raw_page(
                after_rowid=0, through_rowid=snapshot.high_watermark,
                max_records=1, max_total_payload_bytes=10,
            )
            config = BaselineConfig("v1", 4, 3, 2, 1, SeverityBands(3, 5))
            width = timedelta(hours=1)
            state, _ = advance_baseline(
                initial_baseline_state(config, width),
                [Observation(datetime(2026, 10, 22, tzinfo=timezone.utc), 2)],
                config, width,
            )
            outcome = ledger.commit_worker_page(
                worker_key="mapper-and-config-v1", expected_after_rowid=0, page=page,
                state_updates=[WorkerStateUpdate("electric/m1", "baseline-state-v1",
                                                 state.to_jsonable())],
                documents=[DocumentInput("results", "report-1", {"status": "ready"}),
                           DocumentInput("labels", "label-1", {"label": "anomaly"})],
                deliveries=[DeliveryInput("delivery-1", "report-1", "draft-1",
                                          {"report_id": "report-1"})],
                max_page_records=1, max_page_payload_bytes=10,
                max_output_records=4, max_total_body_bytes=10000,
            )
            self.assertEqual(outcome.cursor_rowid, page.next_after_rowid)
            reopened = SQLiteLedger(path)
            self.assertEqual(reopened.get_worker_checkpoint("mapper-and-config-v1"), outcome)
            saved = reopened.get_worker_state("mapper-and-config-v1", "electric/m1")
            self.assertEqual(restore_baseline_state(saved.body, config, width), state)
            self.assertEqual(reopened.get_document("results", "report-1"), {"status": "ready"})
            self.assertEqual(reopened.pending_delivery_count(), 1)
            self.assertEqual(reopened.get_raw(first_id).payload, b"one")
            second = reopened.read_raw_page(
                after_rowid=outcome.cursor_rowid, through_rowid=snapshot.high_watermark,
                max_records=1, max_total_payload_bytes=10,
            )
            advanced = reopened.commit_worker_page(
                worker_key="mapper-and-config-v1", expected_after_rowid=outcome.cursor_rowid,
                page=second, state_updates=[], max_page_records=1,
                max_page_payload_bytes=10, max_output_records=1,
                max_total_body_bytes=100,
            )
            self.assertEqual(advanced.cursor_rowid, snapshot.high_watermark)
            self.assertEqual(reopened.get_worker_state("mapper-and-config-v1", "electric/m1"), saved)

    def test_stale_cursor_and_conflicting_output_roll_back_all_writes(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            ledger.append_raw(b"a")
            ledger.append_raw(b"b")
            snapshot = ledger.raw_snapshot()
            first = ledger.read_raw_page(
                after_rowid=0, through_rowid=snapshot.high_watermark,
                max_records=1, max_total_payload_bytes=2,
            )
            args = dict(worker_key="worker-v1", page=first, state_updates=[],
                        max_page_records=1, max_page_payload_bytes=2,
                        max_output_records=2, max_total_body_bytes=1000)
            ledger.commit_worker_page(expected_after_rowid=0, **args)
            with self.assertRaises(WorkerCursorConflict):
                ledger.commit_worker_page(
                    expected_after_rowid=0,
                    documents=[DocumentInput("results", "stale-report", {})], **args,
                )
            self.assertIsNone(ledger.get_document("results", "stale-report"))
            second = ledger.read_raw_page(
                after_rowid=first.next_after_rowid,
                through_rowid=snapshot.high_watermark,
                max_records=1, max_total_payload_bytes=2,
            )
            with self.assertRaisesRegex(ValueError, "existing result report"):
                ledger.commit_worker_page(
                    worker_key="worker-v1", expected_after_rowid=first.next_after_rowid,
                    page=second, state_updates=[WorkerStateUpdate("gas/m1", "v1", {"x": 1})],
                    l1_records=[WorkerL1Input(
                        second.items[0].rowid, second.items[0].record.event_id,
                        "accepted", {"value": "1"},
                    )],
                    documents=[DocumentInput("results", "rolled-back-report", {})],
                    deliveries=[DeliveryInput("delivery", "missing-report", "draft-1", {})],
                    max_page_records=1, max_page_payload_bytes=2,
                    max_output_records=4, max_total_body_bytes=1000,
                )
            self.assertIsNone(ledger.get_document("results", "rolled-back-report"))
            self.assertIsNone(ledger.get_worker_state("worker-v1", "gas/m1"))
            self.assertIsNone(ledger.get_worker_l1("worker-v1", second.items[0].record.event_id))
            self.assertEqual(ledger.get_worker_checkpoint("worker-v1").cursor_rowid,
                             first.next_after_rowid)
            self.assertEqual(ledger.pending_delivery_count(), 0)

    def test_page_cannot_skip_raw_row_before_advancing_cursor(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            ledger.append_raw(b"a")
            ledger.append_raw(b"b")
            page = ledger.read_raw_page(
                after_rowid=0, through_rowid=ledger.raw_snapshot().high_watermark,
                max_records=2, max_total_payload_bytes=2,
            )
            forged = RawPage((page.items[1],), page.items[1].rowid,
                             page.through_rowid, 1, False)
            with self.assertRaisesRegex(ValueError, "next L0 records"):
                ledger.commit_worker_page(
                    worker_key="worker", expected_after_rowid=0, page=forged,
                    state_updates=[], max_page_records=2, max_page_payload_bytes=2,
                    max_output_records=1, max_total_body_bytes=100,
                )
            self.assertIsNone(ledger.get_worker_checkpoint("worker"))

    def test_page_cannot_substitute_same_length_payload(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            ledger.append_raw(b"real")
            page = ledger.read_raw_page(
                after_rowid=0, through_rowid=ledger.raw_snapshot().high_watermark,
                max_records=1, max_total_payload_bytes=4,
            )
            original = page.items[0]
            altered = RawRecord(
                original.record.event_id, original.record.received_at,
                b"fake", original.record.topic, original.record.qos,
                original.record.retained,
            )
            forged = RawPage((RawPageItem(original.rowid, altered),),
                             page.next_after_rowid, page.through_rowid, 4, False)
            with self.assertRaisesRegex(ValueError, "stored L0 bytes"):
                ledger.commit_worker_page(
                    worker_key="worker", expected_after_rowid=0, page=forged,
                    state_updates=[], max_page_records=1, max_page_payload_bytes=4,
                    max_output_records=1, max_total_body_bytes=100,
                )
            self.assertIsNone(ledger.get_worker_checkpoint("worker"))

    def test_page_cannot_substitute_ingress_metadata(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            ledger.append_raw(b"real", topic="site/electric", qos=1, retained=False)
            page = ledger.read_raw_page(
                after_rowid=0, through_rowid=ledger.raw_snapshot().high_watermark,
                max_records=1, max_total_payload_bytes=4,
            )
            original = page.items[0]
            variants = (
                replace(original.record, received_at=original.record.received_at + timedelta(seconds=1)),
                replace(original.record, topic="site/gas"),
                replace(original.record, qos=0),
                replace(original.record, retained=True),
                replace(original.record, dup=True),
            )
            for altered in variants:
                with self.subTest(altered=altered):
                    forged = replace(page, items=(RawPageItem(original.rowid, altered),))
                    with self.assertRaisesRegex(ValueError, "metadata differs"):
                        ledger.commit_worker_page(
                            worker_key="worker", expected_after_rowid=0, page=forged,
                            state_updates=[WorkerStateUpdate("electric/m1", "v1", {"x": 1})],
                            documents=[DocumentInput("results", "forged-report", {})],
                            max_page_records=1, max_page_payload_bytes=4,
                            max_output_records=2, max_total_body_bytes=100,
                        )
                    self.assertIsNone(ledger.get_worker_checkpoint("worker"))
                    self.assertIsNone(ledger.get_worker_state("worker", "electric/m1"))
                    self.assertIsNone(ledger.get_document("results", "forged-report"))

    def test_l1_reader_rejects_a_committed_page_without_l1_coverage(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            ledger.append_raw(b"raw")
            page = ledger.read_raw_page(
                after_rowid=0, through_rowid=ledger.raw_snapshot().high_watermark,
                max_records=1, max_total_payload_bytes=3,
            )
            ledger.commit_worker_page(
                worker_key="state-only", expected_after_rowid=0, page=page,
                state_updates=[], max_page_records=1, max_page_payload_bytes=3,
                max_output_records=1, max_total_body_bytes=100,
            )
            with self.assertRaisesRegex(RuntimeError, "undecoded L0 row"):
                ledger.read_worker_l1_page(
                    worker_key="state-only", after_rowid=0,
                    through_rowid=page.next_after_rowid, max_records=1,
                    max_total_body_bytes=100,
                )


if __name__ == "__main__":
    unittest.main()

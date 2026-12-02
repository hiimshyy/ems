import tempfile
import sqlite3
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.storage import DocumentInput, ImmutableConflict, RawInput, SQLiteLedger


class StorageTests(unittest.TestCase):
    def test_transport_dup_flag_is_preserved_but_does_not_define_event_identity(self):
        first = self.ledger.append_raw(b"abc", "stable-id", dup=False)
        self.assertTrue(first.inserted)
        retry = self.ledger.append_raw(b"abc", "stable-id", dup=True)
        self.assertFalse(retry.inserted)
        self.assertIs(self.ledger.get_raw("stable-id").dup, False)

    def test_bounded_l0_insert_is_atomic_idempotent_and_serialized(self):
        limits = {"max_raw_records": 1, "max_total_raw_payload_bytes": 3}

        def write(index):
            try:
                return self.ledger.append_raw(b"abc", f"event-{index}", **limits).inserted
            except ValueError as exc:
                return str(exc)

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(write, (1, 2)))
        self.assertEqual(outcomes.count(True), 1)
        self.assertEqual(sum(isinstance(item, str) for item in outcomes), 1)
        self.assertEqual(self.ledger.raw_snapshot().record_count, 1)
        self.assertEqual((self.ledger.raw_usage().record_count,
                          self.ledger.raw_usage().total_payload_bytes), (1, 3))
        winner = "event-1" if self.ledger.get_raw("event-1") else "event-2"
        self.assertFalse(self.ledger.append_raw(b"abc", winner, **limits).inserted)
        with self.assertRaisesRegex(ValueError, "max_total_raw_payload_bytes"):
            self.ledger.append_raw(b"x", "extra", max_raw_records=2,
                                   max_total_raw_payload_bytes=3)
        self.assertEqual(self.ledger.raw_count(), 1)

    def test_existing_raw_rows_are_counted_when_usage_table_is_created(self):
        path = Path(self.directory.name) / "legacy.sqlite"
        with closing(sqlite3.connect(path)) as conn:
            with conn:
                conn.execute("CREATE TABLE raw_events (event_id TEXT PRIMARY KEY, received_at TEXT NOT NULL, "
                             "payload BLOB NOT NULL, topic TEXT NOT NULL, qos INTEGER NOT NULL, "
                             "retained INTEGER NOT NULL)")
                conn.execute("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?, ?)",
                             ("legacy", "2026-10-20T00:00:00+00:00", b"abc", "", 0, 0))
        migrated = SQLiteLedger(path)
        self.assertIsNone(migrated.get_raw("legacy").dup)
        with self.assertRaisesRegex(ValueError, "max_raw_records"):
            migrated.append_raw(b"x", max_raw_records=1, max_total_raw_payload_bytes=4)
        with self.assertRaisesRegex(ValueError, "max_total_raw_payload_bytes"):
            migrated.append_raw(b"x", max_raw_records=2, max_total_raw_payload_bytes=3)
        inserted = migrated.append_raw(
            b"x", dup=True, max_raw_records=2, max_total_raw_payload_bytes=4,
        )
        self.assertTrue(inserted.inserted)
        self.assertIs(migrated.get_raw(inserted.identifier).dup, True)
        self.assertEqual((migrated.raw_snapshot().record_count,
                          migrated.raw_snapshot().total_payload_bytes,
                          migrated.raw_snapshot().largest_payload_bytes), (2, 4, 3))
        self.assertEqual((migrated.raw_usage().record_count,
                          migrated.raw_usage().total_payload_bytes), (2, 4))

    def test_document_batch_rolls_back_report_when_a_label_conflicts(self):
        self.ledger.append_document("labels", "label-1", {"value": "original"})
        with self.assertRaises(ImmutableConflict):
            self.ledger.append_documents_batch([
                DocumentInput("results", "report-1", {"status": "ready"}),
                DocumentInput("labels", "label-1", {"value": "changed"}),
            ], max_records=2)
        self.assertIsNone(self.ledger.get_document("results", "report-1"))
        self.assertEqual(self.ledger.get_document("labels", "label-1"), {"value": "original"})

    def test_watch_checkpoint_requires_report_and_never_regresses(self):
        with self.assertRaisesRegex(ValueError, "existing report"):
            self.ledger.commit_watch_checkpoint("analysis-a", 1, "missing")
        self.ledger.append_document("results", "report-1", {"status": "ready"})
        self.ledger.append_document("results", "report-2", {"status": "ready"})
        first = self.ledger.commit_watch_checkpoint("analysis-a", 1, "report-1")
        self.assertEqual(self.ledger.commit_watch_checkpoint("analysis-a", 1, "report-1"), first)
        with self.assertRaises(ImmutableConflict):
            self.ledger.commit_watch_checkpoint("analysis-a", 1, "report-2")
        second = self.ledger.commit_watch_checkpoint("analysis-a", 2, "report-2")
        self.assertEqual(self.ledger.commit_watch_checkpoint("analysis-a", 1, "report-1"), second)
        self.assertEqual(self.ledger.get_watch_checkpoint("analysis-a"), second)

    def test_offline_batch_is_atomic_and_idempotent(self):
        rows = [RawInput(b"first", event_id="one", topic="sample/one"),
                RawInput(b"second", event_id="two", topic="sample/two")]
        first = self.ledger.append_raw_batch(rows, max_records=2)
        second = self.ledger.append_raw_batch(rows, max_records=2)
        self.assertEqual([item.inserted for item in first], [True, True])
        self.assertEqual([item.inserted for item in second], [False, False])
        with self.assertRaises(ImmutableConflict):
            self.ledger.append_raw_batch([
                RawInput(b"third", event_id="three"),
                RawInput(b"different", event_id="one"),
            ], max_records=2)
        self.assertEqual(self.ledger.raw_count(), 2)
        self.assertIsNone(self.ledger.get_raw("three"))

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        self.ledger = SQLiteLedger(Path(self.directory.name) / "ledger.sqlite")

    def tearDown(self):
        self.directory.cleanup()

    def test_raw_bytes_are_immutable_and_retransmission_is_idempotent(self):
        original = b'{ "value": 7, "unit": "kWh" }'
        outcome = self.ledger.append_raw(original, "gateway-42")
        self.assertTrue(outcome.inserted)
        self.assertEqual(self.ledger.get_raw("gateway-42").payload, original)
        self.assertFalse(self.ledger.append_raw(original, "gateway-42").inserted)
        with self.assertRaises(ImmutableConflict):
            self.ledger.append_raw(b'{"value":8}', "gateway-42")
        self.assertEqual(len(list(self.ledger.iter_raw())), 1)

    def test_labels_can_be_recreated_without_changing_raw(self):
        event = self.ledger.append_raw(b'{"value":7}')
        self.ledger.append_document(
            "labels", "label-rule-v1", {"raw_event_id": event.identifier, "label": "normal"}
        )
        self.ledger.append_document(
            "labels", "label-operator-v2", {"raw_event_id": event.identifier, "label": "anomaly"}
        )
        self.assertEqual(len(list(self.ledger.iter_documents("labels"))), 2)
        self.assertEqual(self.ledger.get_raw(event.identifier).payload, b'{"value":7}')
        with self.assertRaises(ImmutableConflict):
            self.ledger.append_document("labels", "label-rule-v1", {"label": "anomaly"})

    def test_interleaved_replay_does_not_lock_mqtt_writer(self):
        self.ledger.append_raw(b'{"value":1}')
        replay = self.ledger.iter_raw(batch_size=1)
        first = next(replay)
        self.assertEqual(first.payload, b'{"value":1}')
        self.ledger.append_raw(b'{"value":2}')
        self.assertEqual(self.ledger.raw_count(), 2)
        self.assertEqual(list(replay), [])  # finite snapshot at iterator start

    def test_size_snapshot_cannot_pull_in_later_payloads(self):
        self.ledger.append_raw(b"abc")
        snapshot = self.ledger.raw_snapshot()
        self.assertEqual((snapshot.record_count, snapshot.total_payload_bytes,
                          snapshot.largest_payload_bytes), (1, 3, 3))
        self.ledger.append_raw(b"later-payload")
        records = list(self.ledger.iter_raw(through_rowid=snapshot.high_watermark))
        self.assertEqual([record.payload for record in records], [b"abc"])

    def test_raw_page_keeps_snapshot_boundary_and_byte_limit(self):
        for index, payload in enumerate((b"abc", b"de", b"fghi")):
            self.ledger.append_raw(payload, f"event-{index}")
        snapshot = self.ledger.raw_snapshot()
        self.assertEqual(snapshot.largest_payload_bytes, 4)
        self.ledger.append_raw(b"future-payload", "event-future")
        self.assertEqual(self.ledger.raw_snapshot().largest_payload_bytes, 14)

        first = self.ledger.read_raw_page(
            after_rowid=0, through_rowid=snapshot.high_watermark,
            max_records=3, max_total_payload_bytes=5,
        )
        self.assertEqual([item.record.payload for item in first.items], [b"abc", b"de"])
        self.assertEqual(first.total_payload_bytes, 5)
        self.assertTrue(first.has_more)
        second = self.ledger.read_raw_page(
            after_rowid=first.next_after_rowid,
            through_rowid=snapshot.high_watermark,
            max_records=3, max_total_payload_bytes=5,
        )
        self.assertEqual([item.record.payload for item in second.items], [b"fghi"])
        self.assertEqual(second.items[0].rowid, second.next_after_rowid)
        self.assertFalse(second.has_more)
        self.assertEqual(self.ledger.read_raw_page(
            after_rowid=second.next_after_rowid,
            through_rowid=snapshot.high_watermark,
            max_records=3, max_total_payload_bytes=5,
        ).items, ())
        with self.assertRaisesRegex(ValueError, "page byte limit"):
            self.ledger.read_raw_page(
                after_rowid=second.next_after_rowid,
                through_rowid=self.ledger.raw_snapshot().high_watermark,
                max_records=1, max_total_payload_bytes=5,
            )

    def test_raw_page_rejects_invalid_limits(self):
        snapshot = self.ledger.raw_snapshot()
        with self.assertRaisesRegex(ValueError, "after_rowid"):
            self.ledger.read_raw_page(
                after_rowid=True, through_rowid=snapshot.high_watermark,
                max_records=1, max_total_payload_bytes=1,
            )
        with self.assertRaisesRegex(ValueError, "max_records"):
            self.ledger.read_raw_page(
                after_rowid=0, through_rowid=snapshot.high_watermark,
                max_records=0, max_total_payload_bytes=1,
            )

    def test_empty_mqtt_payload_is_preserved(self):
        event = self.ledger.append_raw(b"", topic="ems/retained", qos=1, retained=True)
        self.assertEqual(self.ledger.get_raw(event.identifier).payload, b"")

    def test_sqlite_rejects_accidental_raw_update_or_delete(self):
        event = self.ledger.append_raw(b'{"value":7}')
        with closing(sqlite3.connect(self.ledger.path)) as connection:
            with self.assertRaisesRegex(sqlite3.DatabaseError, "immutable"):
                connection.execute("UPDATE raw_events SET payload = ? WHERE event_id = ?", (b'{"value":8}', event.identifier))
            with self.assertRaisesRegex(sqlite3.DatabaseError, "immutable"):
                connection.execute("DELETE FROM raw_events WHERE event_id = ?", (event.identifier,))
        self.assertEqual(self.ledger.get_raw(event.identifier).payload, b'{"value":7}')


if __name__ == "__main__":
    unittest.main()

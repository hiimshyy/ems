import base64
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.sample_import import import_sample
from ems_ai.storage import SQLiteLedger


class OfflineSampleImportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.ledger = SQLiteLedger(self.root / "raw.sqlite3")
        self.export = self.root / "sample.jsonl"

    def _line(self, payload=b"\x00\xff", *, topic="iwoclouddat/DAT/device"):
        return json.dumps({
            "topic": topic,
            "payload_b64": base64.b64encode(payload).decode("ascii"),
            "qos": 1,
            "retained": False,
        }).encode("utf-8")

    def _import(self):
        return import_sample(
            self.ledger, self.export,
            max_records=10, max_export_bytes=4096,
            max_total_payload_bytes=1024,
        )

    def test_preserves_duplicate_deliveries_and_retry_is_idempotent(self):
        self.export.write_bytes(self._line() + b"\n" + self._line() + b"\n")
        first = self._import()
        second = self._import()
        self.assertEqual((first.records, first.inserted, first.total_payload_bytes), (2, 2, 4))
        self.assertEqual((second.inserted, second.already_present), (0, 2))
        records = list(self.ledger.iter_raw())
        self.assertEqual(len(records), 2)
        self.assertNotEqual(records[0].event_id, records[1].event_id)
        self.assertTrue(all(record.payload == b"\x00\xff" for record in records))
        self.assertTrue(all(record.topic == "iwoclouddat/DAT/device" for record in records))

    def test_invalid_later_line_writes_nothing(self):
        self.export.write_bytes(self._line() + b"\n" + b'{"topic":"missing other fields"}\n')
        with self.assertRaisesRegex(ValueError, "line 2"):
            self._import()
        self.assertEqual(self.ledger.raw_count(), 0)

    def test_invalid_base64_and_wildcard_topic_rejected(self):
        for changed in ({"payload_b64": "@@"}, {"topic": "foo/#"}):
            with self.subTest(changed=changed):
                record = json.loads(self._line())
                record.update(changed)
                self.export.write_text(json.dumps(record), encoding="utf-8")
                with self.assertRaises(ValueError):
                    self._import()
                self.assertEqual(self.ledger.raw_count(), 0)

    def test_duplicate_json_key_rejected(self):
        self.export.write_bytes(self._line().rstrip(b"}") + b',"qos":2}\n')
        with self.assertRaisesRegex(ValueError, "duplicate JSON key"):
            self._import()
        self.assertEqual(self.ledger.raw_count(), 0)

    def test_limits_prevent_import(self):
        self.export.write_bytes(self._line())
        with self.assertRaisesRegex(ValueError, "max_export_bytes"):
            import_sample(self.ledger, self.export, max_records=10,
                          max_export_bytes=1, max_total_payload_bytes=1024)
        with self.assertRaisesRegex(ValueError, "max_total_payload_bytes"):
            import_sample(self.ledger, self.export, max_records=10,
                          max_export_bytes=4096, max_total_payload_bytes=1)
        self.assertEqual(self.ledger.raw_count(), 0)


if __name__ == "__main__":
    unittest.main()

from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.contract import DuplicateJSONObjectKey, RawMeasurement
from ems_ai.ledger_adapter import iter_decoded
from ems_ai.schema_profile import profile_ledger
from ems_ai.storage import SQLiteLedger


class LedgerAdapterTests(unittest.TestCase):
    def test_valid_and_unknown_payloads_are_kept_for_replay(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            ledger.append_raw(b'{"meter_id":"m1"}', topic="ems/m1")
            ledger.append_raw(b"not json", topic="ems/m2")
            ledger.append_raw(b"\xff", topic="ems/m3")
            decoded = list(iter_decoded(ledger))
            self.assertEqual(decoded[0].measurement.payload, {"meter_id": "m1"})
            self.assertEqual(decoded[1].error, "payload_not_json_object")
            self.assertEqual(decoded[2].error, "payload_not_utf8")
            self.assertEqual(ledger.raw_count(), 3)

    def test_duplicate_json_keys_are_rejected_without_changing_l0(self):
        payloads = (
            b'{"meter_id":"first","meter_id":"second"}',
            b'{"nested":{"value":1,"value":2}}',
        )
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            for payload in payloads:
                ledger.append_raw(payload, topic="gateway/electric")
            decoded = list(iter_decoded(ledger))
            self.assertEqual([item.error for item in decoded],
                             ["payload_duplicate_json_key", "payload_duplicate_json_key"])
            self.assertEqual([item.payload for item in ledger.iter_raw()], list(payloads))
            profile = profile_ledger(ledger, max_records=2, max_payload_bytes=100)
            self.assertEqual(
                profile["topics"]["gateway/electric"]["payload_format_counts"]["invalid_json"], 2,
            )
            with self.assertRaises(DuplicateJSONObjectKey):
                RawMeasurement(payloads[0].decode("utf-8"),
                               datetime(2026, 10, 22, tzinfo=timezone.utc))

    def test_excessively_nested_json_is_a_decode_error_not_a_batch_crash(self):
        payload = b"[" * 10000 + b"0" + b"]" * 10000
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            ledger.append_raw(payload, topic="gateway/electric")
            decoded = list(iter_decoded(ledger))
            self.assertEqual(decoded[0].error, "payload_excessive_nesting")
            self.assertEqual(ledger.get_raw(decoded[0].event_id).payload, payload)
            profile = profile_ledger(ledger, max_records=1, max_payload_bytes=len(payload))
            self.assertEqual(
                profile["topics"]["gateway/electric"]["payload_format_counts"]["invalid_json"], 1,
            )


if __name__ == "__main__":
    unittest.main()

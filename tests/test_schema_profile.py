import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.schema_profile import profile_ledger
from ems_ai.storage import SQLiteLedger


class SchemaProfileTests(unittest.TestCase):
    def test_mixed_payloads_are_classified_without_exposing_values(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            ledger.append_raw(json.dumps({"meter_id": "secret-meter", "value": 42.5,
                                          "password": "private-token"}),
                              topic="gateway/electric", qos=1, dup=True)
            ledger.append_raw(json.dumps({"meter_id": 7, "value": None}),
                              topic="gateway/electric", retained=True)
            ledger.append_raw(b"\xff", topic="gateway/gas")
            ledger.append_raw(b"[1,2]", topic="gateway/gas")
            ledger.append_raw(b"{}", topic="gateway/gas")
            summary = profile_ledger(ledger, max_records=5, max_payload_bytes=1000)
            electric = summary["topics"]["gateway/electric"]
            self.assertEqual(electric["object_fields"]["meter_id"], ["number", "string"])
            self.assertEqual(electric["object_fields"]["value"], ["null", "number"])
            self.assertEqual(electric["qos_counts"]["1"], 1)
            self.assertEqual(electric["retained_messages"], 1)
            self.assertEqual(electric["mqtt_dup_flag_counts"],
                             {"true": 1, "false": 0, "unknown": 1})
            self.assertEqual(summary["topics"]["gateway/gas"]["json_root_types"],
                             {"array": 1, "object": 1})
            rendered = json.dumps(summary)
            self.assertNotIn("secret-meter", rendered)
            self.assertNotIn("private-token", rendered)

    def test_limits_fail_closed_and_oversize_is_not_decoded(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            ledger.append_raw(b'{"secret":"value"}', topic="gateway/water")
            summary = profile_ledger(ledger, max_records=1, max_payload_bytes=4)
            self.assertEqual(summary["topics"]["gateway/water"]["payload_format_counts"]["oversize"], 1)
            self.assertEqual(summary["topics"]["gateway/water"]["object_fields"], {})
            ledger.append_raw(b"{}", topic="gateway/water")
            with self.assertRaisesRegex(ValueError, "max_records"):
                profile_ledger(ledger, max_records=1, max_payload_bytes=100)


if __name__ == "__main__":
    unittest.main()

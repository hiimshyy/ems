"""Versioned arrival-order quality hints from bounded L1 pages."""

from datetime import timedelta
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.contract import Utility
from ems_ai.decode_worker import decode_worker_key, poll_decode_page
from ems_ai.engine import EngineConfig, StreamKey, StreamPlan
from ems_ai.quality_worker import poll_quality_page, quality_worker_key
from ems_ai.storage import SQLiteLedger


def _config(lateness: timedelta | None) -> EngineConfig:
    return EngineConfig(
        timedelta(hours=1),
        {StreamKey("gw", "electric-main", Utility.ELECTRIC, "power", "instant"):
         StreamPlan("kW")},
        allowed_lateness=lateness,
    )


def _payload(index: int, observed_at: str) -> bytes:
    return json.dumps({
        "schema_version": "1.0", "measurement_id": f"m-{index}",
        "source_id": "gw", "meter_id": "electric-main", "utility": "electric",
        "metric": "power", "kind": "instant", "value": index,
        "unit": "kW", "observed_at": observed_at,
    }).encode("utf-8")


class QualityWorkerTests(unittest.TestCase):
    def test_quality_hints_resume_and_change_version_with_lateness_policy(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            ledger = SQLiteLedger(path)
            data = (
                (_payload(1, "2026-10-20T01:00:00Z"), "2026-10-20T01:01:00+00:00"),
                (_payload(2, "2026-10-20T00:00:00Z"), "2026-10-20T01:01:00+00:00"),
                (b"unknown gateway format", "2026-10-20T01:02:00+00:00"),
                (_payload(4, "2026-10-20T02:00:00Z"), "2026-10-20T02:01:00+00:00"),
            )
            ids = []
            for payload, received in data:
                with patch.object(SQLiteLedger, "_now", return_value=received):
                    ids.append(ledger.append_raw(payload).identifier)
            config = _config(timedelta(minutes=5))
            source_key = decode_worker_key(config)
            while poll_decode_page(
                ledger, config, max_page_records=2,
                max_page_payload_bytes=4096, max_total_body_bytes=4096,
            ) is not None:
                pass
            with self.assertRaisesRegex(ValueError, "max_output_records"):
                poll_quality_page(
                    ledger, source_key, config, max_page_records=2,
                    max_page_body_bytes=4096, max_output_records=2,
                    max_total_output_bytes=4096,
                )
            key = quality_worker_key(source_key, config)
            self.assertIsNone(ledger.get_worker_checkpoint(key))
            self.assertEqual(ledger.get_worker_quality_events(key, ids[1]), ())

            first = poll_quality_page(
                ledger, source_key, config, max_page_records=2,
                max_page_body_bytes=4096, max_output_records=10,
                max_total_output_bytes=4096,
            )
            self.assertEqual((first.accepted, first.rejected,
                              first.out_of_order, first.late), (2, 0, 1, 1))
            reopened = SQLiteLedger(path)
            second = poll_quality_page(
                reopened, source_key, config, max_page_records=2,
                max_page_body_bytes=4096, max_output_records=10,
                max_total_output_bytes=4096,
            )
            self.assertEqual((second.accepted, second.rejected,
                              second.out_of_order, second.late), (1, 1, 0, 0))
            self.assertIsNone(poll_quality_page(
                reopened, source_key, config, max_page_records=2,
                max_page_body_bytes=4096, max_output_records=10,
                max_total_output_bytes=4096,
            ))
            self.assertEqual(reopened.get_worker_checkpoint(key).cursor_rowid, 4)
            self.assertEqual([event.code for event in
                              reopened.get_worker_quality_events(key, ids[1])],
                             ["late", "out_of_order"])
            self.assertEqual(reopened.get_worker_quality_events(key, ids[2]), ())

            relaxed = _config(None)
            self.assertEqual(decode_worker_key(relaxed), source_key)
            relaxed_key = quality_worker_key(source_key, relaxed)
            self.assertNotEqual(relaxed_key, key)
            while poll_quality_page(
                reopened, source_key, relaxed, max_page_records=2,
                max_page_body_bytes=4096, max_output_records=10,
                max_total_output_bytes=4096,
            ) is not None:
                pass
            self.assertEqual([event.code for event in
                              reopened.get_worker_quality_events(relaxed_key, ids[1])],
                             ["out_of_order"])


if __name__ == "__main__":
    unittest.main()

from datetime import timedelta
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.contract import Utility
from ems_ai.engine import EngineConfig, StreamKey, StreamPlan
from ems_ai.storage import SQLiteLedger
from ems_ai.watch_job import poll_analysis, poll_durable_analysis, watch_checkpoint_key
from ems_ai.batch_job import analyze_ledger


class WatchJobTests(unittest.TestCase):
    def test_durable_watch_restarts_and_keeps_snapshot_boundary(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            ledger = SQLiteLedger(path)
            key = StreamKey("gw", "meter", Utility.ELECTRIC, "power", "instant")
            config = EngineConfig(timedelta(hours=1), {key: StreamPlan("kW")})

            def add(index):
                return ledger.append_raw(json.dumps({
                    "schema_version": "1.0", "measurement_id": f"m{index}",
                    "source_id": "gw", "meter_id": "meter", "utility": "electric",
                    "metric": "power", "kind": "instant", "value": index + 1,
                    "unit": "kW", "observed_at": f"2026-10-20T0{index}:00:00Z",
                })).identifier

            first_id = add(0)
            original = analyze_ledger

            def arriving_during_analysis(*args, **kwargs):
                add(1)
                return original(*args, **kwargs)

            with patch("ems_ai.watch_job.analyze_ledger", side_effect=arriving_during_analysis):
                first = poll_durable_analysis(
                    ledger, config, max_records=3, max_total_payload_bytes=4096,
                    queue_results=True,
                )
            self.assertEqual(first.analyzed.snapshot.record_count, 1)
            report = ledger.get_document("results", first.analyzed.persisted.report_id)
            self.assertEqual(report["input_event_ids"], [first_id])
            self.assertIsNotNone(first.delivery)
            checkpoint_key = watch_checkpoint_key(config, queue_results=True)
            self.assertEqual(ledger.get_watch_checkpoint(checkpoint_key).high_watermark,
                             first.analyzed.snapshot.high_watermark)

            restarted = SQLiteLedger(path)
            second = poll_durable_analysis(
                restarted, config, max_records=3, max_total_payload_bytes=4096,
                queue_results=True,
            )
            self.assertEqual(second.analyzed.snapshot.record_count, 2)
            self.assertIsNone(poll_durable_analysis(
                SQLiteLedger(path), config, max_records=3,
                max_total_payload_bytes=4096, queue_results=True,
            ))
            self.assertEqual(restarted.pending_delivery_count(), 2)
            self.assertEqual(restarted.raw_count(), 2)

    def test_durable_watch_does_not_checkpoint_failed_outbox(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            key = StreamKey("gw", "meter", Utility.ELECTRIC, "power", "instant")
            config = EngineConfig(timedelta(hours=1), {key: StreamPlan("kW")})
            ledger.append_raw(b"invalid-json")
            checkpoint_key = watch_checkpoint_key(config, queue_results=True)
            with patch("ems_ai.watch_job.queue_report", side_effect=RuntimeError("outbox failed")):
                with self.assertRaisesRegex(RuntimeError, "outbox failed"):
                    poll_durable_analysis(
                        ledger, config, max_records=2, max_total_payload_bytes=4096,
                        queue_results=True,
                    )
            self.assertIsNone(ledger.get_watch_checkpoint(checkpoint_key))
            recovered = poll_durable_analysis(
                ledger, config, max_records=2, max_total_payload_bytes=4096,
                queue_results=True,
            )
            self.assertIsNotNone(recovered.delivery)
            self.assertEqual(len(list(ledger.iter_documents("results"))), 1)
            self.assertEqual(ledger.pending_delivery_count(), 1)

    def test_late_arrival_creates_a_new_report_without_rewriting_prior_result(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            key = StreamKey("gw", "meter", Utility.ELECTRIC, "power", "instant")
            config = EngineConfig(timedelta(hours=1), {key: StreamPlan("kW")})

            def add(hour):
                return ledger.append_raw(json.dumps({
                    "schema_version": "1.0", "measurement_id": f"m{hour}",
                    "source_id": "gw", "meter_id": "meter", "utility": "electric",
                    "metric": "power", "kind": "instant", "value": hour + 1,
                    "unit": "kW", "observed_at": f"2026-10-20T0{hour}:00:00Z",
                })).identifier

            first_event = add(0)
            add(2)
            first = poll_durable_analysis(
                ledger, config, max_records=3, max_total_payload_bytes=4096,
            )
            first_report = ledger.get_document("results", first.analyzed.persisted.report_id)
            self.assertEqual(first_report["analysis"]["streams"][0]["observations"][1]["quality"],
                             "missing")

            add(1)
            second = poll_durable_analysis(
                ledger, config, max_records=3, max_total_payload_bytes=4096,
            )
            second_report = ledger.get_document("results", second.analyzed.persisted.report_id)
            self.assertNotEqual(first.analyzed.persisted.report_id, second.analyzed.persisted.report_id)
            self.assertEqual(second_report["analysis"]["streams"][0]["observations"][1]["quality"],
                             "late")
            self.assertEqual(second_report["input_event_ids"][0], first_event)
            self.assertEqual(ledger.get_document("results", first.analyzed.persisted.report_id),
                             first_report)
            self.assertIsNone(poll_durable_analysis(
                SQLiteLedger(ledger.path), config, max_records=3,
                max_total_payload_bytes=4096,
            ))

    def test_poll_only_after_growth_and_replay_is_idempotent(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            key = StreamKey("gw", "meter", Utility.ELECTRIC, "power", "instant")
            config = EngineConfig(timedelta(hours=1), {key: StreamPlan("kW")})
            count, result = poll_analysis(
                ledger, config, max_records=2, max_total_payload_bytes=4096,
                previous_count=None,
            )
            self.assertEqual((count, result), (0, None))
            for index in range(2):
                ledger.append_raw(json.dumps({
                    "schema_version": "1.0", "measurement_id": f"m{index}",
                    "source_id": "gw", "meter_id": "meter", "utility": "electric",
                    "metric": "power", "kind": "instant", "value": index + 1,
                    "unit": "kW", "observed_at": f"2026-10-20T0{index}:00:00Z",
                }))
                count, result = poll_analysis(
                    ledger, config, max_records=2, max_total_payload_bytes=4096,
                    previous_count=count,
                )
                self.assertIsNotNone(result)
                self.assertEqual(result.analyzed.raw_count, index + 1)
                same_count, no_result = poll_analysis(
                    ledger, config, max_records=2, max_total_payload_bytes=4096,
                    previous_count=count,
                )
                self.assertEqual(same_count, count)
                self.assertIsNone(no_result)
            replay_count, replay = poll_analysis(
                ledger, config, max_records=2, max_total_payload_bytes=4096,
                previous_count=None,
            )
            self.assertEqual(replay_count, 2)
            self.assertEqual(replay.persisted.report_id, result.persisted.report_id)
            self.assertEqual(len(list(ledger.iter_documents("results"))), 2)

    def test_watch_fails_loudly_at_record_bound(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            ledger.append_raw(b"{}")
            ledger.append_raw(b"{}")
            key = StreamKey("gw", "meter", Utility.ELECTRIC, "power", "instant")
            config = EngineConfig(timedelta(hours=1), {key: StreamPlan("kW")})
            with self.assertRaisesRegex(ValueError, "bounded PoC watch cannot continue"):
                poll_analysis(ledger, config, max_records=1,
                              max_total_payload_bytes=4096, previous_count=None)


if __name__ == "__main__":
    unittest.main()

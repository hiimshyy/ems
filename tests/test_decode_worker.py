"""Bounded, restartable schema materialization without touching immutable L0."""

from datetime import timedelta
from decimal import Decimal
import json
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.config import load_engine_config
from ems_ai.anomaly import SeverityBands, ThresholdRule
from ems_ai.contract import MeasurementKind, MetricSpec, Utility
from ems_ai.decode_worker import decode_worker_key, poll_decode_page
from ems_ai.engine import EngineConfig, ForecastPlan, StreamKey, StreamPlan
from ems_ai.storage import SQLiteLedger


def _config() -> EngineConfig:
    return EngineConfig(
        timedelta(hours=1),
        {StreamKey("gw1", "m1", Utility.ELECTRIC, "power", "instant"):
         StreamPlan("kW")},
    )


def _payload(measurement_id: str, value: object = 20) -> bytes:
    return json.dumps({
        "schema_version": "1.0", "measurement_id": measurement_id,
        "source_id": "gw1", "meter_id": "m1", "utility": "electric",
        "metric": "power", "kind": "instant", "value": value, "unit": "kW",
        "observed_at": "2026-10-20T01:00:00Z",
        "metadata": {"token": "sensitive-value"},
    }).encode("utf-8")


class DecodeWorkerTests(unittest.TestCase):
    def test_rule_or_forecast_configuration_does_not_redecode_l1(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            event_id = ledger.append_raw(_payload("m1")).identifier
            config = _config()
            first = poll_decode_page(
                ledger, config, max_page_records=1,
                max_page_payload_bytes=4096, max_total_body_bytes=4096,
            )
            stream = next(iter(config.plans))
            revised = EngineConfig(
                timedelta(minutes=30),
                {stream: StreamPlan("kW", (
                    ThresholdRule("different-rule", "v2", 1,
                                  SeverityBands(3, 5), upper=10),
                ), forecast=ForecastPlan("forecast-v2", "last_value", 2, 6))},
                allowed_lateness=timedelta(minutes=5),
            )
            self.assertEqual(decode_worker_key(revised), first.worker_key)
            self.assertIsNone(poll_decode_page(
                ledger, revised, max_page_records=1,
                max_page_payload_bytes=4096, max_total_body_bytes=4096,
            ))
            self.assertEqual(ledger.get_worker_l1(first.worker_key, event_id).status,
                             "accepted")

    def test_three_utilities_are_redecoded_under_a_new_registry_without_changing_l0(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            fixture = (Path(__file__).resolve().parents[1]
                       / "src/ems_ai/fixtures/synthetic-config.json")
            config = load_engine_config(fixture)
            examples = (
                ("electric", "electric-main", "active_power", "instant", 1000, "W", None),
                ("water", "water-main", "volume", "counter", 2000, "L", None),
                ("gas", "gas-main", "volume", "interval", 3.5, "Nm3",
                 "2026-10-20T00:00:00Z"),
            )
            ids = []
            payloads = []
            for utility, meter, metric, kind, value, unit, start in examples:
                body = {
                    "schema_version": "1.0", "measurement_id": f"{utility}-1",
                    "source_id": "synthetic-ems", "meter_id": meter,
                    "utility": utility, "metric": metric, "kind": kind,
                    "value": value, "unit": unit,
                    "observed_at": "2026-10-20T01:00:00Z",
                }
                if start is not None:
                    body["interval_start"] = start
                raw = json.dumps(body).encode("utf-8")
                payloads.append(raw)
                ids.append(ledger.append_raw(raw).identifier)
            key = decode_worker_key(config)
            first = poll_decode_page(
                ledger, config, max_page_records=2,
                max_page_payload_bytes=4096, max_total_body_bytes=4096,
            )
            second = poll_decode_page(
                ledger, config, max_page_records=2,
                max_page_payload_bytes=4096, max_total_body_bytes=4096,
            )
            self.assertEqual((first.accepted, second.accepted), (2, 1))
            self.assertEqual(
                [ledger.get_worker_l1(key, event_id).body["value"] for event_id in ids],
                ["1.000", "2.000", "3.5"],
            )

            registry = dict(config.metric_registry)
            registry[(Utility.ELECTRIC, "active_power", MeasurementKind.INSTANT)] = MetricSpec(
                Utility.ELECTRIC, "active_power", MeasurementKind.INSTANT, "kW",
                {"W": Decimal("0.002")},
            )
            revised_config = EngineConfig(
                config.bucket_width, config.plans, registry,
                config.expected_periods, config.allowed_lateness,
            )
            revised_key = decode_worker_key(revised_config)
            self.assertNotEqual(revised_key, key)
            while poll_decode_page(
                ledger, revised_config, max_page_records=2,
                max_page_payload_bytes=4096, max_total_body_bytes=4096,
            ) is not None:
                pass
            self.assertEqual(ledger.get_worker_l1(revised_key, ids[0]).body["value"],
                             "2.000")
            self.assertEqual(ledger.get_worker_l1(key, ids[0]).body["value"], "1.000")
            self.assertEqual([ledger.get_raw(event_id).payload for event_id in ids], payloads)

    def test_pages_resume_across_restart_and_keep_rejections_out_of_l0(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            ledger = SQLiteLedger(path)
            good = ledger.append_raw(_payload("good"), topic="ems/m1").identifier
            bad = ledger.append_raw(_payload("bad", "not-a-number"), topic="ems/m1").identifier
            unknown = ledger.append_raw(b"unknown gateway format", topic="ems/unknown").identifier
            config = _config()
            key = decode_worker_key(config)

            first = poll_decode_page(
                ledger, config, max_page_records=2,
                max_page_payload_bytes=4096, max_total_body_bytes=4096,
            )
            self.assertEqual((first.accepted, first.rejected), (1, 1))
            self.assertTrue(first.has_more_at_snapshot)
            reopened = SQLiteLedger(path)
            valid = reopened.get_worker_l1(key, good)
            self.assertEqual(valid.status, "accepted")
            self.assertEqual(valid.body["value"], "20")
            self.assertEqual(valid.body["validation_scope"], "schema_only")
            self.assertNotIn("quality_flags", valid.body)
            rejected = reopened.get_worker_l1(key, bad)
            self.assertEqual(rejected.status, "rejected")
            self.assertEqual(rejected.body["issues"][0]["code"], "invalid_value")
            self.assertNotIn("sensitive-value", json.dumps(valid.body))
            self.assertNotIn("sensitive-value", json.dumps(rejected.body))
            self.assertEqual(reopened.get_raw(bad).payload, _payload("bad", "not-a-number"))

            second = poll_decode_page(
                reopened, config, max_page_records=2,
                max_page_payload_bytes=4096, max_total_body_bytes=4096,
            )
            self.assertEqual((second.accepted, second.rejected), (0, 1))
            self.assertEqual(reopened.get_worker_l1(key, unknown).body["stage"], "decode")
            self.assertIsNone(poll_decode_page(
                reopened, config, max_page_records=2,
                max_page_payload_bytes=4096, max_total_body_bytes=4096,
            ))
            self.assertEqual(reopened.get_worker_checkpoint(key).cursor_rowid,
                             reopened.raw_snapshot().high_watermark)
            l1_first = reopened.read_worker_l1_page(
                worker_key=key, after_rowid=0,
                through_rowid=second.cursor_rowid,
                max_records=2, max_total_body_bytes=4096,
            )
            self.assertEqual([item.raw_event_id for item in l1_first.items], [good, bad])
            self.assertTrue(l1_first.has_more)
            l1_second = reopened.read_worker_l1_page(
                worker_key=key, after_rowid=l1_first.next_after_rowid,
                through_rowid=second.cursor_rowid,
                max_records=2, max_total_body_bytes=4096,
            )
            self.assertEqual([item.raw_event_id for item in l1_second.items], [unknown])
            self.assertFalse(l1_second.has_more)
            with self.assertRaisesRegex(ValueError, "page byte limit"):
                reopened.read_worker_l1_page(
                    worker_key=key, after_rowid=0,
                    through_rowid=second.cursor_rowid,
                    max_records=2, max_total_body_bytes=1,
                )
            with self.assertRaisesRegex(ValueError, "committed decode cursor"):
                reopened.read_worker_l1_page(
                    worker_key=key, after_rowid=0,
                    through_rowid=second.cursor_rowid + 1,
                    max_records=2, max_total_body_bytes=4096,
                )

    def test_output_limit_failure_keeps_cursor_and_l1_unchanged(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            event_id = ledger.append_raw(_payload("m1")).identifier
            config = _config()
            key = decode_worker_key(config)
            with self.assertRaisesRegex(ValueError, "max_total_body_bytes"):
                poll_decode_page(
                    ledger, config, max_page_records=1,
                    max_page_payload_bytes=4096, max_total_body_bytes=1,
                )
            self.assertIsNone(ledger.get_worker_checkpoint(key))
            self.assertIsNone(ledger.get_worker_l1(key, event_id))
            self.assertIsNotNone(poll_decode_page(
                ledger, config, max_page_records=1,
                max_page_payload_bytes=4096, max_total_body_bytes=4096,
            ))


if __name__ == "__main__":
    unittest.main()

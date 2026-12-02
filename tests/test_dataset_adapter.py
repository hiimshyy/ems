"""Replay-to-dataset integration with persisted label creation metadata."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.anomaly import SeverityBands, ThresholdRule  # noqa: E402
from ems_ai.batch_job import analyze_ledger  # noqa: E402
from ems_ai.contract import Utility  # noqa: E402
from ems_ai.dataset import build_labeled_dataset  # noqa: E402
from ems_ai.dataset_adapter import (  # noqa: E402
    DatasetAdapterError,
    engine_result_to_feature_rows,
    load_rule_labels,
    stream_id_for_key,
)
from ems_ai.engine import EngineConfig, StreamKey, StreamPlan  # noqa: E402
from ems_ai.features import FeatureSpec  # noqa: E402
from ems_ai.storage import SQLiteLedger  # noqa: E402


HOUR = timedelta(hours=1)
START = datetime(2026, 10, 20, tzinfo=timezone.utc)


def payload(measurement_id: str, hour: int, value: float) -> dict[str, object]:
    return {
        "schema_version": "1.0",
        "measurement_id": measurement_id,
        "source_id": "gw-1",
        "meter_id": "main-1",
        "utility": "electric",
        "metric": "power",
        "kind": "instant",
        "value": value,
        "unit": "kW",
        "observed_at": (START + HOUR * hour).isoformat().replace("+00:00", "Z"),
    }


class DatasetAdapterTests(unittest.TestCase):
    def test_replay_to_grid_persisted_labels_and_time_split(self) -> None:
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            ledger.append_raw(json.dumps(payload("p-1", 1, 20)), event_id="raw-1")
            ledger.append_raw(json.dumps(payload("p-2", 6, 30)), event_id="raw-2")
            key = StreamKey("gw-1", "main-1", Utility.ELECTRIC, "power", "instant")
            rule = ThresholdRule("high-power", "rule-v1", 1, SeverityBands(3, 5), upper=10)
            config = EngineConfig(HOUR, {key: StreamPlan("kW", (rule,))})

            replay = analyze_ledger(ledger, config, max_records=2, max_total_payload_bytes=4096)
            by_stream = engine_result_to_feature_rows(
                replay.analyzed,
                resolution=HOUR,
                spec=FeatureSpec(lags=(1,), rolling_windows=(2,)),
                max_points_per_stream=6,
                accepted_qualities=frozenset({"valid"}),
            )
            stream_id = stream_id_for_key(key)
            rows = by_stream[stream_id]
            self.assertEqual(len(rows), 6)
            self.assertEqual([row.timestamp for row in rows], [START + HOUR * hour for hour in range(2, 8)])
            self.assertEqual([row.observation_valid for row in rows], [True, False, False, False, False, True])
            self.assertIsNone(rows[-1].features["lag_1"])

            labels = load_rule_labels(
                ledger,
                report_id=replay.persisted.report_id,
                rule_id="high-power",
                bucket_width=HOUR,
                max_records=2,
            )
            self.assertEqual(len(labels), 2)
            self.assertEqual({item.stream_id for item in labels}, {stream_id})
            self.assertEqual({item.version for item in labels}, {replay.persisted.report_id})
            self.assertEqual({item.provenance["rule_version"] for item in labels}, {"rule-v1"})
            self.assertEqual(
                {item.label_id: item.created_at for item in labels},
                {record.doc_id: record.created_at for record in ledger.iter_document_records("labels")},
            )
            self.assertEqual([(item.start, item.end) for item in labels], [
                (START + HOUR * 2, START + HOUR * 3),
                (START + HOUR * 7, START + HOUR * 8),
            ])

            dataset = build_labeled_dataset(
                rows,
                labels,
                label_version=replay.persisted.report_id,
                split_at=START + HOUR * 5,
                allow_retrospective_train_labels=True,
            )
            self.assertEqual(len(dataset.train), 1)
            self.assertEqual(len(dataset.test), 1)
            self.assertEqual(len(dataset.unlabeled), 4)
            self.assertEqual(dataset.train[0].label.source, "rule")
            self.assertEqual(dataset.test[0].label.provenance["rule_id"], "high-power")
            self.assertEqual(ledger.raw_count(), 2)

            with self.assertRaisesRegex(DatasetAdapterError, "max_points"):
                engine_result_to_feature_rows(
                    replay.analyzed,
                    resolution=HOUR,
                    spec=FeatureSpec(lags=(1,)),
                    max_points_per_stream=5,
                    accepted_qualities=frozenset({"valid"}),
                )
            with self.assertRaisesRegex(DatasetAdapterError, "max_records"):
                load_rule_labels(
                    ledger,
                    report_id=replay.persisted.report_id,
                    rule_id="high-power",
                    bucket_width=HOUR,
                    max_records=1,
                )
            with self.assertRaisesRegex(DatasetAdapterError, "bucket_width differs"):
                load_rule_labels(
                    ledger, report_id=replay.persisted.report_id,
                    rule_id="high-power", bucket_width=timedelta(minutes=30), max_records=2,
                )


if __name__ == "__main__":
    unittest.main()

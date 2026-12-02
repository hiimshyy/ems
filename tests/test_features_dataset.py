"""Causality and provenance checks for L2 features and L3 datasets."""

from __future__ import annotations

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.dataset import DatasetError, VersionedLabel, build_labeled_dataset  # noqa: E402
from ems_ai.features import FeatureInputError, FeatureSpec, build_features  # noqa: E402
from ems_ai.forecast import Sample  # noqa: E402


START = datetime(2026, 10, 20, tzinfo=timezone.utc)
HOUR = timedelta(hours=1)


def time(index: int) -> datetime:
    return START + HOUR * index


def series(values: list[float | None], bad: set[int] | None = None) -> list[Sample]:
    bad = bad or set()
    return [Sample(time(index), value, index not in bad) for index, value in enumerate(values)]


def label(
    label_id: str,
    start: int,
    end: int,
    *,
    value: str = "operator_review",
    source: str = "operator",
    version: str = "review-v2",
    created: int = 2,
    stream: str = "water-main",
) -> VersionedLabel:
    return VersionedLabel(
        label_id, stream, time(start), time(end), value, source, version, time(created)
    )


class FeatureTests(unittest.TestCase):
    def test_every_feature_uses_only_prior_observations(self) -> None:
        spec = FeatureSpec(lags=(1, 2), rolling_windows=(2,), rate_windows=(1,))
        first = build_features(
            series([10, 20, 30, 1_000]), stream_id="water-main", resolution=HOUR, spec=spec
        )
        changed = build_features(
            series([10, 20, 30, -1_000]), stream_id="water-main", resolution=HOUR, spec=spec
        )
        self.assertEqual(first[3].features, changed[3].features)
        self.assertEqual(first[3].features["lag_1"], 30)
        self.assertEqual(first[3].features["lag_2"], 20)
        self.assertEqual(first[3].features["rolling_mean_2"], 25)
        self.assertEqual(first[3].features["rolling_std_2"], 5)
        self.assertAlmostEqual(first[3].features["rate_per_second_1"], 10 / 3600)
        self.assertIsNone(first[1].features["rate_per_second_1"])

    def test_missing_quality_remains_visible_and_invalidates_exact_windows(self) -> None:
        spec = FeatureSpec(lags=(1,), rolling_windows=(2,), rate_windows=(1,))
        rows = build_features(
            series([10, 20, 999, 40, 50], bad={2}),
            stream_id="water-main",
            resolution=HOUR,
            spec=spec,
        )
        self.assertEqual(rows[2].sample.value, 999)
        self.assertFalse(rows[2].observation_valid)
        self.assertEqual(rows[2].features["lag_1"], 20)
        self.assertIsNone(rows[3].features["lag_1"])
        self.assertIsNone(rows[3].features["rolling_mean_2"])
        self.assertIsNone(rows[4].features["rolling_mean_2"])
        self.assertEqual(rows[4].features["lag_1"], 40)

    def test_missing_timestamp_needs_explicit_placeholder(self) -> None:
        with self.assertRaises(FeatureInputError):
            build_features(
                [Sample(time(0), 1), Sample(time(2), 2)],
                stream_id="water-main",
                resolution=HOUR,
                spec=FeatureSpec(lags=(1,)),
            )


class DatasetTests(unittest.TestCase):
    def setUp(self) -> None:
        self.rows = build_features(
            series([10, 20, 30, 40, 50]),
            stream_id="water-main",
            resolution=HOUR,
            spec=FeatureSpec(lags=(1,)),
        )

    def test_join_exact_version_and_time_split_with_provenance(self) -> None:
        first = label("verified-1", 1, 3, created=2)
        second = label("rule-2", 3, 5, value="normal", source="rule", created=5)
        obsolete = label("old", 0, 5, value="anomaly", version="rule-v1")
        dataset = build_labeled_dataset(
            self.rows,
            [first, second, obsolete],
            label_version="review-v2",
            split_at=time(3),
        )
        self.assertEqual([row.features.timestamp for row in dataset.train], [time(1), time(2)])
        self.assertEqual([row.features.timestamp for row in dataset.test], [time(3), time(4)])
        self.assertEqual([row.timestamp for row in dataset.unlabeled], [time(0)])
        self.assertEqual(dataset.train[0].target, "operator_review")
        self.assertEqual(dataset.train[0].label.label_id, "verified-1")
        self.assertEqual(dataset.train[0].label.source, "operator")
        self.assertEqual(dataset.train[0].label.version, "review-v2")
        self.assertEqual(dict(dataset.train[0].predictors), {"lag_1": 10})

    def test_labeled_missing_observation_is_not_silently_dropped(self) -> None:
        rows = build_features(
            series([10, None, 30]),
            stream_id="water-main",
            resolution=HOUR,
            spec=FeatureSpec(lags=(1,)),
        )
        dataset = build_labeled_dataset(
            rows, [label("missing-data", 1, 2, value="data_gap", created=1)],
            label_version="review-v2", split_at=time(2),
        )
        self.assertEqual(len(dataset.train), 1)
        self.assertIsNone(dataset.train[0].features.sample.value)
        self.assertFalse(dataset.train[0].features.observation_valid)
        self.assertEqual(dataset.train[0].target, "data_gap")

    def test_cross_split_overlap_and_future_created_train_label_rejected(self) -> None:
        with self.assertRaisesRegex(DatasetError, "crosses"):
            build_labeled_dataset(
                self.rows, [label("cross", 2, 4)],
                label_version="review-v2", split_at=time(3),
            )
        with self.assertRaisesRegex(DatasetError, "multiple labels"):
            build_labeled_dataset(
                self.rows, [label("a", 0, 2), label("b", 1, 3)],
                label_version="review-v2", split_at=time(3),
            )
        with self.assertRaisesRegex(DatasetError, "created after"):
            build_labeled_dataset(
                self.rows, [label("verified-later", 1, 2, created=4)],
                label_version="review-v2", split_at=time(3),
            )
        retrospective = build_labeled_dataset(
            self.rows, [label("verified-later", 1, 2, created=4)],
            label_version="review-v2", split_at=time(3),
            allow_retrospective_train_labels=True,
        )
        self.assertEqual(len(retrospective.train), 1)


if __name__ == "__main__":
    unittest.main()

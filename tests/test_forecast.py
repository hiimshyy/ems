"""Behavioral checks for timestamped, quality-aware forecast baselines."""

from __future__ import annotations

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.forecast import (  # noqa: E402
    InsufficientHistoryError,
    InvalidSeriesError,
    Sample,
    compare_baselines,
    forecast,
    walk_forward_evaluate,
)


RESOLUTION = timedelta(hours=1)
START = datetime(2026, 10, 20, tzinfo=timezone.utc)


def series(values: list[float | None], *, bad: set[int] | None = None) -> list[Sample]:
    bad = bad or set()
    return [
        Sample(START + RESOLUTION * index, value, quality_ok=index not in bad)
        for index, value in enumerate(values)
    ]


class ForecastTests(unittest.TestCase):
    def test_baselines_and_future_timestamps(self) -> None:
        samples = series([1, 2, 3, 4])
        latest = forecast(samples, resolution=RESOLUTION, horizon=3, model="last_value")
        self.assertEqual([p.value for p in latest.points], [4, 4, 4])
        self.assertEqual(
            [p.timestamp for p in latest.points],
            [START + RESOLUTION * index for index in (4, 5, 6)],
        )
        average = forecast(
            samples, resolution=RESOLUTION, horizon=2, model="moving_average", window=2
        )
        self.assertEqual([p.value for p in average.points], [3.5, 3.5])
        seasonal = forecast(
            samples, resolution=RESOLUTION, horizon=3, model="seasonal_naive", seasonal_period=2
        )
        self.assertEqual([p.value for p in seasonal.points], [3, 4, 3])

    def test_ets_and_additive_holt_winters(self) -> None:
        trend = forecast(series([10, 12]), resolution=RESOLUTION, horizon=2, model="ets")
        self.assertEqual([p.value for p in trend.points], [14, 16])
        seasonal = forecast(
            series([10, 20, 12, 22]),
            resolution=RESOLUTION,
            horizon=2,
            model="holt_winters",
            seasonal_period=2,
        )
        self.assertEqual([p.value for p in seasonal.points], [14, 24])
        full_cycle = forecast(
            series([8, 20, 30, 11, 23, 33]),
            resolution=RESOLUTION,
            horizon=3,
            model="holt_winters",
            seasonal_period=3,
        )
        self.assertEqual([p.value for p in full_cycle.points], [14, 26, 36])

    def test_bad_samples_break_training_contiguity(self) -> None:
        samples = series([1, 2, 900, 4, 5], bad={2})
        result = forecast(
            samples, resolution=RESOLUTION, horizon=1, model="moving_average", window=2
        )
        self.assertEqual(result.points[0].value, 4.5)
        self.assertEqual(result.training_samples, 2)
        with self.assertRaises(InsufficientHistoryError):
            forecast(
                samples,
                resolution=RESOLUTION,
                horizon=1,
                model="holt_winters",
                seasonal_period=2,
            )
        with self.assertRaises(InsufficientHistoryError):
            forecast(
                series([1, 2, None]), resolution=RESOLUTION, horizon=1, model="last_value"
            )

    def test_irregular_or_naive_timestamps_rejected(self) -> None:
        with self.assertRaises(InvalidSeriesError):
            forecast(
                [Sample(START, 1), Sample(START + 2 * RESOLUTION, 2)],
                resolution=RESOLUTION,
                horizon=1,
                model="last_value",
            )
        with self.assertRaises(InvalidSeriesError):
            forecast(
                [Sample(datetime(2026, 10, 20), 1)],
                resolution=RESOLUTION,
                horizon=1,
                model="last_value",
            )
        with self.assertRaises(InvalidSeriesError):
            forecast(
                [Sample(datetime(2026, 10, 20, tzinfo=timezone(timedelta(hours=7))), 1)],
                resolution=RESOLUTION,
                horizon=1,
                model="last_value",
            )

    def test_walk_forward_has_no_future_leakage(self) -> None:
        result = walk_forward_evaluate(
            series([1, 1, 1, 100]),
            resolution=RESOLUTION,
            steps_ahead=1,
            model="last_value",
            min_train_size=3,
        )
        self.assertEqual(result.evaluated, 1)
        self.assertEqual(result.mae, 99)
        self.assertEqual(result.wape, 0.99)
        self.assertEqual(result.skipped_insufficient_history, 2)

    def test_evaluation_counts_invalid_targets_and_zero_denominator(self) -> None:
        zeros = walk_forward_evaluate(
            series([0, 0, 0]), resolution=RESOLUTION, steps_ahead=1, model="last_value"
        )
        self.assertEqual(zeros.evaluated, 2)
        self.assertEqual(zeros.mae, 0)
        self.assertIsNone(zeros.wape)
        missing = walk_forward_evaluate(
            series([1, 2, 3, 4], bad={1}),
            resolution=RESOLUTION,
            steps_ahead=1,
            model="last_value",
        )
        self.assertEqual(missing.skipped_invalid_target, 1)
        self.assertEqual(missing.skipped_invalid_history, 1)
        self.assertEqual(missing.evaluated, 1)

    def test_compare_all_baselines_uses_common_warmup(self) -> None:
        results = compare_baselines(
            series([10, 20, 12, 22, 14, 24, 16, 26]),
            resolution=RESOLUTION,
            steps_ahead=1,
            moving_window=2,
            seasonal_period=2,
        )
        self.assertEqual(
            set(results),
            {"last_value", "moving_average", "seasonal_naive", "ets", "holt_winters"},
        )
        self.assertEqual({result.evaluated for result in results.values()}, {4})
        self.assertEqual(results["seasonal_naive"].mae, 2)

    def test_comparison_only_uses_common_contiguous_history(self) -> None:
        results = compare_baselines(
            series([1, 2, 3, 4, 0, 6, 7, 8, 9, 10], bad={4}),
            resolution=RESOLUTION,
            steps_ahead=1,
            moving_window=2,
            seasonal_period=2,
        )
        self.assertEqual({result.evaluated for result in results.values()}, {1})

    def test_nonnegative_comparison_keeps_folds_and_flags_negative_predictions(self) -> None:
        results = compare_baselines(
            series([10, 8, 6, 4, 2, 0, 0, 0, 0]),
            resolution=RESOLUTION, steps_ahead=1,
            moving_window=2, seasonal_period=2, value_domain="nonnegative",
        )
        self.assertEqual({item.evaluated for item in results.values()}, {5})
        self.assertEqual(results["last_value"].out_of_domain_predictions, 0)
        self.assertEqual(results["ets"].out_of_domain_predictions, 3)
        self.assertEqual(results["holt_winters"].out_of_domain_predictions, 3)

    def test_nonnegative_evaluation_rejects_negative_valid_observation(self) -> None:
        with self.assertRaisesRegex(InvalidSeriesError, "negative valid observation"):
            walk_forward_evaluate(
                series([1, -2, 3, 4]), resolution=RESOLUTION,
                steps_ahead=1, model="last_value", value_domain="nonnegative",
            )
        signed = walk_forward_evaluate(
            series([1, -2, 3, 4]), resolution=RESOLUTION,
            steps_ahead=1, model="last_value", value_domain="signed",
        )
        self.assertEqual(signed.evaluated, 3)


if __name__ == "__main__":
    unittest.main()

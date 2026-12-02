"""Incremental baseline must agree with finite batch replay on finalized buckets."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.anomaly import BaselineConfig, Observation, SeverityBands
from ems_ai.engine import _segmented_baseline
from ems_ai.incremental_baseline import (
    BaselineReplayRequired, advance_baseline, initial_baseline_state,
    restore_baseline_state,
)


BASE = datetime(2026, 10, 20, tzinfo=timezone.utc)
HOUR = timedelta(hours=1)
CONFIG = BaselineConfig("baseline-v1", 4, 3, 2, 1, SeverityBands(3, 5))


class IncrementalBaselineTests(unittest.TestCase):
    def test_ordered_steps_and_restored_state_match_batch_across_quality_and_gaps(self):
        observations = [
            Observation(BASE + HOUR * index, value, quality)
            for index, value, quality in (
                (0, 10, "valid"), (1, 10, "valid"), (2, 10, "valid"),
                (3, 20, "valid"), (4, None, "invalid"),
                (5, 10, "valid"), (6, 10, "valid"), (7, 10, "valid"),
                (8, 20, "valid"), (10, 10, "valid"), (11, 10, "valid"),
            )
        ]
        expected = _segmented_baseline(observations, CONFIG, HOUR)
        state = initial_baseline_state(CONFIG, HOUR)
        actual = []
        for index, observation in enumerate(observations):
            if index == 6:
                saved = json.loads(json.dumps(state.to_jsonable(), allow_nan=False))
                state = restore_baseline_state(saved, CONFIG, HOUR)
            state, detection = advance_baseline(state, [observation], CONFIG, HOUR)
            actual.append(detection)
            self.assertLessEqual(len(state.history), CONFIG.lookback)
        self.assertEqual(actual, expected)
        self.assertEqual([item.status for item in actual if item.timestamp in
                          {BASE + HOUR * 3, BASE + HOUR * 8}],
                         ["anomaly", "anomaly"])

    def test_old_bucket_requires_replay_and_config_drift_rejects_state(self):
        state = initial_baseline_state(CONFIG, HOUR)
        state, _ = advance_baseline(state, [Observation(BASE, 10)], CONFIG, HOUR)
        with self.assertRaises(BaselineReplayRequired):
            advance_baseline(state, [Observation(BASE, 11)], CONFIG, HOUR)
        changed = BaselineConfig("baseline-v1", 4, 3, 2, 2, SeverityBands(3, 5))
        with self.assertRaisesRegex(ValueError, "configuration"):
            restore_baseline_state(state.to_jsonable(), changed, HOUR)
        with self.assertRaisesRegex(ValueError, "configuration"):
            advance_baseline(state, [Observation(BASE + HOUR, 10)], changed, HOUR)

    def test_duplicate_finalized_bucket_is_data_quality_and_resets_history(self):
        state = initial_baseline_state(CONFIG, HOUR)
        state, _ = advance_baseline(state, [Observation(BASE, 10)], CONFIG, HOUR)
        state, detection = advance_baseline(
            state, [Observation(BASE + HOUR, 10), Observation(BASE + HOUR, 11)],
            CONFIG, HOUR,
        )
        self.assertEqual(detection.status, "data_quality")
        self.assertEqual(detection.evidence["issue"], "duplicate_timestamp")
        self.assertEqual(state.history, ())
        state, next_detection = advance_baseline(
            state, [Observation(BASE + HOUR * 2, 10)], CONFIG, HOUR,
        )
        self.assertEqual(next_detection.status, "insufficient_data")
        damaged = state.to_jsonable()
        damaged["history"][0]["value"] = float("nan")
        with self.assertRaisesRegex(ValueError, "finite"):
            restore_baseline_state(damaged, CONFIG, HOUR)


if __name__ == "__main__":
    unittest.main()

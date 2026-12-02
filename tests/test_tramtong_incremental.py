"""Incremental baseline scoring must match the batch path reading-for-reading.

The streaming state in ``tramtong_incremental`` reuses the batch scoring
primitives, so feeding readings one at a time (with a JSON save/restore in the
middle) must reproduce exactly what ``analyze_metric`` produces in batch on the
same input, including gap resets and PF load-gating.
"""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.anomaly import Observation  # noqa: E402
from ems_ai.tramtong_anomaly import (  # noqa: E402
    BASELINE_METRICS,
    analyze_metric,
    read_all,
)
from ems_ai.tramtong_anomaly import _baseline_config  # noqa: E402
from ems_ai.tramtong_incremental import IncrementalBaseline  # noqa: E402


DATA = Path(__file__).resolve().parents[1] / "data" / "tram-tong-20261028-29-overnight-trust.csv"
MAX_ROWS = 100_000


def _incremental(observations, config, split_at):
    """Score observations one by one, serializing+restoring state at split_at."""
    state = IncrementalBaseline(config=config)
    detections = []
    for i, obs in enumerate(observations):
        if i == split_at:
            state = IncrementalBaseline.from_json(state.to_json(), config)
        detections.append(state.advance(obs))
    return detections


class IncrementalMatchesBatchTests(unittest.TestCase):
    @unittest.skipUnless(DATA.exists(), f"real data not present: {DATA}")
    def test_incremental_equals_batch_on_real_data(self):
        metrics = ["average_current_a", "total_power_factor"]
        series, _ = read_all(str(DATA), metrics, max_rows=MAX_ROWS)
        for metric in metrics:
            observations = series[metric]
            batch = analyze_metric(observations, metric)
            config = _baseline_config(BASELINE_METRICS[metric])
            incr = _incremental(observations, config, split_at=len(observations) // 2)
            self.assertEqual(len(batch), len(incr), metric)
            for b, i in zip(batch, incr):
                self.assertEqual(b.status, i.status, f"{metric} @ {b.timestamp}")
                self.assertEqual(b.severity, i.severity, f"{metric} @ {b.timestamp}")
                self.assertEqual(b.score, i.score, f"{metric} @ {b.timestamp}")
                self.assertEqual(b.event_type, i.event_type, f"{metric} @ {b.timestamp}")

    @unittest.skipUnless(DATA.exists(), f"real data not present: {DATA}")
    def test_save_restore_at_every_quarter_still_matches(self):
        # A worker may persist at any point; try several split points on one metric.
        series, _ = read_all(str(DATA), ["average_current_a"], max_rows=MAX_ROWS)
        observations = series["average_current_a"]
        batch = analyze_metric(observations, "average_current_a")
        config = _baseline_config(BASELINE_METRICS["average_current_a"])
        n = len(observations)
        for split in (n // 4, n // 2, 3 * n // 4):
            incr = _incremental(observations, config, split_at=split)
            statuses_batch = [d.status for d in batch]
            statuses_incr = [d.status for d in incr]
            self.assertEqual(statuses_batch, statuses_incr, f"split at {split}")

    def test_repeated_or_earlier_timestamp_raises(self):
        # Batch turns equal timestamps into one duplicate_timestamp data_quality
        # result; scoring both readings one by one would diverge from it.
        start = datetime(2026, 10, 28, 9, 0, tzinfo=timezone.utc)
        twins = [Observation(start, 5.0), Observation(start, 5.0)]
        batch = analyze_metric(twins, "average_current_a")
        self.assertEqual([d.status for d in batch], ["data_quality"])
        state = IncrementalBaseline(config=_baseline_config(BASELINE_METRICS["average_current_a"]))
        state.advance(twins[0])
        for ts in (start, start - timedelta(seconds=1)):
            with self.assertRaises(ValueError):
                state.advance(Observation(ts, 5.0))
        self.assertEqual(len(state.history), 1)
        self.assertEqual(state.last_timestamp, start)


if __name__ == "__main__":
    unittest.main()

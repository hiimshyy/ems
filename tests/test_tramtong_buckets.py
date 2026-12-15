"""Bucketing (S3): alignment, coverage, energy deltas, batch == incremental."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from ems_ai.cleaning import CleaningStats, iter_clean_csv  # noqa: E402
from ems_ai.pipeline_config import BucketConfig, CleaningConfig  # noqa: E402
from ems_ai.tramtong_buckets import (  # noqa: E402
    BucketBuilder,
    bucket_index,
    build_buckets,
    dq_low_coverage_spans,
)
from synthetic_tramtong import build_rows, write_csv  # noqa: E402


CLEANING = CleaningConfig.from_mapping({
    "gap_seconds": 60.0, "pf_min_current_a": 1.0, "exclude_backlog": True,
    "phase_sum_tolerance": 0.01, "phase_sum_min_kw": 0.3, "counter_max_power_kw": 2000.0,
    "frozen_metrics": [],
})
BUCKETS = BucketConfig.from_mapping({
    "bucket_seconds": 900, "reference_rows_per_bucket": 30, "min_bucket_coverage": 0.5,
    "metrics": ["average_current_a", "total_active_power_kw"],
    "energy_counters": ["active_energy_import_kwh"],
})
CLEANING_80 = CleaningConfig.from_mapping({
    "gap_seconds": 60.0, "pf_min_current_a": 1.0, "exclude_backlog": True,
    "phase_sum_tolerance": 0.01, "phase_sum_min_kw": 0.3, "counter_max_power_kw": 80.0,
    "frozen_metrics": [],
})
STEP = 30.0
STREAM_METRICS = ["average_current_a", "total_active_power_kw", "active_energy_import_kwh"]


class BucketTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.raw = build_rows(
            count=480, step_seconds=STEP,                      # 4 hours = 16 full buckets
            gaps=((100, 600.0),), untrusted=((200, 215),), backlog=((330, 335),),
        )
        cls._dir = tempfile.TemporaryDirectory()
        path = write_csv(Path(cls._dir.name) / "s.csv", cls.raw)
        stats = CleaningStats()
        cls.rows = list(iter_clean_csv(path, STREAM_METRICS, CLEANING, stats,
                                       max_rows=2000, strict_order=True))
        cls.stats = stats

    @classmethod
    def tearDownClass(cls):
        cls._dir.cleanup()

    def test_buckets_are_utc_aligned_and_cover_every_row_once(self):
        buckets = list(build_buckets(self.rows, BUCKETS, CLEANING))
        self.assertEqual(sum(b.n_rows for b in buckets), len(self.rows))
        for b in buckets:
            self.assertEqual(int(b.start.timestamp()) % 900, 0)
            self.assertEqual(b.end - b.start, timedelta(seconds=900))
            self.assertEqual(bucket_index(b.start, 900), b.index)
            self.assertTrue(b.start <= b.first_ts <= b.last_ts < b.end)
        self.assertTrue(all(b.complete for b in buckets[:-1]))
        self.assertFalse(buckets[-1].complete)
        self.assertEqual([b.index for b in buckets], sorted({b.index for b in buckets}))

    def test_mean_min_max_use_only_valid_readings(self):
        buckets = list(build_buckets(self.rows, BUCKETS, CLEANING))
        for b in buckets:
            inside = [r for r in self.rows if b.start <= r.timestamp < b.end]
            valid = [r.values["average_current_a"].observation.value for r in inside
                     if r.values["average_current_a"].observation.quality == "valid"]
            m = b.metrics["average_current_a"]
            self.assertEqual(m.n_valid, len(valid))
            if valid:
                self.assertAlmostEqual(m.mean, sum(valid) / len(valid), places=9)
                self.assertEqual((m.minimum, m.maximum), (min(valid), max(valid)))

    def test_coverage_rule_and_context_flags(self):
        buckets = {b.index: b for b in build_buckets(self.rows, BUCKETS, CLEANING)}
        untrusted_row = self.rows[205].timestamp
        backlog_row = self.rows[332].timestamp
        a = buckets[bucket_index(untrusted_row, 900)]
        b = buckets[bucket_index(backlog_row, 900)]
        self.assertTrue(a.has_untrusted and b.has_backlog)
        for bucket in buckets.values():
            m = bucket.metrics["average_current_a"]
            self.assertEqual(m.valid, m.n_valid / 30 >= 0.5)
        sparse = [x for x in buckets.values() if x.metrics["average_current_a"].n_valid < 15]
        self.assertTrue(sparse)  # the 600 s silence leaves at least one thin bucket
        self.assertTrue(all(not x.metrics["average_current_a"].valid for x in sparse))

    def test_energy_delta_is_checked_and_none_across_the_gap(self):
        buckets = list(build_buckets(self.rows, BUCKETS, CLEANING))
        gap_bucket = next(b for b in buckets
                          if b.first_ts <= self.rows[100].timestamp <= b.last_ts)
        self.assertIsNone(gap_bucket.energy_delta["active_energy_import_kwh"])
        self.assertEqual(gap_bucket.energy_reason["active_energy_import_kwh"], "counter_jump")
        good = [b for b in buckets if b.energy_delta["active_energy_import_kwh"] is not None]
        self.assertGreater(len(good), 5)
        for b in good:
            self.assertGreaterEqual(b.energy_delta["active_energy_import_kwh"], 0.0)

    def test_counter_regress_invalidates_only_its_bucket(self):
        rows = build_rows(count=120, step_seconds=STEP)
        rows[70]["active_energy_import_kwh"] = "1.0"            # counter falls back
        with tempfile.TemporaryDirectory() as directory:
            path = write_csv(Path(directory) / "r.csv", rows)
            cleaned = list(iter_clean_csv(path, STREAM_METRICS, CLEANING, CleaningStats(),
                                          max_rows=500, strict_order=True))
        buckets = list(build_buckets(cleaned, BUCKETS, CLEANING))
        bad = [b for b in buckets if b.energy_reason["active_energy_import_kwh"] == "counter_jump"]
        self.assertEqual(len(bad), 1)
        self.assertIn(cleaned[70].timestamp, [r.timestamp for r in cleaned if bad[0].start <= r.timestamp < bad[0].end])

    def test_batch_equals_incremental_with_state_restore_at_any_row(self):
        batch = list(build_buckets(self.rows, BUCKETS, CLEANING))
        for split in (0, 1, 99, 100, 101, 215, 333, len(self.rows) // 2, len(self.rows) - 1):
            builder = BucketBuilder(BUCKETS, CLEANING)
            out = []
            for i, row in enumerate(self.rows):
                if i == split:
                    builder = BucketBuilder.from_json(builder.to_json(), BUCKETS, CLEANING)
                out.extend(builder.add(row))
            out.extend(builder.flush())
            self.assertEqual(out, batch, f"split at row {split}")

    def test_out_of_order_rows_and_foreign_state_are_refused(self):
        builder = BucketBuilder(BUCKETS, CLEANING)
        builder.add(self.rows[400])
        with self.assertRaises(ValueError):
            builder.add(self.rows[0])
        other = BucketConfig.from_mapping({
            "bucket_seconds": 900, "reference_rows_per_bucket": 30, "min_bucket_coverage": 0.5,
            "metrics": ["average_current_a"], "energy_counters": [],
        })
        with self.assertRaises(ValueError):
            BucketBuilder.from_json(builder.to_json(), other, CLEANING)

    def _energy_rows(self, counter_at, *, count, step):
        """Cleaned rows of one synthetic run whose import counter is ``counter_at(row_index)``."""
        rows = build_rows(count=count, step_seconds=step,
                          start=datetime(2026, 10, 28, 0, 0, tzinfo=timezone.utc))
        for i, row in enumerate(rows):
            row["active_energy_import_kwh"] = f"{counter_at(i):.4f}"
        with tempfile.TemporaryDirectory() as directory:
            path = write_csv(Path(directory) / "e.csv", rows)
            return list(iter_clean_csv(path, STREAM_METRICS, CLEANING_80, CleaningStats(),
                                       max_rows=count + 10, strict_order=True))

    def _energy_buckets(self, counter_at, *, count, step):
        """Buckets of one synthetic run whose import counter is ``counter_at(row_index)``, at 80 kW."""
        return list(build_buckets(self._energy_rows(counter_at, count=count, step=step),
                                  BUCKETS, CLEANING_80))

    def _assert_restore_matches_batch_at_every_row(self, cleaned):
        batch = list(build_buckets(cleaned, BUCKETS, CLEANING_80))
        for split in range(len(cleaned)):
            builder = BucketBuilder(BUCKETS, CLEANING_80)
            out = []
            for i, row in enumerate(cleaned):
                if i == split:
                    builder = BucketBuilder.from_json(builder.to_json(), BUCKETS, CLEANING_80)
                out.extend(builder.add(row))
            out.extend(builder.flush())
            self.assertEqual(out, batch, f"split at row {split}")
        return batch

    def test_counter_that_changed_mid_run_is_timed_from_its_last_change(self):
        # Rows 30 s apart. The counter ticks +0.1 at row 10 (300 s) and then holds.
        # Held 2070 s (rows 10 -> 79), then +30 kWh: 80 kW * 2070 s = 46 kWh allows it, although the
        # bucket floor alone (20 kWh) and the time since the previous reading (30 s) would not.
        long_hold = lambda i: 5.0 + 0.1 * (i >= 10) + 30.0 * (i >= 79)          # noqa: E731
        batch = self._assert_restore_matches_batch_at_every_row(
            self._energy_rows(long_hold, count=100, step=30.0))
        self.assertEqual({b.energy_reason["active_energy_import_kwh"] for b in batch}, {None})
        self.assertAlmostEqual(
            max(b.energy_delta["active_energy_import_kwh"] for b in batch), 30.0, places=6)
        # Ticks at row 40 (1200 s), held only 600 s (rows 40 -> 60), then +30 kWh. Timed from the
        # first reading (1800 s) the ceiling would be 40 kWh and pass; timed from the last change it is
        # the 900 s floor, 20 kWh, so one bucket is flagged.
        short_hold = lambda i: 5.0 + 0.1 * (i >= 40) + 30.0 * (i >= 60)         # noqa: E731
        batch = self._assert_restore_matches_batch_at_every_row(
            self._energy_rows(short_hold, count=100, step=30.0))
        reasons = [b.energy_reason["active_energy_import_kwh"] for b in batch]
        self.assertEqual(reasons.count("counter_jump"), 1)
        flagged = next(b for b in batch if b.energy_reason["active_energy_import_kwh"] == "counter_jump")
        self.assertEqual(flagged.start, datetime(2026, 10, 28, 0, 30, tzinfo=timezone.utc))  # row 60 = 1800 s

    def test_counter_ticks_seconds_apart_are_not_a_power_spike_at_80_kw(self):
        # Ticks of 0.1 kWh one row (1 s) and two rows apart: judged over a pair, 80 kW allows
        # only 0.022 kWh per second; judged over the bucket they are ordinary.
        buckets = self._energy_buckets(
            lambda i: 5.0 + 0.1 * (i >= 100) + 0.1 * (i >= 102), count=240, step=1.0)
        self.assertEqual(len(buckets), 1)
        self.assertIsNone(buckets[0].energy_reason["active_energy_import_kwh"])
        self.assertAlmostEqual(buckets[0].energy_delta["active_energy_import_kwh"], 0.2, places=6)

    def test_counter_ceiling_counts_time_since_the_counter_last_changed(self):
        # Held for the first 129 rows (3870 s), then +30 kWh: below 80 kW * 3870 s = 86 kWh.
        held = self._energy_buckets(lambda i: 5.0 + 30.0 * (i >= 129), count=130, step=30.0)
        self.assertEqual(held[-1].energy_reason["active_energy_import_kwh"], None)
        self.assertAlmostEqual(held[-1].energy_delta["active_energy_import_kwh"], 30.0, places=6)
        # Held only 600 s, then +30 kWh: above 80 kW * 900 s = 20 kWh, so the bucket is flagged.
        fast = self._energy_buckets(lambda i: 5.0 + 30.0 * (i >= 20), count=60, step=30.0)
        reasons = [b.energy_reason["active_energy_import_kwh"] for b in fast]
        self.assertEqual(reasons[0], "counter_jump")
        self.assertEqual(reasons.count("counter_jump"), 1)

    def test_state_from_before_the_change_time_was_tracked_is_refused(self):
        builder = BucketBuilder(BUCKETS, CLEANING)
        builder.add(self.rows[0])
        old = json.loads(builder.to_json())
        old["state_version"] = "tramtong-buckets-v1"
        old.pop("counter_changed")
        with self.assertRaises(ValueError):
            BucketBuilder.from_json(json.dumps(old), BUCKETS, CLEANING)
        self.assertIn("counter_changed", json.loads(builder.to_json()))

    def test_low_coverage_span_when_no_metric_is_valid(self):
        start = datetime(2026, 10, 28, 0, 0, tzinfo=timezone.utc)
        rows = build_rows(count=3, step_seconds=STEP, start=start)       # 3 rows of 30 needed
        with tempfile.TemporaryDirectory() as directory:
            path = write_csv(Path(directory) / "t.csv", rows)
            stats = CleaningStats()
            cleaned = list(iter_clean_csv(path, STREAM_METRICS, CLEANING, stats,
                                          max_rows=10, strict_order=True))
        buckets = list(build_buckets(cleaned, BUCKETS, CLEANING))
        dq_low_coverage_spans(buckets, stats)
        self.assertEqual([(s.type, s.rows_affected) for s in stats.spans], [("low_coverage", 3)])


if __name__ == "__main__":
    unittest.main()

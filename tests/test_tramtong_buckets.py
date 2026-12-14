"""Bucketing (S3): alignment, coverage, energy deltas, batch == incremental."""

from datetime import datetime, timedelta, timezone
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

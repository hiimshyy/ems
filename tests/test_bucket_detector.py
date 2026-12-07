"""Bucket robust z-score detector: behaviour, determinism, state restore, injection."""

from datetime import timedelta
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from ems_ai.bucket_detector import (  # noqa: E402
    BucketRobustZDetector,
    detections_hash,
    make_detector,
)
from ems_ai.cleaning import CleaningStats, iter_clean_csv  # noqa: E402
from ems_ai.pipeline_config import (  # noqa: E402
    BucketConfig,
    CleaningConfig,
    ConfigError,
    DetectorConfig,
)
from ems_ai.tramtong_buckets import build_buckets  # noqa: E402
from synthetic_tramtong import build_rows, inject_anomalies, write_csv  # noqa: E402


LOAD = ["average_current_a", "total_active_power_kw", "total_apparent_power_kva"]
CLEANING = CleaningConfig.from_mapping({
    "gap_seconds": 60.0, "pf_min_current_a": 1.0, "exclude_backlog": True,
    "phase_sum_tolerance": 0.01, "phase_sum_min_kw": 0.3, "counter_max_power_kw": 2000.0,
    "frozen_metrics": ["daily_max_active_power_kw"],
})
BUCKETS = BucketConfig.from_mapping({
    "bucket_seconds": 900, "reference_rows_per_bucket": 30, "min_bucket_coverage": 0.5,
    "metrics": LOAD, "energy_counters": [],
})
DETECTOR_BODY = {
    "detector_id": "bucket_robust_z", "model_version": "test-bucket-z-1", "metrics": LOAD,
    "lookback_buckets": 96, "min_history_buckets": 24, "max_gap_buckets": 2,
    "watch_score": 3.5, "medium_score": 6.0, "high_score": 10.0,
    "persist_buckets": 2, "same_direction": True,
    "min_scale_absolute": {"average_current_a": 0.5, "total_active_power_kw": 0.3,
                           "total_apparent_power_kva": 0.3},
    "min_scale_relative": 0.05, "flatline_metrics": LOAD, "flatline_seconds": 600.0,
    "flatline_severity": "medium",
}
DETECTOR = DetectorConfig.from_mapping(DETECTOR_BODY)
STEP = 30.0
ROWS_PER_BUCKET = 30


def _buckets(rows):
    with tempfile.TemporaryDirectory() as directory:
        path = write_csv(Path(directory) / "s.csv", rows)
        cleaned = list(iter_clean_csv(path, LOAD, CLEANING, CleaningStats(),
                                      max_rows=100_000, strict_order=True))
    return list(build_buckets(cleaned, BUCKETS, CLEANING))


def _run(rows):
    buckets = _buckets(rows)
    return buckets, BucketRobustZDetector(DETECTOR, CLEANING).score(buckets)


def _anomalies(detections, metric=None):
    return [d for d in detections if d.detection.status == "anomaly"
            and (metric is None or d.metric == metric)]


class DetectorBehaviourTests(unittest.TestCase):
    def test_quiet_series_has_warm_up_then_no_anomaly(self):
        _, detections = _run(build_rows(count=1500, step_seconds=STEP))     # 12.5 h
        warm = [d for d in detections if d.metric == LOAD[0]]
        self.assertTrue(all(d.detection.status == "insufficient_data" for d in warm[:24]))
        self.assertTrue(all(d.detection.status == "normal" for d in warm[24:-1]))
        self.assertEqual(warm[-1].detection.status, "data_quality")   # the bucket still filling at the end
        self.assertEqual(_anomalies(detections), [])

    def test_run_of_two_buckets_is_reported_one_bucket_is_not(self):
        rows = build_rows(count=1500, step_seconds=STEP)
        one = inject_anomalies(rows, [("spike", 900, ROWS_PER_BUCKET)])           # exactly 1 bucket
        two = inject_anomalies(rows, [("spike", 900, 2 * ROWS_PER_BUCKET)])       # 2 buckets
        self.assertEqual(_anomalies(_run(one)[1], "average_current_a"), [])
        found = _anomalies(_run(two)[1], "average_current_a")
        self.assertEqual(len(found), 1)                          # reported on the 2nd bucket
        detection = found[0].detection
        self.assertEqual(detection.event_type, "baseline_deviation")
        self.assertEqual(detection.severity, "high")
        self.assertEqual(detection.window_end - detection.window_start, timedelta(seconds=1800))
        self.assertEqual(detection.model_version, "test-bucket-z-1")

    def test_opposite_directions_do_not_make_a_run(self):
        rows = build_rows(count=1500, step_seconds=STEP)
        zigzag = inject_anomalies(rows, [("spike", 900, ROWS_PER_BUCKET), ("dip", 930, ROWS_PER_BUCKET)])
        self.assertEqual(_anomalies(_run(zigzag)[1], "average_current_a"), [])

    def test_thin_bucket_is_data_quality_and_breaks_the_run(self):
        rows = build_rows(count=1500, step_seconds=STEP, gaps=((960, 700.0),))
        rows = inject_anomalies(rows, [("spike", 900, 120)])
        buckets, detections = _run(rows)
        thin = [d for d in detections if d.detection.status == "data_quality"]
        self.assertTrue(thin)
        self.assertTrue(all(d.detection.evidence["issue"] == "low_coverage" for d in thin))
        self.assertTrue(all(d.detection.severity == "none" and d.detection.score is None for d in thin))

    def test_long_hole_clears_the_baseline(self):
        rows = build_rows(count=1500, step_seconds=STEP, gaps=((900, 3 * 3600.0),))
        _, detections = _run(rows)
        after = [d for d in detections if d.metric == LOAD[0] and d.detection.status != "data_quality"]
        statuses = [d.detection.status for d in after]
        self.assertIn("insufficient_data", statuses[30:])   # warm-up again after the hole

    def test_flatline_inside_a_bucket_is_an_anomaly_of_its_own(self):
        rows = build_rows(count=1500, step_seconds=STEP)
        flat = inject_anomalies(rows, [("flatline", 900, 25)])    # 24 steps x 30 s = 720 s >= 600 s
        found = _anomalies(_run(flat)[1])
        self.assertEqual({d.detection.event_type for d in found}, {"flatline"})
        self.assertEqual({d.metric for d in found}, set(LOAD))
        self.assertEqual({d.detection.severity for d in found}, {"medium"})
        short = inject_anomalies(rows, [("flatline", 900, 15)])   # 420 s < 600 s
        self.assertEqual(_anomalies(_run(short)[1]), [])


class DetectorContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        rows = build_rows(count=2400, step_seconds=STEP)
        rows = inject_anomalies(rows, [("spike", 1200, 90), ("drop", 1800, 90), ("flatline", 2200, 30)])
        cls.buckets, cls.detections = _run(rows)

    def test_same_input_same_config_same_hash(self):
        again = BucketRobustZDetector(DETECTOR, CLEANING).score(self.buckets)
        self.assertEqual(detections_hash(again), detections_hash(self.detections))
        self.assertEqual(len(detections_hash(again)), 64)

    def test_every_detection_carries_version_and_a_consistent_status(self):
        for item in self.detections:
            d = item.detection
            self.assertEqual(d.model_version, "test-bucket-z-1")
            if d.status == "anomaly":
                self.assertIn(d.event_type, {"baseline_deviation", "flatline"})
                self.assertIn(d.severity, {"low", "medium", "high"})
                self.assertIsNotNone(d.score)
            elif d.status == "data_quality":
                self.assertEqual((d.event_type, d.severity), ("data_quality", "none"))
            else:
                self.assertEqual((d.event_type, d.severity), ("none", "none"))

    def test_state_restore_at_any_bucket_equals_one_pass(self):
        for split in (0, 1, 24, 25, 60, len(self.buckets) - 1):
            detector = BucketRobustZDetector(DETECTOR, CLEANING)
            out = []
            for i, bucket in enumerate(self.buckets):
                if i == split:
                    detector = BucketRobustZDetector.from_json(detector.to_json(), DETECTOR, CLEANING)
                out.extend(detector.advance(bucket))
            self.assertEqual(out, self.detections, f"split at bucket {split}")

    def test_buckets_must_increase_and_foreign_state_is_refused(self):
        detector = BucketRobustZDetector(DETECTOR, CLEANING)
        detector.advance(self.buckets[5])
        with self.assertRaises(ValueError):
            detector.advance(self.buckets[5])
        other = DetectorConfig.from_mapping({**DETECTOR_BODY, "metrics": LOAD[:1],
                                             "flatline_metrics": []})
        with self.assertRaises(ValueError):
            BucketRobustZDetector.from_json(detector.to_json(), other, CLEANING)

    def test_config_is_strict(self):
        self.assertIsInstance(make_detector(DETECTOR, CLEANING), BucketRobustZDetector)
        frozen = DetectorConfig.from_mapping({
            **DETECTOR_BODY, "metrics": ["daily_max_active_power_kw"], "flatline_metrics": [],
            "min_scale_absolute": {"daily_max_active_power_kw": 1.0}})
        with self.assertRaisesRegex(ConfigError, "frozen_register"):
            BucketRobustZDetector(frozen, CLEANING)
        for key in DETECTOR_BODY:
            with self.assertRaises(ConfigError, msg=key):
                DetectorConfig.from_mapping({k: v for k, v in DETECTOR_BODY.items() if k != key})
        for key, bad in (("watch_score", 7.0), ("min_history_buckets", 2), ("persist_buckets", 0),
                         ("min_scale_absolute", {"average_current_a": 0.5}),
                         ("flatline_severity", "urgent"), ("flatline_metrics", ["x"])):
            with self.assertRaises(ConfigError, msg=key):
                DetectorConfig.from_mapping({**DETECTOR_BODY, key: bad})
        with self.assertRaisesRegex(ConfigError, "unknown detector_id"):
            make_detector(DetectorConfig.from_mapping({**DETECTOR_BODY, "detector_id": "other"}), CLEANING)


class InjectionTests(unittest.TestCase):
    """S4-4: 20 synthetic anomalies on a copy of an invented fixture; none are real data."""

    def test_at_least_18_of_20_injected_anomalies_are_found_and_none_come_from_dropped_rows(self):
        kinds = ["spike", "step", "drop", "flatline"] * 5
        rows = build_rows(count=96 * 120, step_seconds=STEP, seed=11)    # 4 days
        original = [dict(r) for r in rows]
        plan = []
        for number, kind in enumerate(kinds):
            first = 960 + number * 480                                  # every 4 h, from hour 8
            length = {"spike": 90, "step": 240, "drop": 90, "flatline": 30}[kind]
            plan.append((kind, first, length))
        injected = inject_anomalies(rows, plan)
        self.assertEqual(rows, original)                                # the input stays untouched
        buckets, detections = _run(injected)
        found = _anomalies(detections)
        hits = 0
        for kind, first, length in plan:
            start, end = (rows[first]["timestamp"], rows[first + length - 1]["timestamp"])
            if any(d.detection.window_start.isoformat().replace("+00:00", "Z") <= end
                   and d.detection.window_end.isoformat().replace("+00:00", "Z") >= start
                   for d in found):
                hits += 1
        self.assertGreaterEqual(hits, 18, f"found {hits}/20")
        injected_buckets = {b.index for b in buckets if any(
            b.start.isoformat().replace("+00:00", "Z") <= rows[first + length - 1]["timestamp"]
            and b.end.isoformat().replace("+00:00", "Z") >= rows[first]["timestamp"]
            for _, first, length in plan)}
        stray = [d for d in found if d.bucket_index not in injected_buckets
                 and not any(abs(d.bucket_index - i) <= 1 for i in injected_buckets)]
        self.assertEqual(stray, [])


if __name__ == "__main__":
    unittest.main()

"""The shared cleaning stage: config, reason codes, CSV/L1 agreement, reconciliation."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from ems_ai.anomaly import Observation  # noqa: E402
from ems_ai.cleaning import (  # noqa: E402
    FLAG_BACKLOG,
    FLAG_GAP_BEFORE,
    FLAG_PHASE_SKEW,
    FLAG_UNTRUSTED,
    CleaningStats,
    check_detector_metrics,
    clean_csv,
    counter_step,
    iter_clean_csv,
    phase_sum_skewed,
)
from ems_ai.pipeline_config import (  # noqa: E402
    CleaningConfig,
    ConfigError,
    parse_pipeline_config,
)
from ems_ai.tram_tong_l1_adapter import iter_clean_l1  # noqa: E402
from synthetic_tramtong import METRIC_COLUMNS, build_rows, write_csv  # noqa: E402


CLEANING = {
    "gap_seconds": 60.0,
    "pf_min_current_a": 1.0,
    "exclude_backlog": True,
    "phase_sum_tolerance": 0.01,
    "phase_sum_min_kw": 0.3,
    "counter_max_power_kw": 2000.0,
    "frozen_metrics": ["daily_max_active_power_kw"],
}
BUCKETS = {
    "bucket_seconds": 900,
    "reference_rows_per_bucket": 30,
    "min_bucket_coverage": 0.5,
    "metrics": ["average_current_a"],
    "energy_counters": ["active_energy_import_kwh"],
}
DETECTOR = {
    "detector_id": "bucket_robust_z", "model_version": "t-1", "metrics": ["average_current_a"],
    "lookback_buckets": 96, "min_history_buckets": 24, "max_gap_buckets": 2,
    "watch_score": 3.5, "medium_score": 6.0, "high_score": 10.0, "persist_buckets": 2,
    "same_direction": True, "min_scale_absolute": {"average_current_a": 0.5},
    "min_scale_relative": 0.05, "flatline_metrics": [], "flatline_seconds": 600.0,
    "flatline_severity": "medium",
}
GROUPING = {
    "source_id": "S", "meter_id": "m", "utility": "electric", "ruleset_id": "r",
    "episode_gap_seconds": 3600, "incident_gap_seconds": 3600, "report_min_severity": "medium",
}
METRICS = ["average_current_a", "total_power_factor", "total_active_power_kw",
           "active_energy_import_kwh"]


def _cfg(**changes):
    return CleaningConfig.from_mapping({**CLEANING, **changes})


class ConfigTests(unittest.TestCase):
    def test_every_key_is_required_and_unknown_keys_are_refused(self):
        self.assertEqual(_cfg().gap_seconds, 60.0)
        for key in CLEANING:
            body = {k: v for k, v in CLEANING.items() if k != key}
            with self.assertRaisesRegex(ConfigError, key):
                CleaningConfig.from_mapping(body)
        with self.assertRaisesRegex(ConfigError, "unknown"):
            CleaningConfig.from_mapping({**CLEANING, "extra": 1})

    def test_wrong_types_and_ranges_are_refused(self):
        for key, bad in (("gap_seconds", 0), ("gap_seconds", "60"), ("gap_seconds", True),
                         ("pf_min_current_a", float("nan")), ("exclude_backlog", 1),
                         ("frozen_metrics", "x"), ("frozen_metrics", ["a", "a"])):
            with self.assertRaises(ConfigError, msg=f"{key}={bad!r}"):
                CleaningConfig.from_mapping({**CLEANING, key: bad})

    def test_pipeline_config_hash_is_stable_and_key_order_free(self):
        a = parse_pipeline_config({"config_id": "x", "cleaning": CLEANING, "buckets": BUCKETS, "detector": DETECTOR, "grouping": GROUPING})
        b = parse_pipeline_config({"buckets": BUCKETS, "detector": DETECTOR, "grouping": GROUPING, "cleaning": dict(reversed(list(CLEANING.items()))), "config_id": "x"})
        self.assertEqual(a.sha256, b.sha256)
        self.assertEqual(len(a.sha256), 64)
        with self.assertRaises(ConfigError):
            parse_pipeline_config({"config_id": "x"})


class RuleTests(unittest.TestCase):
    def test_frozen_register_cannot_be_scored(self):
        check_detector_metrics(["average_current_a"], _cfg())
        with self.assertRaisesRegex(ConfigError, "daily_max_active_power_kw"):
            check_detector_metrics(["daily_max_active_power_kw"], _cfg())

    def test_phase_sum_skew_is_relative_and_ignores_tiny_loads(self):
        cfg = _cfg()
        self.assertFalse(phase_sum_skewed(30.0, [10.0, 10.0, 10.0], cfg))
        self.assertTrue(phase_sum_skewed(30.0, [10.0, 10.0, 9.0], cfg))      # 3.3 %
        self.assertFalse(phase_sum_skewed(30.0, [10.0, 10.0, 9.8], cfg))     # 0.7 %
        self.assertFalse(phase_sum_skewed(0.1, [0.0, 0.0, 0.0], cfg))        # below the floor
        self.assertFalse(phase_sum_skewed(None, [1.0, 1.0, 1.0], cfg))

    def test_counter_step_rejects_regress_gap_and_impossible_jump(self):
        cfg = _cfg()
        # No extra span: the judged window is the pair of readings, as before.
        def step(previous, current, seconds):
            return counter_step(previous, current, seconds, cfg, since_change_seconds=0.0,
                                min_window_seconds=0.0)
        self.assertEqual(step(10.0, 10.5, 30.0), (0.5, None))
        self.assertEqual(step(10.0, 9.9, 30.0), (None, "counter_jump"))
        self.assertEqual(step(10.0, 10.5, 61.0), (None, "counter_jump"))   # across a gap
        self.assertEqual(step(10.0, 10.0 + 2000.0 / 120 + 0.01, 30.0), (None, "counter_jump"))
        self.assertEqual(step(None, 10.0, 30.0), (None, None))

    def test_counter_ceiling_is_judged_over_the_longer_span_not_the_pair(self):
        cfg = _cfg(counter_max_power_kw=80.0)

        def step(previous, current, seconds, since, floor):
            return counter_step(previous, current, seconds, cfg, since_change_seconds=since,
                                min_window_seconds=floor)
        # One 0.1 kWh tick seen 2 s after the previous tick, readings 1 s apart: the pair alone
        # allows 80 kW * 1 s = 0.022 kWh. The bucket-width floor accepts it.
        self.assertEqual(step(5.0, 5.0 + 0.1, 1.0, 2.0, 0.0), (None, "counter_jump"))
        accepted, reason = step(5.0, 5.0 + 0.1, 1.0, 2.0, 900.0)
        self.assertIsNone(reason)
        self.assertAlmostEqual(accepted, 0.1)
        # Held for 1 h, then 30 kWh: 80 kW over the hour allows 80 kWh, so it is physical.
        self.assertEqual(step(5.0, 35.0, 30.0, 3600.0, 900.0), (30.0, None))
        # The same 30 kWh after only 10 min held is above 80 kW * 900 s = 20 kWh.
        self.assertEqual(step(5.0, 35.0, 30.0, 600.0, 900.0), (None, "counter_jump"))
        # The gap and regress rules do not depend on the span.
        self.assertEqual(step(5.0, 5.1, 61.0, 3600.0, 900.0), (None, "counter_jump"))
        self.assertEqual(step(5.0, 4.9, 30.0, 3600.0, 900.0), (None, "counter_jump"))


class CsvStageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = build_rows(
            count=400, step_seconds=2.4,
            gaps=((100, 150.0),), untrusted=((101, 120),), backlog=((200, 230),),
            low_load=((300, 310),),
        )
        cls._dir = tempfile.TemporaryDirectory()
        cls.path = write_csv(Path(cls._dir.name) / "s.csv", cls.rows)

    @classmethod
    def tearDownClass(cls):
        cls._dir.cleanup()

    def test_reasons_and_row_flags(self):
        stats = CleaningStats()
        rows = list(iter_clean_csv(self.path, METRICS, _cfg(), stats, max_rows=1000, strict_order=True))
        reasons = stats.metric_reasons["average_current_a"]
        self.assertEqual(reasons["backlog_replay"], 31)
        self.assertEqual(reasons["after_gap"], 20)
        pf = stats.metric_reasons["total_power_factor"]
        self.assertEqual(pf["pf_low_load"], 11)
        self.assertEqual(stats.gaps, 1)
        self.assertTrue(rows[100].flags & FLAG_GAP_BEFORE)
        self.assertTrue(rows[101].flags & FLAG_UNTRUSTED)
        self.assertTrue(rows[200].flags & FLAG_BACKLOG)
        kinds = [(s.type, s.rows_affected) for s in stats.spans]
        self.assertEqual(kinds, [("gap", 0), ("after_gap", 20), ("backlog_replay", 31)])

    def test_backlog_switch_follows_the_config(self):
        stats = CleaningStats()
        list(iter_clean_csv(self.path, METRICS, _cfg(exclude_backlog=False), stats,
                            max_rows=1000, strict_order=True))
        self.assertEqual(stats.metric_reasons["average_current_a"]["backlog_replay"], 0)

    def test_reconciliation_reads_equal_kept_plus_dropped(self):
        series, stats = clean_csv(self.path, METRICS, _cfg(), max_rows=1000)
        counts = {m: len(series[m]) for m in METRICS}
        report = stats.reconciliation(counts)
        self.assertEqual(report, {"rows_read": 400, "rows_kept": 400, "rows_dropped": 0})
        with self.assertRaises(ValueError):
            stats.reconciliation({"average_current_a": 399})

    def test_duplicate_and_regressing_timestamps_are_dropped_and_counted(self):
        rows = [dict(r) for r in self.rows[:50]]
        rows.insert(10, dict(rows[9]))                 # same timestamp twice
        rows.insert(30, dict(rows[5]))                 # goes back in time
        path = write_csv(Path(self._dir.name) / "dup.csv", rows)
        series, stats = clean_csv(path, METRICS, _cfg(), max_rows=1000)
        self.assertEqual(len(series["average_current_a"]), 50)
        self.assertEqual(stats.rows_dropped["duplicate_timestamp"], 2)
        self.assertEqual(stats.reconciliation({"average_current_a": 50}),
                         {"rows_read": 52, "rows_kept": 50, "rows_dropped": 2})
        timestamps = [o.timestamp for o in series["average_current_a"]]
        self.assertEqual(timestamps, sorted(set(timestamps)))

    def test_cap_is_enforced_and_missing_columns_fail(self):
        with self.assertRaises(ValueError):
            clean_csv(self.path, METRICS, _cfg(), max_rows=399)
        with self.assertRaises(KeyError):
            clean_csv(self.path, ["not_a_column"], _cfg(), max_rows=1000)

    def test_phase_sum_skew_is_tagged_not_filtered(self):
        rows = [dict(r) for r in self.rows[:20]]
        rows[5]["active_power_phase_a_kw"] = "9.0"  # phases no longer add up to the total
        path = write_csv(Path(self._dir.name) / "skew.csv", rows)
        stats = CleaningStats()
        out = list(iter_clean_csv(path, METRICS, _cfg(), stats, max_rows=100, strict_order=True))
        self.assertTrue(out[5].flags & FLAG_PHASE_SKEW)
        self.assertEqual(out[5].values["total_active_power_kw"].observation.quality, "valid")


def _l1_body(row: dict[str, str]) -> dict[str, object]:
    stale = row["trust"] != "ok"
    return {
        "received_at": row["timestamp"],
        "delivery": row["delivery"],
        "parameters": {
            name: {"unit": "-", "value": row[name], "words": "stale" if stale else "in_message"}
            for name in METRIC_COLUMNS
        },
    }


class CsvAndL1AgreeTests(unittest.TestCase):
    def test_same_reading_gets_same_quality_and_reason_on_both_routes(self):
        rows = build_rows(count=400, step_seconds=2.4, gaps=((100, 150.0),),
                          untrusted=((101, 120),), backlog=((200, 230),), low_load=((300, 310),))
        with tempfile.TemporaryDirectory() as directory:
            path = write_csv(Path(directory) / "s.csv", rows)
            csv_stats, l1_stats = CleaningStats(), CleaningStats()
            from_csv = list(iter_clean_csv(path, METRICS, _cfg(), csv_stats,
                                           max_rows=1000, strict_order=True))
            from_l1 = list(iter_clean_l1([_l1_body(r) for r in rows], METRICS, _cfg(), l1_stats))
        self.assertEqual(len(from_csv), len(from_l1))
        for a, b in zip(from_csv, from_l1):
            for metric in METRICS:
                self.assertEqual(
                    (a.values[metric].observation.quality, a.values[metric].reason),
                    (b.values[metric].observation.quality, b.values[metric].reason),
                    f"{metric} @ {a.timestamp}",
                )
            self.assertEqual(a.flags & (FLAG_BACKLOG | FLAG_UNTRUSTED | FLAG_GAP_BEFORE),
                             b.flags & (FLAG_BACKLOG | FLAG_UNTRUSTED | FLAG_GAP_BEFORE))
        self.assertEqual(dict(csv_stats.metric_reasons["average_current_a"]),
                         dict(l1_stats.metric_reasons["average_current_a"]))
        self.assertEqual([(s.type, s.rows_affected) for s in csv_stats.spans],
                         [(s.type, s.rows_affected) for s in l1_stats.spans])

    def test_rejected_frame_bodies_are_counted_not_scored(self):
        rows = build_rows(count=5, step_seconds=2.4)
        bodies = [_l1_body(r) for r in rows]
        bodies.insert(2, {"stage": "gateway_mapping", "issues": [{"code": "gateway_status_frame"}]})
        stats = CleaningStats()
        kept = list(iter_clean_l1(bodies, METRICS, _cfg(), stats))
        self.assertEqual(len(kept), 5)
        self.assertEqual(stats.rows_dropped["rejected_frame"], 1)
        self.assertEqual(stats.reconciliation({"average_current_a": 5}),
                         {"rows_read": 6, "rows_kept": 5, "rows_dropped": 1})


if __name__ == "__main__":
    unittest.main()

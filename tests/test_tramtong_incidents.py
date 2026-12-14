"""Episode and incident grouping, stable event keys and the rerun lifecycle."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from ems_ai.anomaly import Detection  # noqa: E402
from ems_ai.bucket_detector import MetricDetection  # noqa: E402
from ems_ai.tramtong_incidents import (  # noqa: E402
    EmittedState,
    build_episodes,
    diff_events,
    group_incidents,
    initial_records,
)
from pipeline_fixture import config, run_rows  # noqa: E402
from synthetic_tramtong import build_rows, inject_anomalies  # noqa: E402


T0 = datetime(2026, 10, 28, 6, 0, tzinfo=timezone.utc)
GROUPING = config().grouping


def _det(metric, start_min, end_min, severity="medium", score=7.0, status="anomaly",
         event_type="baseline_deviation", index=None):
    start, end = T0 + timedelta(minutes=start_min), T0 + timedelta(minutes=end_min)
    detection = Detection(
        timestamp=start, window_start=start, window_end=end, status=status,
        severity=severity if status == "anomaly" else "none", score=score,
        event_type=event_type if status == "anomaly" else "none",
        evidence={"observed": 9.0, "baseline_median": 4.0, "direction": "above"},
        model_version="m1",
    )
    return MetricDetection(metric, index if index is not None else int(end_min // 15), detection)


class GroupingRuleTests(unittest.TestCase):
    def test_consecutive_detections_of_one_metric_make_one_episode(self):
        items = [_det("average_current_a", 0, 30), _det("average_current_a", 0, 45, score=9.0),
                 _det("average_current_a", 200, 215)]            # > 60 min later: a new episode
        episodes = build_episodes(items, 3600.0)
        self.assertEqual([(e.window_start - T0, e.window_end - T0, e.n_detections) for e in episodes],
                         [(timedelta(0), timedelta(minutes=45), 2),
                          (timedelta(minutes=200), timedelta(minutes=215), 1)])
        self.assertEqual(episodes[0].score, 9.0)

    def test_metrics_of_the_same_period_form_one_incident_with_the_max_severity(self):
        items = [_det("average_current_a", 0, 30, "medium", 7.0),
                 _det("total_active_power_kw", 15, 45, "high", 12.0),
                 _det("total_apparent_power_kva", 15, 30, "low", 3.6)]
        incidents = group_incidents(items, GROUPING, data_end=T0 + timedelta(hours=10))
        self.assertEqual(len(incidents), 1)
        incident = incidents[0]
        self.assertEqual(incident.severity, "high")
        self.assertEqual(incident.score, 12.0)
        self.assertEqual(incident.metrics, ("average_current_a", "total_active_power_kw", "total_apparent_power_kva"))
        self.assertEqual((incident.window_start, incident.window_end),
                         (T0, T0 + timedelta(minutes=45)))
        self.assertEqual(incident.peak["metric"], "total_active_power_kw")
        self.assertEqual(incident.peak["unit"], "kW")
        self.assertEqual(incident.n_detections, 3)

    def test_far_apart_periods_are_separate_and_merging_is_transitive(self):
        items = [_det("average_current_a", 0, 15), _det("total_active_power_kw", 70, 85),
                 _det("total_apparent_power_kva", 140, 155), _det("average_current_a", 600, 615)]
        incidents = group_incidents(items, GROUPING, data_end=T0 + timedelta(hours=20))
        self.assertEqual([(i.window_start - T0, len(i.metrics)) for i in incidents],
                         [(timedelta(0), 3), (timedelta(minutes=600), 1)])

    def test_quality_and_warm_up_results_never_join_an_incident(self):
        items = [_det("average_current_a", 0, 15, status="data_quality", score=None),
                 _det("average_current_a", 15, 30, status="insufficient_data", score=None),
                 _det("average_current_a", 30, 45, status="normal", score=1.0)]
        self.assertEqual(group_incidents(items, GROUPING, data_end=T0 + timedelta(hours=5)), [])

    def test_report_threshold_marks_watch_incidents(self):
        items = [_det("average_current_a", 0, 30, "low", 3.8), _det("average_current_a", 500, 530, "medium", 6.5)]
        incidents = group_incidents(items, GROUPING, data_end=T0 + timedelta(hours=20))
        self.assertEqual([(i.severity, i.reportable) for i in incidents], [("low", False), ("medium", True)])
        self.assertEqual(len(initial_records(incidents)), 1)


class EventKeyAndLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.items = [_det("average_current_a", 0, 30), _det("total_active_power_kw", 0, 30, "high", 11.0)]

    def _incident(self, items=None, hours=10):
        return group_incidents(items or self.items, GROUPING, data_end=T0 + timedelta(hours=hours))[0]

    def test_key_is_stable_and_ignores_input_order_and_report_identity(self):
        a = self._incident()
        b = self._incident(list(reversed(self.items)))
        self.assertEqual(a.event_key, b.event_key)
        self.assertEqual(len(a.event_key), 64)
        self.assertEqual(a.content_sha256, b.content_sha256)

    def test_key_changes_with_start_type_and_ruleset_but_not_with_later_growth(self):
        base = self._incident()
        later = self._incident(self.items + [_det("average_current_a", 30, 60)])
        self.assertEqual(base.event_key, later.event_key)           # same start: same incident
        self.assertNotEqual(base.content_sha256, later.content_sha256)
        shifted = self._incident([_det("average_current_a", 15, 45)])
        self.assertNotEqual(base.event_key, shifted.event_key)
        flat = self._incident([_det("average_current_a", 0, 30, event_type="flatline")])
        self.assertNotEqual(base.event_key, flat.event_key)
        other = group_incidents(self.items, config(grouping={"ruleset_id": "other"}).grouping,
                                data_end=T0 + timedelta(hours=10))[0]
        self.assertNotEqual(base.event_key, other.event_key)

    def test_open_until_the_gap_has_passed_then_close(self):
        self.assertEqual(self._incident(hours=0.75).lifecycle, "open")       # 15 min after the end
        self.assertEqual(self._incident(hours=1.4).lifecycle, "open")        # 54 min < 60 min
        self.assertEqual(self._incident(hours=1.6).lifecycle, "close")

    def test_rerun_publishes_nothing_new(self):
        incidents = [self._incident()]
        first = diff_events({}, incidents)
        self.assertEqual([(r.revision, r.lifecycle) for r in first], [(1, "close")])
        emitted = {r.event_key: EmittedState(r.revision, r.lifecycle, r.incident.content_sha256) for r in first}
        self.assertEqual(diff_events(emitted, incidents), [])

    def test_open_incident_grows_then_closes_with_increasing_revisions(self):
        emitted = {}
        steps = [(self.items, 0.75), (self.items + [_det("average_current_a", 30, 60)], 1.0),
                 (self.items + [_det("average_current_a", 30, 60)], 3.0)]
        seen = []
        for items, hours in steps:
            for record in diff_events(emitted, [self._incident(items, hours)]):
                seen.append((record.revision, record.lifecycle))
                emitted[record.event_key] = EmittedState(
                    record.revision, record.lifecycle,
                    record.incident.content_sha256 if record.incident else "")
        self.assertEqual(seen, [(1, "open"), (2, "update"), (3, "close")])

    def test_closed_event_that_changes_or_vanishes_is_retracted_not_rewritten(self):
        closed = self._incident()
        emitted = {closed.event_key: EmittedState(1, "close", closed.content_sha256)}
        changed = self._incident(self.items + [_det("average_current_a", 30, 40, "high", 20.0)])
        records = diff_events(emitted, [changed])
        self.assertEqual([(r.revision, r.lifecycle, r.incident is None) for r in records],
                         [(2, "retract", True), (3, "close", False)])
        gone = diff_events(emitted, [])
        self.assertEqual([(r.revision, r.lifecycle) for r in gone], [(2, "retract")])
        again = {closed.event_key: EmittedState(2, "retract", "")}
        self.assertEqual(diff_events(again, []), [])                    # already retracted
        back = diff_events(again, [closed])
        self.assertEqual([(r.revision, r.lifecycle) for r in back], [(3, "close")])


class EndToEndGroupingTests(unittest.TestCase):
    def test_injected_anomalies_become_incidents_and_every_detection_belongs_to_one(self):
        rows = build_rows(count=96 * 120, step_seconds=30.0, seed=5)        # 4 days
        plan = [("spike", 960, 90), ("drop", 3000, 90), ("flatline", 5200, 30), ("spike", 8000, 90)]
        _, buckets, detections = run_rows(inject_anomalies(rows, plan))
        incidents = group_incidents(detections, GROUPING, data_end=buckets[-1].end)
        anomalies = [d for d in detections if d.detection.status == "anomaly"]
        self.assertGreater(len(anomalies), 0)
        self.assertEqual(len(incidents), len(plan))
        # S5-3: each anomaly detection sits inside exactly one incident window and metric set
        for item in anomalies:
            owners = [i for i in incidents if item.metric in i.metrics
                      and i.window_start <= item.detection.window_start
                      and item.detection.window_end <= i.window_end]
            self.assertEqual(len(owners), 1)
        self.assertEqual(sum(i.n_detections for i in incidents), len(anomalies))
        # S5-1: a second run gives exactly the same keys
        _, buckets2, detections2 = run_rows(inject_anomalies(rows, plan))
        again = group_incidents(detections2, GROUPING, data_end=buckets2[-1].end)
        self.assertEqual([i.event_key for i in incidents], [i.event_key for i in again])
        self.assertEqual([i.content_sha256 for i in incidents], [i.content_sha256 for i in again])


if __name__ == "__main__":
    unittest.main()

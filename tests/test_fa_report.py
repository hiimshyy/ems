"""False-alarm tags and the report: counts only, review metrics, v0 reproduction."""

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from ems_ai.cleaning import (  # noqa: E402
    FLAG_BACKLOG,
    FLAG_FULL_FRAME,
    FLAG_GAP_BEFORE,
    FLAG_PHASE_SKEW,
    FLAG_UNTRUSTED,
    CleaningStats,
)
from ems_ai.cli import main  # noqa: E402
from ems_ai.fa_report import (  # noqa: E402
    ReviewError,
    build_fa_report,
    full_days,
    load_reviews,
    render_markdown,
    run_v0_profile,
)
from ems_ai.tramtong_pipeline import run_csv_pipeline  # noqa: E402
from ems_ai.tramtong_tags import FlagIndex, IncidentTagger, tags_for_window  # noqa: E402
from pipeline_fixture import CONFIG_BODY, config  # noqa: E402
from real_data import real_data_path, skip_reason  # noqa: E402
from synthetic_tramtong import build_rows, inject_anomalies, write_csv  # noqa: E402


UTC = timezone.utc
T0 = datetime(2026, 10, 28, 2, 0, tzinfo=UTC)          # 09:00 local
VERSION = "b" * 40
PLAN = [("spike", 960, 90), ("drop", 3000, 90), ("flatline", 5200, 30), ("spike", 8000, 90)]


def _stats(*entries):
    stats = CleaningStats()
    stats.flagged = [(T0 + timedelta(minutes=m), bits) for m, bits in entries]
    return stats


class TagTests(unittest.TestCase):
    def tags(self, stats, start=0, end=30, metrics=("a", "b"), **kwargs):
        return tags_for_window(FlagIndex(stats), T0 + timedelta(minutes=start),
                               T0 + timedelta(minutes=end), metrics, [], **kwargs)

    def test_each_artefact_flag_gives_its_tag_only_inside_the_window(self):
        for bit, tag in ((FLAG_BACKLOG, "backlog_replay"), (FLAG_UNTRUSTED, "untrusted_words"),
                         (FLAG_PHASE_SKEW, "phase_sum_skew")):
            self.assertIn(tag, self.tags(_stats((10, bit))))
            self.assertNotIn(tag, self.tags(_stats((31, bit))))
            self.assertNotIn(tag, self.tags(_stats((-1, bit))))

    def test_reconnect_looks_five_minutes_back_from_the_start(self):
        self.assertIn("near_reconnect", self.tags(_stats((-4, FLAG_GAP_BEFORE))))
        self.assertNotIn("near_reconnect", self.tags(_stats((-6, FLAG_GAP_BEFORE))))
        self.assertNotIn("near_reconnect", self.tags(_stats((10, FLAG_GAP_BEFORE))))

    def test_regime_hours_single_metric_and_full_frame_first_row(self):
        self.assertIn("regime_transition", self.tags(_stats(), start=0, end=30))          # 09:00-09:30 local
        night = tags_for_window(FlagIndex(_stats()), T0 + timedelta(hours=-4), T0 + timedelta(hours=-3.5),
                                ["a"], [])                                                # 05:00 local
        self.assertNotIn("regime_transition", night)
        self.assertIn("single_metric", night)
        full = self.tags(_stats((5, FLAG_FULL_FRAME)), first_row_ts=T0 + timedelta(minutes=5))
        self.assertIn("full_frame_edge", full)
        self.assertNotIn("full_frame_edge", self.tags(_stats((5, FLAG_FULL_FRAME)),
                                                      first_row_ts=T0 + timedelta(minutes=6)))
        self.assertIn("pf_low_load", self.tags(_stats(), pf_only_low_load=True))


class _Run(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._dir = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        cls.base = Path(cls._dir.name)
        rows = build_rows(count=96 * 120, step_seconds=30.0, seed=5, gaps=((1500, 400.0),),
                          untrusted=((2000, 2030),), backlog=((4000, 4040),))
        rows = inject_anomalies(rows, PLAN)
        for i in range(4000, 4041):                      # wild values inside the replayed burst
            rows[i]["average_current_a"] = "500.0"
        cls.csv = write_csv(cls.base / "s.csv", rows)
        body = json.loads(json.dumps(CONFIG_BODY))
        body["grouping"]["report_min_severity"] = "low"
        cls.config_path = cls.base / "config.json"
        cls.config_path.write_text(json.dumps(body), encoding="utf-8")
        cls.cfg = config(grouping={"report_min_severity": "low"})
        cls.tagger = IncidentTagger()
        cls.result = run_csv_pipeline(cls.csv, cls.cfg, max_rows=100_000, pipeline_version=VERSION,
                                      tags_fn=cls.tagger)
        cls.tags = {i.event_key: cls.tagger(i, cls.result.stats, cls.result.buckets)
                    for i in cls.result.incidents}
        cls.v0 = run_v0_profile(cls.csv, max_rows=100_000)

    @classmethod
    def tearDownClass(cls):
        cls._dir.cleanup()


class ReportTests(_Run):
    def report(self, **kwargs):
        return build_fa_report(self.result, min_day_coverage_hours=16.0, tags_by_key=self.tags,
                               pipeline_version=VERSION, **kwargs)

    def test_every_reportable_incident_carries_a_tags_field_and_events_carry_the_tags(self):
        report = self.report()
        incidents = report["v1"]["incidents"]
        self.assertEqual(len(incidents), len([i for i in self.result.incidents if i.reportable]))
        self.assertTrue(all(isinstance(i["tags"], list) for i in incidents))
        by_key = {e["event_key"]: e for e in self.result.events}
        for item in incidents:
            self.assertEqual(by_key[item["event_key"]]["evidence"]["context"]["tags"], item["tags"])
        self.assertTrue(any("regime_transition" in i["tags"] for i in incidents))

    def test_report_and_markdown_hold_no_measured_value(self):
        report = self.report(v0=self.v0)
        text = json.dumps(report, ensure_ascii=False) + render_markdown(report)
        values = set()
        for event in self.result.events:
            peak = event["evidence"]["peak"]
            values.update(repr(peak[k]) for k in ("observed", "baseline_median"))
        self.assertTrue(values)
        for value in values:
            self.assertNotIn(value, text)
        self.assertNotIn("observed", text)
        self.assertNotIn("baseline_median", text)

    def test_m1_counts_incidents_per_full_local_day(self):
        report = self.report()
        days = full_days(self.result.buckets, 900, 16.0)
        self.assertEqual(report["days_full"], sorted(days))
        spread = report["v1"]["m1_incidents_per_day"]
        self.assertEqual(spread["days"], len(days))
        self.assertGreaterEqual(spread["max"], 1)
        self.assertEqual(report["v1"]["incidents_reportable"], len(PLAN))

    def test_v0_profile_counts_the_replayed_burst_that_v1_ignores(self):
        self.assertGreater(self.v0.anomalies_in_backlog_rows, 0)
        self.assertEqual(sum(self.v0.by_metric.values()), self.v0.anomalies)
        self.assertEqual(sum(e.detections for e in self.v0.episodes), self.v0.anomalies)
        report = self.report(v0=self.v0)
        self.assertEqual(report["v0"]["anomalies"], self.v0.anomalies)
        self.assertIn("m6_v0_vs_v1", report)
        for side in ("v0", "v1"):
            part = report[side]
            self.assertLessEqual(part["m2_artefact_share_without_phase_sum_skew"], part["m2_artefact_share"])
        self.assertEqual(report["m6_v0_vs_v1"]["same_input_sha256"], self.result.input_sha256)
        for tag_run in self.result.detections:                       # v1 never scored a replayed row
            if tag_run.detection.status == "anomaly":
                self.assertNotEqual(tag_run.detection.evidence.get("observed"), 500.0)

    def test_without_labels_the_review_metrics_say_no_evidence(self):
        review = self.report()["review"]
        self.assertEqual(review["reviewed"], 0)
        self.assertIsNone(review["m4_precision_on_sample"])
        self.assertIn("chưa có bằng chứng", review["note"])


class ReviewTests(_Run):
    def write(self, lines):
        path = self.base / "labels.jsonl"
        path.write_text("".join(json.dumps(line) + "\n" for line in lines), encoding="utf-8")
        return path

    def label(self, key, label, **extra):
        return {"event_key": key, "label": label, "reviewer_id": "op-1",
                "selection_basis": "census", **extra}

    def test_precision_coverage_and_false_alarms_are_sample_statistics(self):
        keys = [i.event_key for i in self.result.incidents]
        labels = [self.label(keys[0], "anomaly"), self.label(keys[1], "normal", reason_tag="load_change"),
                  self.label(keys[2], "unresolved")]
        reviews = load_reviews(self.write(labels), set(keys), max_lines=10)
        report = build_fa_report(self.result, min_day_coverage_hours=16.0, tags_by_key=self.tags,
                                 pipeline_version=VERSION, reviews=reviews)
        review = report["review"]
        self.assertEqual((review["reviewed"], review["decided"], review["m4_n"]), (3, 2, 2))
        self.assertEqual(review["m3_coverage"], round(2 / len(keys), 4))
        self.assertEqual(review["m4_precision_on_sample"], 0.5)
        self.assertEqual(review["normal_reason_tags"], {"load_change": 1})
        self.assertEqual(review["selection_basis"], ["census"])

    def test_bad_label_files_stop_with_an_error(self):
        keys = {i.event_key for i in self.result.incidents}
        first = next(iter(keys))
        bad = [
            [self.label(first, "maybe")],
            [self.label("0" * 64, "anomaly")],
            [self.label(first, "normal")],                       # needs reason_tag
            [self.label(first, "anomaly"), self.label(first, "anomaly")],
            [{"event_key": first, "label": "anomaly"}],          # no reviewer, no basis
        ]
        for lines in bad:
            with self.assertRaises(ReviewError, msg=str(lines)):
                load_reviews(self.write(lines), keys, max_lines=10)
        with self.assertRaises(ReviewError):
            load_reviews(self.write([self.label(first, "anomaly")] * 3), keys, max_lines=2)


class CliTests(_Run):
    def test_command_writes_json_and_markdown_and_prints_no_value(self):
        out = self.base / "fa"
        stdout, stderr = StringIO(), StringIO()
        argv = ["tramtong-fa-report", "--csv", self.csv, "--config", str(self.config_path),
                "--max-rows", "100000", "--out-dir", str(out), "--min-day-coverage-hours", "16",
                "--pipeline-version", VERSION, "--with-v0"]
        with redirect_stdout(stdout), redirect_stderr(stderr):
            self.assertEqual(main(argv), 0)
        report = json.loads((out / "fa_report.json").read_text(encoding="utf-8"))
        self.assertEqual(report["report_version"], "fa-report-v1")
        self.assertIn("v0", report)
        self.assertTrue((out / "fa_report.md").read_text(encoding="utf-8").startswith("# Báo cáo"))
        self.assertNotIn("observed", stdout.getvalue() + stderr.getvalue())
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            main(argv)                                                   # never overwrites
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            main(argv[:argv.index("--max-rows")] + argv[argv.index("--out-dir"):])   # cap is required


class V0ReproductionTests(unittest.TestCase):
    """The counts measured on 07/12/2026 by EMS Analyst, reproduced from the real CSV."""

    NAME = "tram-tong-20261028-29-overnight-trust.csv"
    PATH = real_data_path(NAME)

    @unittest.skipUnless(PATH.exists(), skip_reason(PATH))
    def test_overnight_v0_counts_match_the_analyst_measurement(self):
        profile = run_v0_profile(str(self.PATH), max_rows=40_000)
        self.assertEqual(profile.anomalies, 2628)
        self.assertEqual(profile.anomalies_in_backlog_rows, 1401)
        self.assertEqual(len(profile.episodes), 42)
        self.assertEqual(profile.by_metric["average_current_a"], 36)
        self.assertEqual(profile.by_metric["total_active_power_kw"], 699)
        self.assertEqual(profile.by_metric["total_apparent_power_kva"], 160)
        self.assertEqual(profile.by_metric["total_reactive_power_kvar"], 536)
        self.assertEqual(profile.by_metric["total_power_factor"], 1197)


if __name__ == "__main__":
    unittest.main()

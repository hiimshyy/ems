"""Event output (S6): schema, deterministic files, outbox idempotency, no values in stdout."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from ems_ai.cli import main  # noqa: E402
from ems_ai.delivery_outbox import queue_events  # noqa: E402
from ems_ai.pipeline_config import load_pipeline_config  # noqa: E402
from ems_ai.schema_check import load_schema, validate  # noqa: E402
from ems_ai.storage import SQLiteLedger  # noqa: E402
from ems_ai.tramtong_events import load_emitted_state, write_jsonl  # noqa: E402
from ems_ai.tramtong_pipeline import run_csv_pipeline  # noqa: E402
from pipeline_fixture import CONFIG_BODY, config  # noqa: E402
from synthetic_tramtong import build_rows, inject_anomalies, write_csv  # noqa: E402


DOCS = Path(__file__).resolve().parents[1] / "docs"
EVENT_SCHEMA = load_schema(DOCS / "ems-event-v1.schema.json")
DQ_SCHEMA = load_schema(DOCS / "ems-dq-event-v1.schema.json")
VERSION = "a" * 40
PLAN = [("spike", 960, 90), ("drop", 3000, 90), ("flatline", 5200, 30), ("spike", 8000, 90)]


class _Workspace(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._dir = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        base = Path(cls._dir.name)
        rows = build_rows(count=96 * 120, step_seconds=30.0, seed=5,
                          gaps=((1500, 400.0),), untrusted=((2000, 2030),), backlog=((4000, 4040),))
        cls.csv = write_csv(base / "s.csv", inject_anomalies(rows, PLAN))
        cls.config_path = base / "config.json"
        body = json.loads(json.dumps(CONFIG_BODY))
        body["grouping"]["report_min_severity"] = "low"      # keep every incident of the fixture
        cls.config_path.write_text(json.dumps(body), encoding="utf-8")
        cls.base = base
        cls.cfg = config(grouping={"report_min_severity": "low"})
        cls.result = run_csv_pipeline(cls.csv, cls.cfg, max_rows=100_000, pipeline_version=VERSION)

    @classmethod
    def tearDownClass(cls):
        cls._dir.cleanup()


class SchemaTests(_Workspace):
    def test_every_event_and_dq_event_passes_its_schema(self):
        self.assertGreaterEqual(len(self.result.events), len(PLAN))
        for event in self.result.events:
            self.assertEqual(validate(event, EVENT_SCHEMA), [], event["event_key"])
        for dq in self.result.dq_events:
            self.assertEqual(validate(dq, DQ_SCHEMA), [], dq["dq_key"])

    def test_event_file_holds_only_anomalies_and_dq_file_has_no_anomaly(self):
        for event in self.result.events:
            self.assertIn(event["lifecycle"], {"open", "update", "close"})
            self.assertEqual(event["status"], "anomaly")
            self.assertEqual(event["time_basis"], "received_at")
        types = {dq["type"] for dq in self.result.dq_events}
        self.assertTrue({"gap", "after_gap", "backlog_replay"} <= types)
        self.assertTrue(all(dq["schema"] == "ems-dq-event-v1" for dq in self.result.dq_events))
        self.assertFalse(any("status" in dq or "severity" in dq for dq in self.result.dq_events))

    def test_schema_rejects_broken_events(self):
        good = dict(self.result.events[0])
        for field in ("event_key", "severity", "window_start", "evidence", "pipeline_version", "input_ref"):
            broken = {k: v for k, v in good.items() if k != field}
            self.assertNotEqual(validate(broken, EVENT_SCHEMA), [], field)
        for field, bad in (("status", "insufficient_data"), ("severity", "none"), ("time_basis", "observed_at"),
                           ("window_end", "2026-10-28 06:00:00"), ("pipeline_version", "abc"),
                           ("event_key", "xyz"), ("revision", 0), ("extra", 1)):
            self.assertNotEqual(validate({**good, field: bad}, EVENT_SCHEMA), [], field)
        self.assertNotEqual(validate({**self.result.dq_events[0], "type": "other"}, DQ_SCHEMA), [])

    def test_a_retraction_is_a_valid_event_record_without_content(self):
        key = self.result.events[0]["event_key"]
        retraction = {"schema": "ems-event-v1", "event_key": key, "revision": 2, "lifecycle": "retract",
                      "kind": "anomaly", "stream": {"source_id": "S", "meter_id": "m", "utility": "electric"},
                      "detected_at": "2026-10-28T06:00:00Z", "time_basis": "received_at",
                      "pipeline_version": VERSION}
        self.assertEqual(validate(retraction, EVENT_SCHEMA), [])
        self.assertNotEqual(validate({**retraction, "revision": 1}, EVENT_SCHEMA), [])

    def test_unknown_schema_keywords_are_refused_not_ignored(self):
        with self.assertRaises(ValueError):
            validate({}, {"type": "object", "patternProperties": {}})


class DeterminismTests(_Workspace):
    def test_two_runs_write_identical_files(self):
        out = []
        for name in ("run1", "run2"):
            target = self.base / name
            with redirect_stdout(StringIO()) as stdout:
                status = main(["tramtong-events", "--csv", self.csv, "--config", str(self.config_path),
                               "--max-rows", "100000", "--max-events", "1000", "--out-dir", str(target),
                               "--pipeline-version", VERSION])
            self.assertEqual(status, 0)
            out.append((json.loads(stdout.getvalue()), (target / "events.jsonl").read_bytes(),
                        (target / "dq-events.jsonl").read_bytes()))
        self.assertEqual(out[0][0]["events_sha256"], out[1][0]["events_sha256"])
        self.assertEqual(out[0][1], out[1][1])
        self.assertEqual(out[0][2], out[1][2])
        self.assertEqual(out[0][0]["detections_sha256"], out[1][0]["detections_sha256"])
        self.assertEqual(out[0][0]["events"], len(self.result.events))

    def test_rerun_against_the_previous_file_publishes_nothing(self):
        first = self.base / "prev"
        with redirect_stdout(StringIO()):
            main(["tramtong-events", "--csv", self.csv, "--config", str(self.config_path),
                  "--max-rows", "100000", "--max-events", "1000", "--out-dir", str(first),
                  "--pipeline-version", VERSION])
        second = self.base / "next"
        with redirect_stdout(StringIO()) as stdout:
            main(["tramtong-events", "--csv", self.csv, "--config", str(self.config_path),
                  "--max-rows", "100000", "--max-events", "1000", "--out-dir", str(second),
                  "--pipeline-version", VERSION, "--previous-events", str(first / "events.jsonl"),
                  "--max-previous-lines", "1000"])
        self.assertEqual(json.loads(stdout.getvalue())["events"], 0)
        self.assertEqual((second / "events.jsonl").read_bytes(), b"")
        state = load_emitted_state(first / "events.jsonl", max_lines=1000)
        self.assertEqual(len(state), len(self.result.events))


class OutputRulesTests(_Workspace):
    def test_caps_and_overwrite_are_enforced(self):
        target = self.base / "caps"
        target.mkdir()
        write_jsonl(target / "a.jsonl", self.result.events, max_records=1000)
        with self.assertRaises(FileExistsError):
            write_jsonl(target / "a.jsonl", self.result.events, max_records=1000)
        with self.assertRaises(ValueError):
            write_jsonl(target / "b.jsonl", self.result.events, max_records=len(self.result.events) - 1)
        for bad in (0, True):
            with self.assertRaises(ValueError):
                write_jsonl(target / "c.jsonl", [], max_records=bad)
        with self.assertRaises(ValueError):
            load_emitted_state(target / "a.jsonl", max_lines=1)
        for flag_missing in ("--max-rows", "--max-events"):
            argv = ["tramtong-events", "--csv", self.csv, "--config", str(self.config_path),
                    "--max-rows", "100000", "--max-events", "1000", "--out-dir", str(self.base / "x")]
            at = argv.index(flag_missing)
            del argv[at:at + 2]
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                main(argv)
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            main(["tramtong-events", "--csv", self.csv, "--config", str(self.config_path),
                  "--max-rows", "100", "--max-events", "1000", "--out-dir", str(self.base / "tiny"),
                  "--pipeline-version", VERSION])                      # more rows than the cap

    def test_stdout_and_stderr_hold_no_measured_value(self):
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            main(["tramtong-events", "--csv", self.csv, "--config", str(self.config_path),
                  "--max-rows", "100000", "--max-events", "1000", "--out-dir", str(self.base / "quiet"),
                  "--pipeline-version", VERSION])
        shown = out.getvalue() + err.getvalue()
        values = set()
        for event in self.result.events:
            peak = event["evidence"]["peak"]
            values.update(repr(peak[k]) for k in ("observed", "baseline_median"))
        self.assertTrue(values)
        for value in values:
            self.assertNotIn(value, shown)
        # while the event file itself carries them (the agreed place for evidence values)
        text = (self.base / "quiet" / "events.jsonl").read_text(encoding="utf-8")
        self.assertTrue(any(v in text for v in values))


class OutboxTests(_Workspace):
    def setUp(self):
        self.ledger = SQLiteLedger(self.base / f"ledger-{self._testMethodName}.sqlite")

    def test_staging_twice_inserts_nothing_new(self):
        first = queue_events(self.ledger, self.result.events)
        again = queue_events(self.ledger, self.result.events)
        self.assertEqual(first, {"inserted": len(self.result.events), "repeated": 0, "conflicts": []})
        self.assertEqual(again["inserted"], 0)
        self.assertEqual(again["repeated"], len(self.result.events))
        self.assertEqual(again["conflicts"], [])
        self.assertEqual(self.ledger.pending_delivery_count(), len(self.result.events))

    def test_changed_content_for_the_same_key_and_revision_is_a_conflict_not_a_rewrite(self):
        queue_events(self.ledger, self.result.events)
        changed = [dict(self.result.events[0], score=999.0)]
        outcome = queue_events(self.ledger, changed)
        self.assertEqual((outcome["inserted"], len(outcome["conflicts"])), (0, 1))

    def test_cli_stages_events_and_leaves_the_draft_one_projection_working(self):
        self.ledger.append_document("results", "report-1", {
            "analysis": {"streams": [], "data_quality_events": []}, "raw_decode_errors": []})
        args = ["tramtong-events", "--csv", self.csv, "--config", str(self.config_path),
                "--max-rows", "100000", "--max-events", "1000", "--pipeline-version", VERSION,
                "--db", str(self.ledger.path)]
        with redirect_stdout(StringIO()) as first:
            self.assertEqual(main(args + ["--out-dir", str(self.base / "q1")]), 0)
        with redirect_stdout(StringIO()) as second:
            self.assertEqual(main(args + ["--out-dir", str(self.base / "q2")]), 0)
        self.assertEqual(json.loads(first.getvalue())["outbox"]["inserted"], len(self.result.events))
        self.assertEqual(json.loads(second.getvalue())["outbox"]["inserted"], 0)
        with redirect_stdout(StringIO()) as draft:
            self.assertEqual(main(["events", "--db", str(self.ledger.path), "--id", "report-1"]), 0)
        self.assertEqual(json.loads(draft.getvalue())["projection_version"], "draft-1")


class ConfigFileTests(unittest.TestCase):
    def test_the_example_config_loads_and_hashes(self):
        cfg = load_pipeline_config(Path(__file__).resolve().parents[1] / "examples" / "tramtong-pipeline.json")
        self.assertEqual(cfg.detector.watch_score, 3.5)
        self.assertEqual((cfg.detector.medium_score, cfg.detector.high_score), (6.0, 10.0))
        self.assertEqual(cfg.detector.persist_buckets, 2)
        self.assertEqual(cfg.buckets.bucket_seconds, 900)
        self.assertEqual(len(cfg.sha256), 64)

    def test_the_spec_config_differs_only_in_resolution_and_grouping_gaps(self):
        folder = Path(__file__).resolve().parents[1] / "examples"
        current = load_pipeline_config(folder / "tramtong-pipeline.json")
        spec = load_pipeline_config(folder / "tramtong-pipeline-spec.json")
        self.assertEqual((spec.buckets.bucket_seconds, spec.grouping.episode_gap_seconds,
                          spec.grouping.incident_gap_seconds), (60, 300.0, 300.0))
        self.assertEqual(spec.buckets.min_bucket_coverage * spec.buckets.reference_rows_per_bucket, 5)
        self.assertEqual(spec.cleaning, current.cleaning)                 # counter_max_power_kw unchanged
        self.assertEqual(spec.cleaning.counter_max_power_kw, 2000.0)
        for name in ("watch_score", "medium_score", "high_score", "min_scale_absolute", "flatline_seconds"):
            self.assertEqual(getattr(spec.detector, name), getattr(current.detector, name), name)
        # the same wall-clock spans, counted in 60-second buckets instead of 900-second ones
        ratio = current.buckets.bucket_seconds // spec.buckets.bucket_seconds
        for name in ("lookback_buckets", "min_history_buckets", "max_gap_buckets", "persist_buckets"):
            self.assertEqual(getattr(spec.detector, name), getattr(current.detector, name) * ratio, name)
        self.assertNotEqual(spec.sha256, current.sha256)


if __name__ == "__main__":
    unittest.main()

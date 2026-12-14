"""``baseline-run``: one command, one manifest, reproducible result files."""

from contextlib import redirect_stderr, redirect_stdout
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from ems_ai.baseline_run import peak_ram_kb  # noqa: E402
from ems_ai.cli import main  # noqa: E402
from pipeline_fixture import CONFIG_BODY  # noqa: E402
from synthetic_tramtong import build_rows, inject_anomalies, write_csv  # noqa: E402


VERSION = "c" * 40
PLAN = [("spike", 960, 90), ("drop", 3000, 90), ("flatline", 5200, 30), ("spike", 8000, 90)]
RESULT_FILES = ("events.jsonl", "dq-events.jsonl", "fa_report.json", "fa_report.md")


class BaselineRunTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._dir = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        cls.base = Path(cls._dir.name)
        rows = build_rows(count=96 * 120, step_seconds=30.0, seed=5, gaps=((1500, 400.0),),
                          untrusted=((2000, 2030),), backlog=((4000, 4040),))
        cls.csv = write_csv(cls.base / "s.csv", inject_anomalies(rows, PLAN))
        body = json.loads(json.dumps(CONFIG_BODY))
        body["grouping"]["report_min_severity"] = "low"
        cls.config = cls.base / "config.json"
        cls.config.write_text(json.dumps(body), encoding="utf-8")

    @classmethod
    def tearDownClass(cls):
        cls._dir.cleanup()

    def argv(self, name, *extra):
        return ["baseline-run", "--csv", self.csv, "--config", str(self.config), "--max-rows", "100000",
                "--max-events", "1000", "--out-dir", str(self.base / name),
                "--min-day-coverage-hours", "16", "--pipeline-version", VERSION, *extra]

    def run_main(self, name, *extra):
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            status = main(self.argv(name, *extra))
        return status, out.getvalue(), err.getvalue()

    def test_one_command_writes_the_evidence_set_and_a_manifest_that_matches_it(self):
        status, stdout, stderr = self.run_main("one", "--with-v0")
        self.assertEqual(status, 0)
        directory = self.base / "one"
        self.assertEqual(sorted(p.name for p in directory.iterdir()), sorted([*RESULT_FILES, "manifest.json"]))
        manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["manifest_version"], "baseline-manifest-v1")
        self.assertEqual(manifest["pipeline_version"], VERSION)
        self.assertEqual(manifest["exit_code"], 0)
        self.assertEqual(manifest["input"]["sha256"], sha256(Path(self.csv).read_bytes()).hexdigest())
        self.assertEqual(manifest["config"]["file_sha256"], sha256(self.config.read_bytes()).hexdigest())
        self.assertEqual(len(manifest["config"]["sha256"]), 64)
        for name in RESULT_FILES:
            self.assertEqual(manifest["outputs_sha256"][name],
                             sha256((directory / name).read_bytes()).hexdigest(), name)
        self.assertEqual(manifest["command"][:2], ["ems-ai", "baseline-run"])
        self.assertIn("--max-rows", manifest["command"])
        self.assertTrue(manifest["arguments"]["with_v0"])
        for key in ("clean_bucket_detect", "group_and_events", "total", "wall_total", "v0_profile"):
            self.assertGreaterEqual(manifest["timings_seconds"][key], 0)
        ram = manifest["peak_ram_kb"]
        self.assertTrue(ram is None or ram > 0)
        self.assertEqual(ram is None, peak_ram_kb() is None)             # null only where /proc is missing
        self.assertEqual(manifest["counts"]["events"], len((directory / "events.jsonl")
                                                          .read_text(encoding="utf-8").splitlines()))
        self.assertEqual(json.loads(stdout)["outputs_sha256"], manifest["outputs_sha256"])
        self.assertEqual(stderr, "")

    def test_two_runs_give_identical_result_files(self):
        self.run_main("rep1")
        self.run_main("rep2")
        for name in RESULT_FILES:
            self.assertEqual((self.base / "rep1" / name).read_bytes(),
                             (self.base / "rep2" / name).read_bytes(), name)
        first = json.loads((self.base / "rep1" / "manifest.json").read_text(encoding="utf-8"))
        second = json.loads((self.base / "rep2" / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(first["outputs_sha256"], second["outputs_sha256"])
        self.assertEqual(first["detections_sha256"], second["detections_sha256"])

    def test_events_equal_those_of_the_tramtong_events_command(self):
        self.run_main("same")
        with redirect_stdout(StringIO()):
            main(["tramtong-events", "--csv", self.csv, "--config", str(self.config), "--max-rows", "100000",
                  "--max-events", "1000", "--out-dir", str(self.base / "ev"), "--pipeline-version", VERSION])
        for name in ("events.jsonl", "dq-events.jsonl"):
            self.assertEqual((self.base / "same" / name).read_bytes(), (self.base / "ev" / name).read_bytes())

    def test_caps_are_required_and_exceeding_them_stops_with_an_error_and_no_files(self):
        for flag in ("--max-rows", "--max-events"):
            argv = self.argv("nocap")
            at = argv.index(flag)
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                main(argv[:at] + argv[at + 2:])
        argv = self.argv("low-rows")
        argv[argv.index("--max-rows") + 1] = "100"
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            main(argv)
        self.assertFalse((self.base / "low-rows").exists())
        argv = self.argv("low-events")
        argv[argv.index("--max-events") + 1] = "1"
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            main(argv)

    def test_a_used_output_directory_is_refused(self):
        (self.base / "used").mkdir()
        (self.base / "used" / "old.txt").write_text("x", encoding="utf-8")
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            main(self.argv("used"))
        self.assertEqual([p.name for p in (self.base / "used").iterdir()], ["old.txt"])

    def test_nothing_printed_or_in_the_manifest_holds_a_measured_value(self):
        _, stdout, stderr = self.run_main("quiet")
        events = [json.loads(line) for line in
                  (self.base / "quiet" / "events.jsonl").read_text(encoding="utf-8").splitlines()]
        values = {repr(e["evidence"]["peak"][k]) for e in events if "evidence" in e
                  for k in ("observed", "baseline_median")}
        self.assertTrue(values)
        manifest_text = (self.base / "quiet" / "manifest.json").read_text(encoding="utf-8")
        report_text = (self.base / "quiet" / "fa_report.json").read_text(encoding="utf-8")
        for value in values:
            for text in (stdout, stderr, manifest_text, report_text):
                self.assertNotIn(value, text)

    def test_review_labels_flow_into_the_report(self):
        self.run_main("before")
        events = [json.loads(line) for line in
                  (self.base / "before" / "events.jsonl").read_text(encoding="utf-8").splitlines()]
        labels = self.base / "labels.jsonl"
        labels.write_text(json.dumps({
            "event_key": events[0]["event_key"], "label": "normal", "reason_tag": "load_change",
            "reviewer_id": "op-1", "selection_basis": "census"}) + "\n", encoding="utf-8")
        status, _, _ = self.run_main("after", "--reviews", str(labels), "--max-review-lines", "10")
        self.assertEqual(status, 0)
        report = json.loads((self.base / "after" / "fa_report.json").read_text(encoding="utf-8"))
        self.assertEqual(report["review"]["reviewed"], 1)
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            main(self.argv("after2", "--reviews", str(labels)))             # needs --max-review-lines


if __name__ == "__main__":
    unittest.main()

"""Repeated or earlier timestamps: the v0 reader, the event pipeline and the incremental
scorer apply one rule (keep the first, drop and count the rest)."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from ems_ai.anomaly import Observation  # noqa: E402
from ems_ai.cleaning import CleaningStats, clean_csv, iter_clean_csv  # noqa: E402
from ems_ai.fa_report import run_v0_profile  # noqa: E402
from ems_ai.tramtong_anomaly import (  # noqa: E402
    BASELINE_METRICS,
    V0_CLEANING,
    _baseline_config,
    analyze_metric,
    read_all,
)
from ems_ai.tramtong_incremental import IncrementalBaseline  # noqa: E402
from synthetic_tramtong import build_rows, write_csv  # noqa: E402


METRIC = "average_current_a"
UTC = timezone.utc


def _parse(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def _with_repeats(rows, repeats, regress):
    """Insert copies of earlier rows: ``repeats`` (same time as the row before) and ``regress`` (older)."""
    out = [dict(r) for r in rows]
    for at in sorted(repeats, reverse=True):
        out.insert(at, dict(out[at - 1]))
    for at, back in sorted(regress, reverse=True):
        out.insert(at, dict(out[at - back]))
    return out


class OneRuleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._dir = tempfile.TemporaryDirectory()
        base = build_rows(count=400, step_seconds=2.4, spikes=((300, 300, 6.0),), seed=3)
        cls.raw = _with_repeats(base, repeats=[5, 40, 41, 201], regress=[(60, 3), (301, 2)])
        cls.path = write_csv(Path(cls._dir.name) / "dups.csv", cls.raw)

    @classmethod
    def tearDownClass(cls):
        cls._dir.cleanup()

    def test_the_v0_reader_drops_and_counts_what_the_pipeline_drops(self):
        series, context = read_all(self.path, [METRIC], max_rows=1000)
        _, stats = clean_csv(self.path, [METRIC], V0_CLEANING, max_rows=1000, strict_order=True)
        pipeline = list(iter_clean_csv(self.path, [METRIC], V0_CLEANING, CleaningStats(),
                                       max_rows=1000, strict_order=True))
        self.assertEqual(context["dropped=duplicate_timestamp"], 6)
        self.assertEqual(stats.rows_dropped["duplicate_timestamp"], 6)
        self.assertEqual(len(series[METRIC]), len(self.raw) - 6)
        self.assertEqual([o.timestamp for o in series[METRIC]], [r.timestamp for r in pipeline])
        times = [o.timestamp for o in series[METRIC]]
        self.assertEqual(times, sorted(set(times)))

    def test_incremental_matches_batch_on_kept_rows_and_flags_the_dropped_ones(self):
        series, _ = read_all(self.path, [METRIC], max_rows=1000)
        batch = analyze_metric(series[METRIC], METRIC)
        state = IncrementalBaseline(config=_baseline_config(BASELINE_METRICS[METRIC]))
        kept = iter(batch)
        last = None
        dropped = flagged = 0
        for row in self.raw:
            ts = _parse(row["timestamp"])
            detection = state.advance(Observation(ts, float(row[METRIC])))
            if last is not None and ts <= last:
                dropped += 1
                self.assertEqual((detection.status, detection.evidence["issue"]),
                                 ("data_quality", "duplicate_timestamp"))
                flagged += 1
                continue
            last = ts
            expected = next(kept)
            self.assertEqual((detection.status, detection.severity, detection.score, detection.event_type),
                             (expected.status, expected.severity, expected.score, expected.event_type),
                             f"@ {ts}")
        self.assertEqual(next(kept, None), None)
        self.assertEqual((dropped, flagged), (6, 6))
        self.assertIn("anomaly", {d.status for d in batch})           # the spike at row 300 is still found

    def test_the_short_sequences_qa_tried_agree_too(self):
        for seconds in ([0, 0], [0, 1, 0, 2], [0, 1, 1, 2], [0, 1, 2, 2, 1, 3]):
            start = datetime(2026, 10, 28, 9, 0, tzinfo=UTC)
            rows = build_rows(count=len(seconds), step_seconds=1.0, start=start)
            for row, offset in zip(rows, seconds):
                row["timestamp"] = (start + timedelta(seconds=offset)).isoformat().replace("+00:00", "Z")
            with tempfile.TemporaryDirectory() as directory:
                path = write_csv(Path(directory) / "s.csv", rows)
                series, _ = read_all(path, [METRIC], max_rows=100)
            batch = analyze_metric(series[METRIC], METRIC)
            state = IncrementalBaseline(config=_baseline_config(BASELINE_METRICS[METRIC]))
            streamed, last = [], None
            for row in rows:
                ts = _parse(row["timestamp"])
                detection = state.advance(Observation(ts, float(row[METRIC])))
                if last is None or ts > last:
                    streamed.append(detection)
                    last = ts
                else:
                    self.assertEqual(detection.status, "data_quality")
            self.assertEqual([d.status for d in batch], [d.status for d in streamed], str(seconds))

    def test_v0_profile_survives_repeated_times(self):
        profile = run_v0_profile(self.path, max_rows=1000)
        self.assertEqual(profile.rows, len(self.raw))
        self.assertEqual(profile.flags.rows_dropped["duplicate_timestamp"], 6)


if __name__ == "__main__":
    unittest.main()

"""Self-check for the Tram Tong anomaly adapter: quality mapping, gap reset, both detectors."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.tramtong_anomaly import (  # noqa: E402
    GAP_RESET_SECONDS,
    _fmt_detection,
    analyze_metric,
    read_all,
    split_on_gaps,
)


UTC = timezone.utc
BASE = datetime(2026, 10, 28, 9, 0, tzinfo=UTC)
MAX_ROWS = 100

HEADER_TRUST = (
    "timestamp,delivery,trust,frame_type,seconds_since_full_frame,"
    "voltage_phase_a_v,frequency_hz,average_current_a,total_power_factor\n"
)

_WRITTEN: list[str] = []


def tearDownModule():
    # NamedTemporaryFile(delete=False) leaves each CSV behind; remove them all.
    for name in _WRITTEN:
        Path(name).unlink(missing_ok=True)


def _write(rows: str, header: str = HEADER_TRUST) -> str:
    fh = tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, encoding="utf-8")
    _WRITTEN.append(fh.name)
    fh.write(header)
    fh.write(rows)
    fh.close()
    return fh.name


def _row(ts: datetime, volt="220.0", freq="50.0", cur="5.0", pf="0.95", trust="ok",
         delivery="live") -> str:
    stamp = ts.isoformat().replace("+00:00", "Z")
    return f"{stamp},{delivery},{trust},delta,2.0,{volt},{freq},{cur},{pf}\n"


class TramTongAnomalyTests(unittest.TestCase):
    def test_empty_value_becomes_missing(self):
        path = _write(_row(BASE, cur=""))
        series, _ = read_all(path, ["average_current_a"], max_rows=MAX_ROWS)
        self.assertEqual(series["average_current_a"][0].quality, "missing")
        self.assertIsNone(series["average_current_a"][0].value)

    def test_frequency_threshold_flags_out_of_band(self):
        rows = [_row(BASE + timedelta(seconds=i), freq="50.0") for i in range(4)]
        rows.append(_row(BASE + timedelta(seconds=4), freq="51.2"))  # above upper bound
        path = _write("".join(rows))
        series, _ = read_all(path, ["frequency_hz"], max_rows=MAX_ROWS)
        dets = analyze_metric(series["frequency_hz"], "frequency_hz")
        flagged = next(d for d in dets if d.status == "anomaly")
        self.assertEqual(flagged.event_type, "threshold_high")
        self.assertEqual(flagged.severity, "high")  # 0.7 Hz / 0.1 scale = 7.0 >= 5.0

    def test_baseline_flags_spike_not_steady(self):
        rows = [_row(BASE + timedelta(seconds=i), cur="5.0") for i in range(39)]
        rows.append(_row(BASE + timedelta(seconds=39), cur="50.0"))  # 10x spike
        path = _write("".join(rows))
        series, _ = read_all(path, ["average_current_a"], max_rows=MAX_ROWS)
        dets = analyze_metric(series["average_current_a"], "average_current_a")
        self.assertEqual(dets[-1].status, "anomaly")
        self.assertTrue(all(d.status != "anomaly" for d in dets[:39]))

    def test_plain_csv_without_trust_cols(self):
        header = "timestamp,voltage_phase_a_v,frequency_hz,average_current_a\n"
        stamp = BASE.isoformat().replace("+00:00", "Z")
        path = _write(f"{stamp},220.0,50.0,5.0\n", header=header)
        series, context = read_all(path, ["frequency_hz"], max_rows=MAX_ROWS)
        self.assertEqual(len(series["frequency_hz"]), 1)
        self.assertEqual(context, {})

    def test_power_factor_gated_at_low_load(self):
        # High current -> PF kept; near-zero current -> PF gated to missing.
        path = _write(_row(BASE, cur="5.0", pf="0.9") + _row(BASE + timedelta(seconds=1), cur="0.1", pf="-0.7"))
        series, _ = read_all(path, ["total_power_factor"], max_rows=MAX_ROWS)
        pf = series["total_power_factor"]
        self.assertEqual(pf[0].quality, "valid")
        self.assertEqual(pf[1].quality, "missing")  # gated: load below PF_MIN_CURRENT_A

    def test_gap_resets_baseline_history(self):
        # 39 steady readings, then a gap, then a value equal to the steady level.
        # After the gap the segment restarts, so the post-gap value is scored as
        # insufficient_data (fresh history), never an anomaly against pre-gap data.
        obs = []
        rows = [_row(BASE + timedelta(seconds=i), cur="5.0") for i in range(39)]
        after_gap = BASE + timedelta(seconds=39, milliseconds=int(GAP_RESET_SECONDS * 1000) + 5000)
        rows.append(_row(after_gap, cur="5.0"))
        path = _write("".join(rows))
        series, _ = read_all(path, ["average_current_a"], max_rows=MAX_ROWS)
        segments = split_on_gaps(series["average_current_a"], GAP_RESET_SECONDS)
        self.assertEqual(len(segments), 2)
        self.assertEqual([len(s) for s in segments], [39, 1])
        dets = analyze_metric(series["average_current_a"], "average_current_a")
        self.assertEqual(dets[-1].status, "insufficient_data")

    def test_untrusted_rows_become_estimated(self):
        # The exporter marks rows whose carried words may be stale; scoring them
        # could report a stale word as an operational anomaly.
        rows = [_row(BASE, trust="no_full_frame_yet")]
        rows += [_row(BASE + timedelta(seconds=i), cur="5.0") for i in range(1, 40)]
        rows.append(_row(BASE + timedelta(seconds=40), cur="50.0", trust="after_gap"))
        path = _write("".join(rows))
        series, _ = read_all(path, ["average_current_a"], max_rows=MAX_ROWS)
        cur = series["average_current_a"]
        self.assertEqual(cur[0].quality, "estimated")
        self.assertTrue(all(o.quality == "valid" for o in cur[1:40]))
        self.assertEqual(cur[-1].quality, "estimated")
        dets = analyze_metric(cur, "average_current_a")
        self.assertEqual(dets[0].status, "data_quality")
        self.assertEqual(dets[-1].status, "data_quality")  # not an anomaly

    def test_read_all_stops_above_max_rows(self):
        path = _write(_row(BASE) + _row(BASE + timedelta(seconds=1)))
        series, _ = read_all(path, ["frequency_hz"], max_rows=2)
        self.assertEqual(len(series["frequency_hz"]), 2)
        for cap in (1, 0, True):
            with self.assertRaises(ValueError):
                read_all(path, ["frequency_hz"], max_rows=cap)

    def test_report_line_holds_no_measured_value(self):
        rows = [_row(BASE + timedelta(seconds=i), cur="5.0") for i in range(39)]
        rows.append(_row(BASE + timedelta(seconds=39), freq="51.23", cur="57.5"))
        path = _write("".join(rows))
        series, _ = read_all(path, ["frequency_hz", "average_current_a"], max_rows=MAX_ROWS)
        lines = {
            metric: [_fmt_detection(d, metric) for d in analyze_metric(series[metric], metric)
                     if d.status == "anomaly"]
            for metric in ("frequency_hz", "average_current_a")
        }
        self.assertEqual([len(found) for found in lines.values()], [1, 1])
        text = "\n".join(line for found in lines.values() for line in found)
        for leak in ("51.23", "57.5", "value=", "median=", "bound="):
            self.assertNotIn(leak, text)
        # A threshold score is (value - bound) / scale, so only the baseline one shows.
        self.assertNotIn("score=", lines["frequency_hz"][0])
        self.assertIn("score=", lines["average_current_a"][0])

class BacklogGatingTests(unittest.TestCase):
    """R3: a replayed broker queue is never scored and never feeds the baseline."""

    METRIC = "average_current_a"

    def _rows(self, with_backlog):
        rows = [_row(BASE + timedelta(seconds=i), cur="5.0") for i in range(40)]
        if with_backlog:
            # Wild values delivered in a burst: the timestamps are delivery times.
            rows += [_row(BASE + timedelta(seconds=40 + i / 100), cur=("90.0" if i % 2 else "0.4"),
                          delivery="backlog_suspected") for i in range(20)]
        rows += [_row(BASE + timedelta(seconds=41 + i), cur="5.0") for i in range(20)]
        rows.append(_row(BASE + timedelta(seconds=61), cur="50.0"))  # a real live spike
        return rows

    def _detections(self, with_backlog, **kwargs):
        path = _write("".join(self._rows(with_backlog)))
        series, _ = read_all(path, [self.METRIC], max_rows=MAX_ROWS, **kwargs)
        return series[self.METRIC], analyze_metric(series[self.METRIC], self.METRIC)

    def test_backlog_rows_become_estimated_and_are_never_anomalies(self):
        observations, detections = self._detections(True)
        replayed = [(o, d) for o, d in zip(observations, detections) if 40 <= (o.timestamp - BASE).total_seconds() < 41
                    and o.quality == "estimated"]
        self.assertEqual(len(replayed), 20)
        for _, detection in replayed:
            self.assertEqual(detection.status, "data_quality")

    def test_live_results_equal_the_series_without_the_replay(self):
        with_obs, with_det = self._detections(True)
        _, without_det = self._detections(False)
        live_with = [d for o, d in zip(with_obs, with_det) if o.quality != "estimated"]
        self.assertEqual([(d.timestamp, d.status, d.score) for d in live_with],
                         [(d.timestamp, d.status, d.score) for d in without_det])
        self.assertEqual(sum(d.status == "anomaly" for d in live_with), 1)  # the live spike only

    def test_legacy_switch_scores_the_replay_again(self):
        _, detections = self._detections(True, exclude_backlog=False)
        self.assertGreater(sum(d.status == "anomaly" for d in detections), 1)

    def test_plain_csv_without_delivery_column_is_unchanged(self):
        header = "timestamp,voltage_phase_a_v,frequency_hz,average_current_a\n"
        stamp = BASE.isoformat().replace("+00:00", "Z")
        path = _write(f"{stamp},220.0,50.0,5.0\n", header=header)
        series, _ = read_all(path, ["average_current_a"], max_rows=MAX_ROWS)
        self.assertEqual(series["average_current_a"][0].quality, "valid")


if __name__ == "__main__":
    unittest.main()

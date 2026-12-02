"""Self-check for the Tram Tong anomaly adapter: quality mapping, gap reset, both detectors."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.tramtong_anomaly import (  # noqa: E402
    GAP_RESET_SECONDS,
    analyze_metric,
    read_all,
    split_on_gaps,
)


UTC = timezone.utc
BASE = datetime(2026, 10, 28, 9, 0, tzinfo=UTC)

HEADER_TRUST = (
    "timestamp,delivery,trust,frame_type,seconds_since_full_frame,"
    "voltage_phase_a_v,frequency_hz,average_current_a,total_power_factor\n"
)


def _write(rows: str, header: str = HEADER_TRUST) -> str:
    fh = tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, encoding="utf-8")
    fh.write(header)
    fh.write(rows)
    fh.close()
    return fh.name


def _row(ts: datetime, volt="220.0", freq="50.0", cur="5.0", pf="0.95") -> str:
    stamp = ts.isoformat().replace("+00:00", "Z")
    return f"{stamp},live,ok,delta,2.0,{volt},{freq},{cur},{pf}\n"


class TramTongAnomalyTests(unittest.TestCase):
    def test_empty_value_becomes_missing(self):
        path = _write(_row(BASE, cur=""))
        series, _ = read_all(path, ["average_current_a"])
        self.assertEqual(series["average_current_a"][0].quality, "missing")
        self.assertIsNone(series["average_current_a"][0].value)

    def test_frequency_threshold_flags_out_of_band(self):
        rows = [_row(BASE + timedelta(seconds=i), freq="50.0") for i in range(4)]
        rows.append(_row(BASE + timedelta(seconds=4), freq="51.2"))  # above upper bound
        path = _write("".join(rows))
        series, _ = read_all(path, ["frequency_hz"])
        dets = analyze_metric(series["frequency_hz"], "frequency_hz")
        flagged = next(d for d in dets if d.status == "anomaly")
        self.assertEqual(flagged.event_type, "threshold_high")
        self.assertEqual(flagged.severity, "high")  # 0.7 Hz / 0.1 scale = 7.0 >= 5.0

    def test_baseline_flags_spike_not_steady(self):
        rows = [_row(BASE + timedelta(seconds=i), cur="5.0") for i in range(39)]
        rows.append(_row(BASE + timedelta(seconds=39), cur="50.0"))  # 10x spike
        path = _write("".join(rows))
        series, _ = read_all(path, ["average_current_a"])
        dets = analyze_metric(series["average_current_a"], "average_current_a")
        self.assertEqual(dets[-1].status, "anomaly")
        self.assertTrue(all(d.status != "anomaly" for d in dets[:39]))

    def test_plain_csv_without_trust_cols(self):
        header = "timestamp,voltage_phase_a_v,frequency_hz,average_current_a\n"
        stamp = BASE.isoformat().replace("+00:00", "Z")
        path = _write(f"{stamp},220.0,50.0,5.0\n", header=header)
        series, context = read_all(path, ["frequency_hz"])
        self.assertEqual(len(series["frequency_hz"]), 1)
        self.assertEqual(context, {})

    def test_power_factor_gated_at_low_load(self):
        # High current -> PF kept; near-zero current -> PF gated to missing.
        path = _write(_row(BASE, cur="5.0", pf="0.9") + _row(BASE + timedelta(seconds=1), cur="0.1", pf="-0.7"))
        series, _ = read_all(path, ["total_power_factor"])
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
        series, _ = read_all(path, ["average_current_a"])
        segments = split_on_gaps(series["average_current_a"], GAP_RESET_SECONDS)
        self.assertEqual(len(segments), 2)
        self.assertEqual([len(s) for s in segments], [39, 1])
        dets = analyze_metric(series["average_current_a"], "average_current_a")
        self.assertEqual(dets[-1].status, "insufficient_data")


if __name__ == "__main__":
    unittest.main()

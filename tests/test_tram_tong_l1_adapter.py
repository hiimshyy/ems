"""The L1->Observation bridge must map provenance to quality and feed the detector."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.tram_tong_l1_adapter import (  # noqa: E402
    observations_from_snapshot,
    series_from_snapshots,
)
from ems_ai.tramtong_anomaly import BASELINE_METRICS, _baseline_config, analyze_metric  # noqa: E402


UTC = timezone.utc
BASE = datetime(2026, 10, 28, 9, 0, tzinfo=UTC)


def _snapshot(ts, params):
    return {
        "validation_scope": "register_frame",
        "received_at": ts.isoformat().replace("+00:00", "Z"),
        "parameters": params,
    }


def _entry(value, words="in_message", issue=None):
    e = {"unit": "A", "value": value, "words": words}
    if issue is not None:
        e["issue"] = issue
    return e


class L1AdapterTests(unittest.TestCase):
    def test_provenance_maps_to_quality(self):
        params = {
            "average_current_a": _entry("5.0", "in_message"),
            "voltage_phase_a_v": _entry("220.0", "carried"),
            "total_active_power_kw": _entry("1.0", "stale"),
            "frequency_hz": _entry(None, "missing_word"),
            "total_reactive_power_kvar": _entry("0.5", "in_message", issue="non_finite_float"),
        }
        obs = observations_from_snapshot(_snapshot(BASE, params), params.keys())
        self.assertEqual(obs["average_current_a"].quality, "valid")
        self.assertEqual(obs["voltage_phase_a_v"].quality, "valid")
        self.assertEqual(obs["total_active_power_kw"].quality, "estimated")
        self.assertEqual(obs["frequency_hz"].quality, "missing")
        self.assertIsNone(obs["frequency_hz"].value)
        self.assertEqual(obs["total_reactive_power_kvar"].quality, "invalid")

    def test_rejected_frame_yields_missing(self):
        # A gateway status / rejected frame has no parameters block.
        body = {"received_at": BASE.isoformat().replace("+00:00", "Z"), "stage": "decode"}
        obs = observations_from_snapshot(body, ["average_current_a", "frequency_hz"])
        self.assertTrue(all(o.quality == "missing" and o.value is None for o in obs.values()))

    def test_power_factor_gated_at_low_load(self):
        high = _snapshot(BASE, {
            "average_current_a": _entry("5.0"), "total_power_factor": _entry("0.9"),
        })
        low = _snapshot(BASE, {
            "average_current_a": _entry("0.1"), "total_power_factor": _entry("-0.7"),
        })
        self.assertEqual(observations_from_snapshot(high, ["total_power_factor"])["total_power_factor"].quality, "valid")
        self.assertEqual(observations_from_snapshot(low, ["total_power_factor"])["total_power_factor"].quality, "missing")

    def test_series_feeds_detector_and_flags_spike(self):
        bodies = []
        for i in range(39):
            ts = BASE + timedelta(seconds=i)
            bodies.append(_snapshot(ts, {"average_current_a": _entry("5.0")}))
        bodies.append(_snapshot(BASE + timedelta(seconds=39), {"average_current_a": _entry("50.0")}))
        series = series_from_snapshots(bodies, ["average_current_a"])
        dets = analyze_metric(series["average_current_a"], "average_current_a")
        self.assertEqual(dets[-1].status, "anomaly")
        self.assertTrue(all(d.status != "anomaly" for d in dets[:39]))

    def test_estimated_quality_makes_detector_abstain(self):
        # A stale (estimated) reading must be data_quality, not scored.
        bodies = [_snapshot(BASE + timedelta(seconds=i), {"average_current_a": _entry("5.0")}) for i in range(35)]
        bodies.append(_snapshot(BASE + timedelta(seconds=35), {"average_current_a": _entry("5.0", "stale")}))
        series = series_from_snapshots(bodies, ["average_current_a"])
        dets = analyze_metric(series["average_current_a"], "average_current_a")
        self.assertEqual(dets[-1].status, "data_quality")


if __name__ == "__main__":
    unittest.main()

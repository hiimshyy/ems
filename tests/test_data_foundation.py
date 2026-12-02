"""Behavior checks for the draft EMS measurement and time-series foundation."""

from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import sys
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.contract import (  # noqa: E402
    CONTRACT_VERSION,
    MeasurementKind,
    MetricSpec,
    QualityFlag,
    RawMeasurement,
    Utility,
    make_metric_registry,
    parse_measurement,
)
from ems_ai.pipeline import (  # noqa: E402
    ConsumptionInterval,
    clean_measurements,
    derive_counter_intervals,
    interval_measurements_to_consumption,
    resample_consumption,
    resample_instant,
)


UTC = timezone.utc
BASE = datetime(2026, 10, 20, tzinfo=UTC)


def _raw(
    measurement_id: str,
    observed_at: datetime,
    value: str = "1",
    *,
    utility: str = "electric",
    metric: str = "energy",
    kind: str = "counter",
    unit: str = "kWh",
    interval_start: datetime | None = None,
    received_at: datetime | None = None,
) -> RawMeasurement:
    payload = {
        "schema_version": CONTRACT_VERSION,
        "measurement_id": measurement_id,
        "source_id": "ems-a",
        "meter_id": "main-1",
        "utility": utility,
        "metric": metric,
        "kind": kind,
        "value": value,
        "unit": unit,
        "observed_at": observed_at.isoformat(),
    }
    if interval_start is not None:
        payload["interval_start"] = interval_start.isoformat()
    return RawMeasurement.from_payload(payload, received_at or observed_at + timedelta(minutes=1))


class ContractTests(unittest.TestCase):
    def test_l0_remains_unchanged_while_l1_normalizes_unit_and_timezone(self) -> None:
        payload = {
            "schema_version": CONTRACT_VERSION,
            "measurement_id": "e-1",
            "source_id": "ems-a",
            "meter_id": "main-1",
            "utility": "electric",
            "metric": "energy",
            "kind": "counter",
            "value": "1000",
            "unit": "Wh",
            "observed_at": "2026-10-20T07:00:00+07:00",
            "metadata": {"tags": ["original"]},
        }
        raw = RawMeasurement.from_payload(payload, BASE)
        payload["metadata"]["tags"].append("changed")
        raw.payload["metadata"]["tags"].append("copy changed")
        self.assertEqual(raw.payload["metadata"]["tags"], ["original"])
        with self.assertRaises(FrozenInstanceError):
            raw.payload_json = "{}"

        registry = make_metric_registry([
            MetricSpec(Utility.ELECTRIC, "energy", MeasurementKind.COUNTER, "kWh", {"Wh": Decimal("0.001")})
        ])
        result = parse_measurement(raw, metric_registry=registry)
        self.assertEqual(result.issues, ())
        assert result.measurement is not None
        self.assertEqual(result.measurement.value, Decimal("1.000"))
        self.assertEqual(result.measurement.unit, "kWh")
        self.assertEqual(result.measurement.observed_at, BASE)
        self.assertEqual(raw.payload["value"], "1000")
        self.assertEqual(raw.payload["unit"], "Wh")

    def test_all_three_utilities_and_kinds_are_valid_without_assumed_metric_catalog(self) -> None:
        cases = [
            _raw("electric", BASE, "12.4", metric="power", kind="instant", unit="kW"),
            _raw("water", BASE + timedelta(hours=1), "2", utility="water", metric="volume", kind="interval", unit="m3", interval_start=BASE),
            _raw("gas", BASE, "10", utility="gas", metric="volume", kind="counter", unit="Nm3"),
        ]
        results = [parse_measurement(item) for item in cases]
        self.assertTrue(all(result.measurement is not None for result in results))
        self.assertEqual([result.measurement.utility for result in results], [Utility.ELECTRIC, Utility.WATER, Utility.GAS])

    def test_invalid_timestamp_unit_and_interval_are_reported_without_l1_output(self) -> None:
        registry = make_metric_registry([
            MetricSpec(Utility.ELECTRIC, "energy", MeasurementKind.COUNTER, "kWh")
        ])
        bad_time = _raw("bad-time", BASE, unit="kWh")
        payload = bad_time.payload
        payload["observed_at"] = "2026-10-20T00:00:00"
        self.assertIn("invalid_timestamp", {
            issue.code for issue in parse_measurement(RawMeasurement.from_payload(payload, BASE), metric_registry=registry).issues
        })
        bad_unit = _raw("bad-unit", BASE, unit="m3")
        self.assertIn("invalid_unit", {
            issue.code for issue in parse_measurement(bad_unit, metric_registry=registry).issues
        })
        bad_interval = _raw("bad-interval", BASE, kind="interval", interval_start=BASE)
        self.assertIn("invalid_interval", {
            issue.code for issue in parse_measurement(bad_interval).issues
        })


class PipelineTests(unittest.TestCase):
    def test_cleaning_flags_late_order_gap_duplicate_conflict_and_preserves_rejects(self) -> None:
        hour = timedelta(hours=1)
        records = [
            _raw("a", BASE, "100"),
            _raw("d", BASE + 3 * hour, "130", received_at=BASE + 3 * hour + timedelta(minutes=45)),
            _raw("b", BASE + hour, "110", received_at=BASE + 3 * hour + timedelta(minutes=50)),
            _raw("d", BASE + 3 * hour, "130", received_at=BASE + 3 * hour + timedelta(minutes=51)),
            _raw("d", BASE + 3 * hour, "135", received_at=BASE + 3 * hour + timedelta(minutes=52)),
        ]
        bad_payload = records[0].payload
        bad_payload["value"] = "not-a-number"
        records.append(RawMeasurement.from_payload(bad_payload, BASE))
        key = ("ems-a", "main-1", Utility.ELECTRIC, "energy", MeasurementKind.COUNTER)
        result = clean_measurements(
            records,
            expected_periods={key: hour},
            allowed_lateness=timedelta(minutes=30),
        )
        self.assertEqual([item.measurement_id for item in result.measurements], ["a", "b", "d"])
        self.assertEqual(len(result.rejected), 1)
        self.assertEqual(result.rejected[0].raw.payload["value"], "not-a-number")
        self.assertIn(QualityFlag.OUT_OF_ORDER, result.measurements[1].quality_flags)
        self.assertIn(QualityFlag.GAP_BEFORE, result.measurements[2].quality_flags)
        self.assertIn(QualityFlag.LATE, result.measurements[2].quality_flags)
        self.assertIn(QualityFlag.DUPLICATE, result.measurements[2].quality_flags)
        self.assertIn(QualityFlag.CONFLICT, result.measurements[2].quality_flags)
        self.assertEqual(result.measurements[2].value, Decimal("130"))
        self.assertEqual({event.code for event in result.events}, {
            "out_of_order", "gap_before", "late", "duplicate", "conflict"
        })
        derived = derive_counter_intervals(result.measurements)
        self.assertEqual([item.value for item in derived.intervals], [Decimal("10")])
        self.assertIn("conflict_excluded", {event.code for event in derived.events})

    def test_counter_reset_omits_unknown_interval_then_resumes(self) -> None:
        hour = timedelta(hours=1)
        records = [
            _raw("a", BASE, "100"),
            _raw("b", BASE + hour, "120"),
            _raw("c", BASE + 2 * hour, "5"),
            _raw("d", BASE + 3 * hour, "9"),
        ]
        clean = clean_measurements(records)
        derived = derive_counter_intervals(clean.measurements)
        self.assertEqual([item.value for item in derived.intervals], [Decimal("20"), Decimal("4")])
        self.assertEqual([(item.start, item.end) for item in derived.intervals], [
            (BASE, BASE + hour), (BASE + 2 * hour, BASE + 3 * hour)
        ])
        self.assertEqual([event.code for event in derived.events], ["counter_reset"])
        self.assertEqual([item.value for item in clean.measurements], [Decimal("100"), Decimal("120"), Decimal("5"), Decimal("9")])

    def test_instant_resampling_averages_observed_buckets_without_filling_gaps(self) -> None:
        records = [
            _raw("a", BASE, "2", metric="power", kind="instant", unit="kW"),
            _raw("b", BASE + timedelta(minutes=30), "4", metric="power", kind="instant", unit="kW"),
            _raw("c", BASE + timedelta(hours=2), "10", metric="power", kind="instant", unit="kW"),
        ]
        output = resample_instant(clean_measurements(records).measurements, timedelta(hours=1))
        self.assertEqual([item.value for item in output], [Decimal("3"), Decimal("10")])
        self.assertEqual([item.sample_count for item in output], [2, 1])
        self.assertEqual([item.start for item in output], [BASE, BASE + timedelta(hours=2)])

    def test_instant_resampling_rejects_unit_changes_across_buckets(self) -> None:
        records = [
            _raw("a", BASE, "2", metric="power", kind="instant", unit="kW"),
            _raw("b", BASE + timedelta(hours=1), "2000", metric="power", kind="instant", unit="W"),
        ]
        with self.assertRaisesRegex(ValueError, "mixed units"):
            resample_instant(clean_measurements(records).measurements, timedelta(hours=1))

    def test_instant_resampling_rejects_conflicting_duplicate(self) -> None:
        records = [
            _raw("a", BASE, "2", metric="power", kind="instant", unit="kW"),
            _raw("a", BASE, "200", metric="power", kind="instant", unit="kW"),
        ]
        cleaned = clean_measurements(records)
        self.assertIn(QualityFlag.CONFLICT, cleaned.measurements[0].quality_flags)
        with self.assertRaisesRegex(ValueError, "conflicting"):
            resample_instant(cleaned.measurements, timedelta(hours=1))

    def test_interval_totals_require_explicit_allocation_across_bucket_edge(self) -> None:
        start = BASE + timedelta(minutes=30)
        end = BASE + timedelta(hours=1, minutes=30)
        record = _raw("w1", end, "10", utility="water", metric="volume", kind="interval", unit="m3", interval_start=start)
        intervals = interval_measurements_to_consumption(clean_measurements([record]).measurements)
        with self.assertRaisesRegex(ValueError, "uniform allocation"):
            resample_consumption(intervals, timedelta(hours=1))
        output = resample_consumption(intervals, timedelta(hours=1), allocation="uniform")
        self.assertEqual([item.value for item in output], [Decimal("5.0"), Decimal("5.0")])
        self.assertEqual(sum((item.value for item in output), Decimal(0)), Decimal("10"))
        self.assertTrue(all(QualityFlag.ESTIMATED_ALLOCATION in item.quality_flags for item in output))

    def test_consumption_resampling_rejects_overlaps(self) -> None:
        interval = ConsumptionInterval(
            "ems-a", "main-1", Utility.GAS, "volume", BASE,
            BASE + timedelta(hours=1), Decimal("1"), "Nm3", ("a",)
        )
        overlapping = ConsumptionInterval(
            "ems-a", "main-1", Utility.GAS, "volume", BASE + timedelta(minutes=30),
            BASE + timedelta(hours=2), Decimal("2"), "Nm3", ("b",)
        )
        with self.assertRaisesRegex(ValueError, "overlapping"):
            resample_consumption([interval, overlapping], timedelta(hours=1), allocation="uniform")


if __name__ == "__main__":
    unittest.main()

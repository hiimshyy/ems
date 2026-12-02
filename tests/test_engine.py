"""End-to-end checks for exact-stream batch orchestration."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import sys
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.anomaly import BaselineConfig, SeverityBands, ThresholdRule  # noqa: E402
from ems_ai.condition import ConditionConfig  # noqa: E402
from ems_ai.contract import (  # noqa: E402
    CONTRACT_VERSION,
    MeasurementKind,
    MetricSpec,
    RawMeasurement,
    Utility,
    make_metric_registry,
)
from ems_ai.engine import (  # noqa: E402
    ConditionPlan,
    EngineConfig,
    ForecastPlan,
    StreamKey,
    StreamPlan,
    run_batch,
)


BASE = datetime(2026, 10, 20, tzinfo=timezone.utc)
HOUR = timedelta(hours=1)
SEVERITY = SeverityBands(medium_at=3, high_at=5)


def raw(
    item_id: str,
    hour: int,
    value: str,
    *,
    utility: str,
    metric: str,
    kind: str,
    unit: str,
    received_delay: timedelta = timedelta(minutes=1),
) -> RawMeasurement:
    observed_at = BASE + HOUR * hour
    payload = {
        "schema_version": CONTRACT_VERSION,
        "measurement_id": item_id,
        "source_id": "ems",
        "meter_id": f"{utility}-main",
        "utility": utility,
        "metric": metric,
        "kind": kind,
        "value": value,
        "unit": unit,
        "observed_at": observed_at.isoformat(),
    }
    if kind == "interval":
        payload["interval_start"] = (observed_at - HOUR).isoformat()
    return RawMeasurement.from_payload(payload, observed_at + received_delay)


class EngineTests(unittest.TestCase):
    def test_three_utilities_quality_labels_forecast_and_condition(self) -> None:
        electric = StreamKey("ems", "electric-main", Utility.ELECTRIC, "power", "instant")
        water = StreamKey("ems", "water-main", Utility.WATER, "volume", "counter_delta")
        gas = StreamKey("ems", "gas-main", Utility.GAS, "volume", "interval_total")
        registry = make_metric_registry([
            MetricSpec(Utility.ELECTRIC, "power", MeasurementKind.INSTANT, "kW"),
            MetricSpec(Utility.WATER, "volume", MeasurementKind.COUNTER, "m3"),
            MetricSpec(Utility.GAS, "volume", MeasurementKind.INTERVAL, "Nm3"),
        ])
        config = EngineConfig(
            bucket_width=HOUR,
            metric_registry=registry,
            expected_periods={electric.series_key: HOUR, water.series_key: HOUR, gas.series_key: HOUR},
            allowed_lateness=timedelta(minutes=30),
            plans={
                electric: StreamPlan(
                    unit="kW",
                    threshold_rules=(ThresholdRule("power-max", "rule-1", 1, SEVERITY, upper=20),),
                    baseline=BaselineConfig("baseline-1", 4, 3, 2, 1, SEVERITY),
                    forecast=ForecastPlan("forecast-1", "last_value", 2, 4, min_history=3),
                ),
                water: StreamPlan(
                    unit="m3",
                    forecast=ForecastPlan("forecast-water-1", "last_value", 1, 3, min_history=2),
                ),
                gas: StreamPlan(
                    unit="Nm3",
                    threshold_rules=(ThresholdRule("gas-max", "rule-gas-1", 1, SEVERITY, upper=6),),
                    condition=ConditionPlan(
                        ConditionConfig(
                            version="condition-1", window=HOUR, expected_interval=HOUR,
                            persistence_windows=2, min_coverage=1, min_reference=3,
                            min_scale=1, shift_threshold=2, severity=SEVERITY,
                        ),
                        reference_start=BASE + HOUR,
                        reference_end=BASE + HOUR * 3,
                    ),
                ),
            },
        )
        records = [
            *[raw(f"e-{hour}", hour, value, utility="electric", metric="power", kind="instant", unit="kW")
              for hour, value in enumerate(["10", "10", "10", "50"])],
            raw("w-0", 0, "100", utility="water", metric="volume", kind="counter", unit="m3"),
            raw("w-1", 1, "110", utility="water", metric="volume", kind="counter", unit="m3"),
            raw("w-2", 2, "5", utility="water", metric="volume", kind="counter", unit="m3", received_delay=HOUR),
            raw("w-3", 3, "7", utility="water", metric="volume", kind="counter", unit="m3"),
            *[raw(f"g-{hour}", hour, value, utility="gas", metric="volume", kind="interval", unit="Nm3")
              for hour, value in enumerate(["3", "3", "3", "10", "10"], start=1)],
            raw("bad-unit", 5, "100", utility="electric", metric="power", kind="instant", unit="m3"),
        ]
        original_json = tuple(item.payload_json for item in records)
        result = run_batch(records, config)
        by_key = {item.stream: item for item in result.streams}

        self.assertEqual(result.raw_count, 14)
        self.assertEqual(result.cleaned_count, 13)
        self.assertEqual(len(result.rejected), 1)
        self.assertEqual(result.rejected[0].raw.payload["measurement_id"], "bad-unit")
        self.assertEqual(tuple(item.payload_json for item in records), original_json)
        self.assertEqual({event.code for event in result.data_quality_events} & {"late", "counter_reset", "missing_bucket"},
                         {"late", "counter_reset", "missing_bucket"})

        electric_result = by_key[electric]
        self.assertEqual(electric_result.status, "ok")
        self.assertEqual(electric_result.threshold_detections[-1].status, "anomaly")
        self.assertEqual(electric_result.baseline_detections[-1].status, "anomaly")
        assert electric_result.forecast is not None and electric_result.forecast.result is not None
        self.assertEqual(electric_result.forecast.model_version, "forecast-1")
        self.assertEqual(electric_result.forecast.status, "ok")
        self.assertEqual([point.value for point in electric_result.forecast.result.points], [50.0, 50.0])

        water_result = by_key[water]
        self.assertEqual([item.value for item in water_result.observations], [10.0, None, 2.0])
        self.assertEqual([item.quality for item in water_result.observations], ["valid", "missing", "late"])
        assert water_result.forecast is not None
        self.assertEqual(water_result.forecast.status, "insufficient_data")

        gas_result = by_key[gas]
        assert gas_result.condition is not None
        self.assertEqual(gas_result.condition.status, "change")
        self.assertEqual(gas_result.condition.event_type, "persistent_system_shift")
        self.assertEqual(gas_result.condition.investigation_priority, "high")
        self.assertTrue(all(label.source == "rule" for label in result.labels))
        self.assertEqual(sum(label.label == "anomaly" for label in result.labels), 3)
        json_document = json.loads(result.to_json())
        self.assertEqual(json_document["streams"][0]["stream"]["utility"], "electric")
        self.assertEqual(json_document["streams"][0]["forecast"]["model_version"], "forecast-1")
        self.assertEqual(json_document["streams"][0]["forecast"]["parameters"]["horizon_steps"], 2)
        self.assertEqual(json_document["rejected"][0]["issues"][0]["code"], "invalid_unit")

    def test_strict_allocation_unavailable_is_isolated_to_one_stream(self) -> None:
        water = StreamKey("ems", "water-main", Utility.WATER, "volume", "interval_total")
        electric = StreamKey("ems", "electric-main", Utility.ELECTRIC, "power", "instant")
        config = EngineConfig(
            bucket_width=HOUR,
            plans={
                water: StreamPlan(unit="m3"),
                electric: StreamPlan(unit="kW", forecast=ForecastPlan("v1", "last_value", 1, 1)),
            },
        )
        crossing_payload = raw("w-1", 1, "10", utility="water", metric="volume", kind="interval", unit="m3").payload
        crossing_payload["interval_start"] = (BASE + timedelta(minutes=30)).isoformat()
        crossing_payload["observed_at"] = (BASE + HOUR + timedelta(minutes=30)).isoformat()
        crossing = RawMeasurement.from_payload(crossing_payload, BASE + HOUR + timedelta(minutes=31))
        records = [
            crossing,
            raw("e-0", 0, "7", utility="electric", metric="power", kind="instant", unit="kW"),
        ]
        result = run_batch(records, config)
        by_key = {item.stream: item for item in result.streams}
        self.assertEqual(by_key[water].status, "unavailable")
        self.assertIn("uniform allocation", by_key[water].reason or "")
        self.assertEqual(by_key[electric].forecast.status, "ok")
        self.assertIn("stream_unavailable", {event.code for event in result.data_quality_events})

    def test_baseline_restarts_after_missing_bucket(self) -> None:
        key = StreamKey("ems", "electric-main", Utility.ELECTRIC, "power", "instant")
        config = EngineConfig(
            bucket_width=HOUR,
            plans={
                key: StreamPlan(
                    unit="kW",
                    threshold_rules=(ThresholdRule("max", "r1", 1, SEVERITY, upper=20),),
                    baseline=BaselineConfig("b1", 3, 3, 2, 1, SEVERITY),
                )
            },
        )
        records = [
            raw("e0", 0, "10", utility="electric", metric="power", kind="instant", unit="kW"),
            raw("e1", 1, "10", utility="electric", metric="power", kind="instant", unit="kW"),
            raw("e2", 2, "10", utility="electric", metric="power", kind="instant", unit="kW"),
            raw("e5", 5, "50", utility="electric", metric="power", kind="instant", unit="kW"),
        ]
        result = run_batch(records, config).streams[0]
        self.assertEqual(result.threshold_detections[-1].status, "anomaly")
        self.assertEqual(result.baseline_detections[-1].status, "insufficient_data")
        self.assertEqual([item.quality for item in result.observations], ["valid", "valid", "valid", "missing", "valid"])

    def test_unplanned_valid_stream_is_reported(self) -> None:
        electric = StreamKey("ems", "electric-main", Utility.ELECTRIC, "power", "instant")
        config = EngineConfig(bucket_width=HOUR, plans={electric: StreamPlan(unit="kW")})
        record = raw("w-1", 1, "10", utility="water", metric="volume", kind="counter", unit="m3")
        result = run_batch([record], config)
        self.assertEqual(result.streams[0].status, "no_data")
        self.assertIn("unplanned_stream", {event.code for event in result.data_quality_events})

    def test_forecast_model_parameters_are_explicit(self) -> None:
        with self.assertRaisesRegex(ValueError, "requires window"):
            ForecastPlan("v1", "moving_average", 1, 3)
        with self.assertRaisesRegex(ValueError, "requires seasonal_period"):
            ForecastPlan("v1", "seasonal_naive", 1, 3)

    def test_identical_mqtt_redelivery_keeps_first_measurement_usable(self) -> None:
        key = StreamKey("ems", "electric-main", Utility.ELECTRIC, "power", "instant")
        config = EngineConfig(
            bucket_width=HOUR,
            plans={key: StreamPlan(
                unit="kW",
                threshold_rules=(ThresholdRule("power-max", "r1", 1, SEVERITY, upper=20),),
            )},
        )
        first = raw("same-id", 1, "50", utility="electric", metric="power", kind="instant", unit="kW")
        replay = raw("same-id", 1, "50", utility="electric", metric="power", kind="instant", unit="kW")
        result = run_batch([first, replay], config)
        self.assertIn("duplicate", {event.code for event in result.data_quality_events})
        self.assertEqual(result.streams[0].observations[0].quality, "valid")
        self.assertEqual(result.streams[0].threshold_detections[0].status, "anomaly")

    def test_sparse_instant_bucket_abstains_from_anomaly_and_forecast(self) -> None:
        key = StreamKey("ems", "electric-main", Utility.ELECTRIC, "power", "instant")
        config = EngineConfig(
            bucket_width=HOUR,
            plans={key: StreamPlan(
                unit="kW", min_bucket_coverage=0.9,
                threshold_rules=(ThresholdRule("power-max", "r1", 1, SEVERITY, upper=20),),
                forecast=ForecastPlan("f1", "last_value", 1, 1),
            )},
            expected_periods={key.series_key: timedelta(minutes=1)},
        )
        result = run_batch([
            raw("sparse", 1, "50", utility="electric", metric="power", kind="instant", unit="kW")
        ], config)
        stream = result.streams[0]
        self.assertEqual(stream.observations[0].quality, "missing")
        self.assertEqual(stream.threshold_detections[0].status, "data_quality")
        self.assertEqual(stream.forecast.status, "insufficient_data")
        self.assertEqual(stream.labels, ())
        self.assertIn("low_bucket_coverage", {event.code for event in result.data_quality_events})

    def test_partial_interval_bucket_abstains_from_anomaly(self) -> None:
        key = StreamKey("ems", "gas-main", Utility.GAS, "volume", "interval_total")
        config = EngineConfig(
            bucket_width=HOUR,
            plans={key: StreamPlan(
                unit="Nm3", min_bucket_coverage=0.9,
                threshold_rules=(ThresholdRule("gas-max", "r1", 1, SEVERITY, upper=20),),
            )},
        )
        payload = raw("partial", 1, "50", utility="gas", metric="volume", kind="interval", unit="Nm3").payload
        payload["interval_start"] = (BASE + timedelta(minutes=30)).isoformat()
        measurement = RawMeasurement.from_payload(payload, BASE + HOUR + timedelta(minutes=1))
        result = run_batch([measurement], config)
        self.assertEqual(result.streams[0].observations[0].quality, "missing")
        self.assertEqual(result.streams[0].threshold_detections[0].status, "data_quality")
        self.assertEqual(result.streams[0].labels, ())

    def test_nonnegative_forecast_flags_negative_ets_without_clipping(self) -> None:
        key = StreamKey("ems", "water-main", Utility.WATER, "flow", "instant")
        config = EngineConfig(
            bucket_width=HOUR,
            expected_periods={key.series_key: HOUR},
            plans={key: StreamPlan(
                unit="m3/h", min_bucket_coverage=1.0,
                forecast=ForecastPlan("ets-v1", "ets", 1, 2, value_domain="nonnegative"),
            )},
        )
        records = [
            raw("flow-0", 0, "10", utility="water", metric="flow", kind="instant", unit="m3/h"),
            raw("flow-1", 1, "0", utility="water", metric="flow", kind="instant", unit="m3/h"),
        ]
        outcome = run_batch(records, config).streams[0].forecast
        self.assertEqual(outcome.status, "out_of_domain")
        self.assertLess(outcome.result.points[0].value, 0)


if __name__ == "__main__":
    unittest.main()

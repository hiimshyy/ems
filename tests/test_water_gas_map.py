"""Main water, LNG and CNG stations (ADDR=1): documented keys, unit conversion, L1 decode."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai import tram_tong_map, water_gas_map  # noqa: E402
from ems_ai.cleaning import CleaningStats  # noqa: E402
from ems_ai.contract import Utility  # noqa: E402
from ems_ai.decode_worker import (  # noqa: E402
    DECODER_SOURCE_FILES, DECODER_VERSION, decode_worker_key, poll_decode_page,
)
from ems_ai.engine import EngineConfig, StreamKey, StreamPlan  # noqa: E402
from ems_ai.pipeline_config import CleaningConfig  # noqa: E402
from ems_ai.quality_worker import poll_quality_page  # noqa: E402
from ems_ai.storage import SQLiteLedger  # noqa: E402
from ems_ai.tram_tong_l1_adapter import iter_clean_l1  # noqa: E402
from ems_ai.tram_tong_map import (  # noqa: E402
    SNAPSHOT_COMPLETE, SNAPSHOT_INCOMPLETE, SNAPSHOT_NO_FULL_FRAME, WORDS_CARRIED,
    WORDS_IN_MESSAGE, WORDS_MISSING, WORDS_STALE, RegisterCache, mark_data_loss,
)
from ems_ai.water_gas_map import CNG, LNG, STATIONS, WATER  # noqa: E402


T0 = datetime(2026, 12, 16, 8, 0, tzinfo=timezone.utc)


def _f32(value: float) -> tuple[int, int]:
    return struct.unpack(">HH", struct.pack(">f", value))


def _abcd(keys, value):
    high, low = _f32(value)
    return {keys[0]: high, keys[1]: low}


def _cdab(keys, value):
    high, low = _f32(value)
    return {keys[0]: low, keys[1]: high}


def _f64(keys, value):
    return dict(zip(keys, struct.unpack(">HHHH", struct.pack(">d", value))))


# Synthetic physical values chosen to be exact in float32/float64, and what the
# mapper must report for them (the raw unit differs for the LNG flows/pressure).
def _words(station) -> dict[str, int]:
    if station is WATER:
        return {**_cdab(("a3874", "a3875"), 12.5), **_cdab(("a2610", "a2611"), 1000.25)}
    if station is LNG:
        return {**_abcd(("a30000", "a30001"), 0.125),            # m3/s
                **_abcd(("a30002", "a30003"), 0.25),             # Nm3/s
                **_abcd(("a30024", "a30025"), 101325.0),         # Pa
                **_f64(("a30028", "a30029", "a30030", "a30031"), 12345.678),
                **_f64(("a30032", "a30033", "a30034", "a30035"), 23456.789)}
    return {**_cdab(("a2013", "a2014"), 154.5), **_cdab(("a2009", "a2010"), 710.25),
            **_cdab(("a2610", "a2611"), 19016.0), **_cdab(("a2810", "a2811"), 62284.0),
            **_cdab(("a32677", "a32678"), 5.5)}


# Literal identity of each station, so a swapped source_id/device_id/topic cannot hide.
IDENTITY = {
    "nuoc-tong": ("iwoclouddat/DAT/DAT_COMMON_0000/PUMP001/r", "PUMP001", "nuoc_tong"),
    "lng-tong": ("iwoclouddat/DAT/DAT_COMMON_0000/GAS001/r", "GAS001", "lng_tong"),
    "cng-tong": ("iwoclouddat/DAT/DAT_COMMON_0000/GAS002/r", "GAS002", "cng_tong"),
}

EXPECTED = {
    WATER: {"water_flow_rate_m3h": "12.5", "water_total_volume_m3": "1000.25"},
    LNG: {"lng_actual_flow_rate_m3h": "450", "lng_normal_flow_rate_nm3h": "900",
          "lng_absolute_pressure_bar": "1.01325", "lng_total_volume_m3": "12345.678",
          "lng_total_normal_volume_nm3": "23456.789"},
    CNG: {"cng_actual_flow_rate_m3h": "154.5", "cng_normal_flow_rate_nm3h": "710.25",
          "cng_total_volume_m3": "19016", "cng_total_normal_volume_nm3": "62284",
          "cng_absolute_pressure_bar": "5.5"},
}


def _full(station, words=None, addr=1, **extra) -> dict:
    plain = {str(index): 1 for index in range(1, 25)}      # configuration registers
    return {"ADDR": addr, "SN": "synthetic", **plain, **(words or _words(station)), **extra}


def _delta(words, addr=1, **extra) -> dict:
    return {"ADDR": addr, "SN": "synthetic", **words, **extra}


def _map(station, payload, cache, seconds=0.0, event="e"):
    return station.map_frame(payload, cache, raw_event_id=event,
                             received_at=T0 + timedelta(seconds=seconds))


class RegisterMapTests(unittest.TestCase):
    def test_maps_cover_only_documented_keys_and_topics_are_distinct(self):
        self.assertEqual([len(s.documented_keys) for s in STATIONS], [4, 14, 10])
        self.assertEqual([len(s.params) for s in STATIONS], [2, 5, 5])
        for undocumented in ("a30022", "a30023", "a30040", "a2612", "a2613", "a2017", "a8",
                             "ADDR", "SN", "7"):
            for station in STATIONS:
                self.assertNotIn(undocumented, station.documented_keys)
        self.assertEqual(len({s.topic for s in STATIONS} | {tram_tong_map.TOPIC}), 4)
        self.assertEqual({s.topic.split("/")[-2] for s in STATIONS}, {"PUMP001", "GAS001", "GAS002"})
        self.assertEqual(len({s.cache_stream_key() for s in STATIONS}), 3)
        self.assertEqual({s.label: (s.topic, s.source_id, s.device_id) for s in STATIONS}, IDENTITY)
        self.assertEqual(water_gas_map.STATIONS_BY_TOPIC, {s.topic: s for s in STATIONS})

    def test_full_frame_decodes_every_value_in_its_final_unit(self):
        for station in STATIONS:
            with self.subTest(station=station.label):
                mapped = _map(station, _full(station), RegisterCache())
                self.assertIsNone(mapped.error)
                body = mapped.body
                self.assertEqual(body["snapshot"]["status"], SNAPSHOT_COMPLETE)
                self.assertEqual((body["frame_type"], body["addr"], body["observed_at"]),
                                 ("full", 1, None))
                self.assertEqual((body["source_id"], body["device_id"]), IDENTITY[station.label][1:])
                self.assertEqual({k: v["value"] for k, v in body["parameters"].items()},
                                 EXPECTED[station])
                self.assertTrue(all(v["words"] == WORDS_IN_MESSAGE
                                    for v in body["parameters"].values()))
                self.assertEqual(body["ignored_key_count"], 24)       # the plain config keys

    def test_converted_values_keep_their_source_unit(self):
        parameters = _map(LNG, _full(LNG), RegisterCache()).body["parameters"]
        self.assertEqual((parameters["lng_actual_flow_rate_m3h"]["unit"],
                          parameters["lng_actual_flow_rate_m3h"]["source_unit"]), ("m3/h", "m3/s"))
        self.assertEqual(parameters["lng_normal_flow_rate_nm3h"]["source_unit"], "Nm3/s")
        self.assertEqual((parameters["lng_absolute_pressure_bar"]["unit"],
                          parameters["lng_absolute_pressure_bar"]["source_unit"]), ("bar(a)", "Pa"))
        self.assertNotIn("source_unit", parameters["lng_total_volume_m3"])
        water = _map(WATER, _full(WATER), RegisterCache()).body["parameters"]
        self.assertNotIn("source_unit", water["water_flow_rate_m3h"])

    def test_word_order_is_per_metric(self):
        # Water words are CDAB: the same words read as ABCD give another number.
        words = _words(WATER)
        swapped = {"a3874": words["a3875"], "a3875": words["a3874"],
                   "a2610": words["a2611"], "a2611": words["a2610"]}
        values = {k: v["value"] for k, v in
                  _map(WATER, _full(WATER, swapped), RegisterCache()).body["parameters"].items()}
        self.assertNotEqual(values["water_flow_rate_m3h"], "12.5")
        # LNG flow words are ABCD.
        lng = _map(LNG, _full(LNG), RegisterCache()).body["parameters"]
        self.assertEqual(lng["lng_actual_flow_rate_m3h"]["value"], "450")

    def test_full_frame_is_recognised_by_plain_numeric_keys_only(self):
        delta = _map(WATER, _delta(_words(WATER), **{"1": 5, "2": 6}), RegisterCache())
        self.assertEqual((delta.body["frame_type"], delta.body["snapshot"]["status"]),
                         ("delta", SNAPSHOT_NO_FULL_FRAME))
        nine = {str(i): 1 for i in range(1, 10)}
        ten = {str(i): 1 for i in range(1, 11)}
        self.assertEqual(_map(WATER, _delta(_words(WATER), **nine), RegisterCache()).body["frame_type"], "delta")
        self.assertEqual(_map(WATER, _delta(_words(WATER), **ten), RegisterCache()).body["frame_type"], "full")
        # a-prefixed keys never count, however many there are
        many_a = {f"a{i}": 1 for i in range(100, 140)}
        self.assertEqual(_map(WATER, _delta(_words(WATER), **many_a), RegisterCache()).body["frame_type"], "delta")

    def test_delta_before_any_full_frame_and_partial_words(self):
        only_low = _delta({"a3874": _words(WATER)["a3874"]})
        body = _map(WATER, only_low, RegisterCache()).body
        self.assertEqual(body["snapshot"]["status"], SNAPSHOT_NO_FULL_FRAME)
        self.assertEqual({k: v["words"] for k, v in body["parameters"].items()},
                         {"water_flow_rate_m3h": WORDS_MISSING, "water_total_volume_m3": WORDS_MISSING})
        self.assertEqual(body["snapshot"]["values_missing"], 2)

    def test_delta_carries_words_and_a_loss_makes_them_stale_until_the_next_full_frame(self):
        cache = _map(LNG, _full(LNG), RegisterCache(), 0).cache
        low_only = _delta({"a30001": _words(LNG)["a30001"]})
        carried = _map(LNG, low_only, cache, 5)
        values = carried.body["parameters"]
        self.assertEqual(values["lng_actual_flow_rate_m3h"]["words"], WORDS_CARRIED)
        self.assertEqual(carried.body["snapshot"]["status"], SNAPSHOT_COMPLETE)
        lost = mark_data_loss(carried.cache, reason="arrival_gap", received_at=T0 + timedelta(seconds=6))
        flow = _delta({k: _words(LNG)[k] for k in ("a30000", "a30001")})
        after = _map(LNG, flow, lost, 7)
        values = after.body["parameters"]
        self.assertEqual(values["lng_actual_flow_rate_m3h"]["words"], WORDS_IN_MESSAGE)  # both words refreshed
        self.assertEqual(values["lng_total_volume_m3"]["words"], WORDS_STALE)            # none refreshed
        self.assertEqual((after.body["snapshot"]["status"], after.body["snapshot"]["values_stale"]),
                         (SNAPSHOT_INCOMPLETE, 4))
        half = _map(LNG, low_only, lost, 7).body["parameters"]
        self.assertEqual(half["lng_actual_flow_rate_m3h"]["words"], WORDS_STALE)         # a30000 not refreshed
        self.assertEqual(after.body["snapshot"]["suspected_loss"]["reason"], "arrival_gap")
        healed = _map(LNG, _full(LNG), after.cache, 8)
        self.assertEqual((healed.body["snapshot"]["status"], healed.body["snapshot"]["suspected_loss"]),
                         (SNAPSHOT_COMPLETE, None))

    def test_a_loss_before_the_first_full_frame_leaves_words_carried_not_stale(self):
        both = {k: _words(WATER)[k] for k in ("a3874", "a3875")}
        cache = _map(WATER, _delta(both), RegisterCache(), 0).cache
        lost = mark_data_loss(cache, reason="arrival_gap", received_at=T0 + timedelta(seconds=1))
        body = _map(WATER, _delta({"a3874": both["a3874"]}), lost, 2).body
        self.assertEqual(body["snapshot"]["status"], SNAPSHOT_NO_FULL_FRAME)
        self.assertEqual(body["parameters"]["water_flow_rate_m3h"]["words"], WORDS_CARRIED)
        self.assertEqual(body["snapshot"]["values_stale"], 0)       # staleness needs an anchor
        self.assertEqual(body["snapshot"]["suspected_loss"]["reason"], "arrival_gap")

    def test_full_frame_overdue_after_more_than_thirty_minutes(self):
        cache = _map(WATER, _full(WATER), RegisterCache(), 0).cache
        on_time = _map(WATER, _delta({"a3874": 1}), cache, 1800).body["snapshot"]
        late = _map(WATER, _delta({"a3874": 1}), cache, 1801).body["snapshot"]
        self.assertEqual((on_time["full_frame_interval_seconds"], on_time["full_frame_overdue"],
                          on_time["anchor_age_seconds"]), (1800.0, False, 1800.0))
        self.assertEqual((late["full_frame_overdue"], late["anchor_age_seconds"]), (True, 1801.0))

    def test_only_ascii_digits_make_a_key_plain_numeric(self):
        unicode_digits = ["²", "³", "¹"] + [chr(0x660 + i) for i in range(10)]    # super/Arabic-Indic
        extra = {key: 1 for key in unicode_digits}
        self.assertTrue(all(key.isdigit() for key in extra))
        body = _map(WATER, _delta(_words(WATER), **extra), RegisterCache()).body
        self.assertEqual(body["frame_type"], "delta")

    def test_floats_just_below_the_float32_maximum_do_not_crash(self):
        # Short texts of these values round up past the float32 maximum and cannot be packed.
        text = tram_tong_map.float32_text(0x7F7F, 0xFFFF)
        self.assertEqual(struct.pack(">f", float(text)), struct.pack(">HH", 0x7F7F, 0xFFFF))  # round-trips
        self.assertEqual(tram_tong_map.float32_text(0xFF7F, 0xFFFF), "-" + text)
        mapped = _map(WATER, _full(WATER, {**_words(WATER), "a3874": 0xFFFF, "a3875": 0x7F7F}),
                      RegisterCache())
        self.assertEqual(mapped.body["parameters"]["water_flow_rate_m3h"]["value"], text)

    def test_four_word_total_is_stale_when_only_some_of_its_words_were_refreshed(self):
        cache = _map(LNG, _full(LNG), RegisterCache(), 0).cache
        lost = mark_data_loss(cache, reason="arrival_gap", received_at=T0 + timedelta(seconds=1))
        words = _words(LNG)
        partly = _delta({"a30030": words["a30030"], "a30031": words["a30031"]})
        values = _map(LNG, partly, lost, 2).body["parameters"]
        self.assertEqual(values["lng_total_volume_m3"]["words"], WORDS_STALE)         # a30028/9 not refreshed
        everything = _delta({k: words[k] for k in ("a30028", "a30029", "a30030", "a30031")})
        values = _map(LNG, everything, lost, 2).body["parameters"]
        self.assertEqual(values["lng_total_volume_m3"]["words"], WORDS_IN_MESSAGE)

    def test_other_address_and_untyped_addr_are_not_mapped_and_not_a_loss(self):
        cache = _map(WATER, _full(WATER), RegisterCache()).cache
        for addr in (2, 0, "1", True, 1.0, None):
            with self.subTest(addr=addr):
                mapped = _map(WATER, _delta(_words(WATER), addr=addr), cache)
                self.assertEqual((mapped.error, mapped.field), ("register_address_not_mapped", "ADDR"))
                self.assertIs(mapped.cache, cache)
        no_addr = {k: v for k, v in _delta(_words(WATER)).items() if k != "ADDR"}
        self.assertEqual(_map(WATER, no_addr, cache).error, "register_address_not_mapped")
        self.assertIn("register_address_not_mapped", tram_tong_map.REJECTIONS_WITHOUT_LOSS)

    def test_invalid_register_word_rejects_the_frame_and_leaves_the_cache(self):
        cache = _map(WATER, _full(WATER), RegisterCache()).cache
        for bad in (70000, -1, True, "5", 1.5, None):
            with self.subTest(bad=bad):
                mapped = _map(WATER, _delta({"a3874": bad}), cache)
                self.assertEqual((mapped.error, mapped.field), ("invalid_register_word", "a3874"))
                self.assertIs(mapped.cache, cache)
        # an undocumented key may hold anything: it is only counted
        ok = _map(WATER, _delta({"a3874": 1, "a8": 99999, "a9": "x"}), cache)
        self.assertIsNone(ok.error)
        self.assertEqual(ok.body["ignored_key_count"], 2)

    def test_non_finite_float_is_reported_not_decoded(self):
        words = {**_words(WATER), "a3874": 0, "a3875": 0x7F80}     # CDAB: high word 0x7F80 = +inf
        body = _map(WATER, _full(WATER, words), RegisterCache()).body
        flow = body["parameters"]["water_flow_rate_m3h"]
        self.assertEqual((flow["value"], flow["issue"]), (None, "non_finite_float"))
        self.assertEqual(body["snapshot"]["status"], SNAPSHOT_INCOMPLETE)
        nan64 = {**_words(LNG), "a30028": 0x7FF8, "a30029": 0, "a30030": 0, "a30031": 0}
        total = _map(LNG, _full(LNG, nan64), RegisterCache()).body["parameters"]["lng_total_volume_m3"]
        self.assertEqual((total["value"], total["issue"]), (None, "non_finite_float"))

    def test_cache_state_round_trips_and_refuses_keys_of_other_stations(self):
        cache = _map(CNG, _full(CNG), RegisterCache(), 0).cache
        cache = _map(CNG, _delta({"a2013": 1}), cache, 5).cache
        body = json.loads(json.dumps(cache.to_state_body()))
        self.assertEqual(CNG.cache_from_state_body(body), cache)
        lost = mark_data_loss(cache, reason="arrival_gap", received_at=T0 + timedelta(seconds=6))
        self.assertEqual(CNG.cache_from_state_body(json.loads(json.dumps(lost.to_state_body()))), lost)
        with self.assertRaisesRegex(ValueError, "invalid word"):
            WATER.cache_from_state_body(body)                  # CNG-only keys
        with self.assertRaisesRegex(ValueError, "invalid word"):
            CNG.cache_from_state_body({"words": {"a0": 1}, "refreshed_since_reset": []})
        self.assertEqual(RegisterCache.from_state_body({"words": {"a0": 1}, "refreshed_since_reset": []}).words,
                         {"a0": 1})                             # electric default unchanged

    def test_station_definitions_are_checked(self):
        with self.assertRaisesRegex(ValueError, "needs 4 words"):
            water_gas_map.Param("x", "m3", ("a1", "a2"), water_gas_map.FLOAT64_ABCD)
        with self.assertRaisesRegex(ValueError, "go together"):
            water_gas_map.Param("x", "m3", ("a1", "a2"), water_gas_map.FLOAT32_ABCD, source_unit="Pa")


def _config() -> EngineConfig:
    return EngineConfig(timedelta(hours=1),
                        {StreamKey("gw1", "m1", Utility.ELECTRIC, "power", "instant"): StreamPlan("kW")})


def _raw(payload) -> bytes:
    return json.dumps(payload).encode("utf-8")


def _poll(ledger, config, records=10):
    return poll_decode_page(ledger, config, max_page_records=records,
                            max_page_payload_bytes=65536, max_total_body_bytes=1048576)


class DecodeWorkerWaterGasTests(unittest.TestCase):
    def test_each_topic_has_its_own_cache_that_survives_pages_and_restart(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            ledger = SQLiteLedger(path)
            config = _config()
            key = decode_worker_key(config)
            raw = [
                (WATER, _full(WATER)),
                (LNG, _full(LNG)),
                (CNG, _full(CNG)),
                (WATER, _delta({"a3874": _words(WATER)["a3874"]})),
                (LNG, _delta({"a30001": _words(LNG)["a30001"]})),
                (WATER, _delta({"a3874": 1}, addr=2)),
            ]
            ids = [ledger.append_raw(_raw(payload), topic=station.topic).identifier
                   for station, payload in raw]

            first = _poll(ledger, config, records=3)
            self.assertEqual((first.accepted, first.rejected), (3, 0))
            reopened = SQLiteLedger(path)
            second = _poll(reopened, config, records=10)
            self.assertEqual((second.accepted, second.rejected), (2, 1))

            bodies = [reopened.get_worker_l1(key, event_id) for event_id in ids]
            for item, (station, _) in zip(bodies[:3], raw[:3]):
                self.assertEqual(item.status, "accepted")
                self.assertEqual(item.body["source_id"], station.source_id)
                self.assertEqual(item.body["register_map_version"], water_gas_map.REGISTER_MAP_VERSION)
                self.assertEqual(item.body["snapshot"]["status"], SNAPSHOT_COMPLETE)
                self.assertIn("received_at", item.body)
            water_delta = bodies[3].body
            self.assertEqual(water_delta["snapshot"]["anchor_raw_event_id"], ids[0])
            self.assertEqual(water_delta["parameters"]["water_flow_rate_m3h"]["words"], WORDS_CARRIED)
            self.assertEqual(water_delta["parameters"]["water_flow_rate_m3h"]["value"], "12.5")
            self.assertEqual(bodies[4].body["snapshot"]["anchor_raw_event_id"], ids[1])
            self.assertEqual(bodies[5].status, "rejected")
            self.assertEqual((bodies[5].body["stage"], bodies[5].body["issues"],
                              bodies[5].body["register_map_version"]),
                             ("gateway_mapping",
                              [{"code": "register_address_not_mapped", "field": "ADDR"}],
                              water_gas_map.REGISTER_MAP_VERSION))
            for station in STATIONS:
                state = reopened.get_worker_state(key, station.cache_stream_key())
                self.assertEqual(state.state_version, water_gas_map.CACHE_STATE_VERSION)
                self.assertTrue(state.body["anchor_raw_event_id"])
                self.assertIsNone(state.body["suspected_loss"])           # ADDR 2 is no loss
            self.assertIsNone(reopened.get_worker_state(key, tram_tong_map.cache_stream_key()))
            self.assertEqual([reopened.get_raw(i).payload for i in ids], [_raw(p) for _, p in raw])

            quality = poll_quality_page(reopened, key, config, max_page_records=10,
                                        max_page_body_bytes=1048576, max_output_records=10,
                                        max_total_output_bytes=1048576)
            self.assertEqual((quality.accepted, quality.rejected, quality.register_frames_skipped),
                             (0, 1, 5))

    def test_saved_cache_of_another_version_or_station_is_refused_and_a_good_one_is_read(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            ledger = SQLiteLedger(path)
            config = _config()
            key = decode_worker_key(config)
            ledger.append_raw(_raw(_full(WATER)), topic=WATER.topic)
            self.assertEqual(_poll(ledger, config).accepted, 1)
            stream = WATER.cache_stream_key()

            def tamper(**columns):
                import sqlite3
                with sqlite3.connect(path) as conn:
                    for column, value in columns.items():
                        conn.execute(f"UPDATE worker_states SET {column} = ? "
                                     "WHERE worker_key = ? AND stream_key = ?", (value, key, stream))

            good = ledger.get_worker_state(key, stream)
            ids = [ledger.append_raw(_raw(_delta({"a3874": 1})), topic=WATER.topic).identifier]
            tamper(state_version="water-gas-register-cache-v0")
            with self.assertRaisesRegex(ValueError, "version differs"):
                _poll(ledger, config)
            tamper(state_version=tram_tong_map.CACHE_STATE_VERSION)          # the electric version
            with self.assertRaisesRegex(ValueError, "version differs"):
                _poll(ledger, config)
            tamper(state_version=good.state_version, body=json.dumps({**good.body, "words": {"a2013": 1}}))
            with self.assertRaisesRegex(ValueError, "invalid word"):          # a CNG key in a water cache
                _poll(ledger, config)
            tamper(body=json.dumps(good.body))                                # restored: read normally
            self.assertEqual(_poll(ledger, config).accepted, 1)
            self.assertEqual(ledger.get_worker_l1(key, ids[0]).status, "accepted")

    def test_an_unreadable_frame_marks_loss_on_its_own_station_only(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            config = _config()
            key = decode_worker_key(config)
            items = [
                (WATER, _raw(_full(WATER))),
                (LNG, _raw(_full(LNG))),
                (LNG, b'{"ADDR": 1, "a30000": 12'),                 # cut-off frame
                (LNG, _raw(_delta({"a30001": _words(LNG)["a30001"]}))),
                (WATER, _raw(_delta({"a3874": _words(WATER)["a3874"]}))),
            ]
            ids = [ledger.append_raw(payload, topic=station.topic).identifier for station, payload in items]
            while _poll(ledger, config, records=2) is not None:
                pass
            l1 = [ledger.get_worker_l1(key, event_id) for event_id in ids]
            self.assertEqual([i.status for i in l1],
                             ["accepted", "accepted", "rejected", "accepted", "accepted"])
            self.assertEqual(l1[2].body["stage"], "decode")
            lng_snapshot = l1[3].body["snapshot"]
            self.assertEqual(lng_snapshot["suspected_loss"]["reason"], "payload_not_json_object")
            self.assertEqual((lng_snapshot["status"], lng_snapshot["values_stale"]),
                             (SNAPSHOT_INCOMPLETE, 5))       # one low word refreshed: nothing else is
            water_snapshot = l1[4].body["snapshot"]
            self.assertEqual((water_snapshot["status"], water_snapshot["suspected_loss"]),
                             (SNAPSHOT_COMPLETE, None))

    def test_new_mapper_is_part_of_the_worker_identity(self):
        self.assertIn("water_gas_map.py", DECODER_SOURCE_FILES)
        self.assertEqual(DECODER_VERSION, "draft-l1-page-v6")


class L1AdapterTests(unittest.TestCase):
    """Mapped bodies stream through the shared cleaning stage like the electric ones."""

    CLEANING = CleaningConfig.from_mapping({
        "gap_seconds": 60.0, "pf_min_current_a": 1.0, "exclude_backlog": True,
        "phase_sum_tolerance": 0.01, "phase_sum_min_kw": 0.3, "counter_max_power_kw": 80.0,
        "frozen_metrics": [],
    })

    def test_bodies_clean_into_rows_with_provenance_driven_quality(self):
        metrics = ["water_flow_rate_m3h", "water_total_volume_m3"]
        cache = RegisterCache()
        bodies = []
        for seconds, payload in ((0, _full(WATER)), (1, _delta({"a3874": _words(WATER)["a3874"]}))):
            mapped = _map(WATER, payload, cache, seconds, event=f"e{seconds}")
            cache = mapped.cache
            bodies.append({**mapped.body, "received_at": (T0 + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")})
        cache = mark_data_loss(cache, reason="arrival_gap", received_at=T0 + timedelta(seconds=2))
        flow_only = {k: _words(WATER)[k] for k in ("a3874", "a3875")}
        mapped = _map(WATER, _delta(flow_only), cache, 3, event="e3")
        bodies.append({**mapped.body, "received_at": (T0 + timedelta(seconds=3)).isoformat().replace("+00:00", "Z")})

        stats = CleaningStats()
        rows = list(iter_clean_l1(bodies, metrics, self.CLEANING, stats))
        self.assertEqual(len(rows), 3)
        self.assertEqual([r.values["water_flow_rate_m3h"].observation.quality for r in rows],
                         ["valid", "valid", "valid"])
        self.assertEqual(rows[0].values["water_flow_rate_m3h"].observation.value, 12.5)
        self.assertEqual([r.values["water_total_volume_m3"].observation.quality for r in rows],
                         ["valid", "valid", "estimated"])      # volume high word not refreshed after the loss


if __name__ == "__main__":
    unittest.main()

"""Main electric station (ADDR=1): documented keys only, full-frame snapshots."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.contract import Utility
from ems_ai.decode_worker import decode_worker_key, poll_decode_page
from ems_ai.engine import EngineConfig, StreamKey, StreamPlan
from ems_ai.quality_worker import poll_quality_page
from ems_ai.storage import SQLiteLedger
from ems_ai import tram_tong_map
from ems_ai.tram_tong_map import (
    DOCUMENTED_KEYS, GATEWAY_STATUS_FRAME, GATEWAY_STATUS_KEYS, REGISTERS,
    SNAPSHOT_COMPLETE, SNAPSHOT_INCOMPLETE, SNAPSHOT_NO_FULL_FRAME, WORDS_CARRIED,
    WORDS_IN_MESSAGE, WORDS_MISSING, WORDS_STALE, RegisterCache, float32_text,
    map_frame, mark_data_loss, mark_rejected_frame,
)


TOPIC = tram_tong_map.TOPIC
T0 = datetime(2026, 10, 25, 14, 30, tzinfo=timezone.utc)

# Raw words and decoded sample values copied from the register map document.
DOC_SAMPLES = {
    "voltage_phase_a_v": (0, 17245, 36700, "221.56"),
    "voltage_phase_b_v": (2, 17264, 62915, "240.96"),
    "current_phase_a_a": (16, 16574, 47186, "5.96"),
    "active_power_phase_b_kw": (26, 48560, 32087, "-0.09"),
    "total_power_factor": (54, 16248, 54526, "0.97"),
    "frequency_hz": (56, 16968, 12059, "50.05"),
    "thd_voltage_phase_a_percent": (144, 16524, 52429, "4.40"),
    "thd_current_phase_a_percent": (156, 17095, 52429, "99.90"),
}

# Frame pasted by the user as a "full frame": no isTotal, 55 of 70 documented keys.
USER_FRAME = {
    "type": "3", "ADDR": "1", "sign": "J", "a0": 17245, "a1": 36700, "a2": 17264,
    "a3": 62915, "a4": 17246, "a5": 3277, "a6": 17252, "a7": 12452, "a8": 17350,
    "a9": 4915, "a10": 17349, "a11": 52756, "a12": 17348, "a13": 20644,
    "a14": 17349, "a15": 25887, "a16": 16574, "a17": 47186, "a18": 16377,
    "a19": 22544, "a20": 16605, "a21": 24642, "a22": 16542, "a23": 9437,
    "a24": 15785, "a25": 38057, "a26": 48560, "a27": 32087, "a28": 16313,
    "a29": 39216, "a36": 16296, "a37": 45291, "a38": 48876, "a39": 15909,
    "a40": 48897, "a41": 55537, "a42": 16313, "a43": 10918, "a44": 16468,
    "a45": 56748, "a46": 16050, "a47": 54183, "a48": 15744, "a49": 26844,
    "a50": 48699, "a51": 59245, "a52": 16241, "a53": 41838, "a54": 16248,
    "a55": 54526, "a56": 16968, "a57": 12059, "a59": 63078, "a61": 46694,
    "a63": 32768, "a144": 16524, "a145": 52429, "a146": 16505, "a147": 39322,
    "a148": 16547, "a149": 13107, "a150": 16435, "a151": 13107, "a152": 16416,
    "a153": 0, "a154": 16428, "a155": 52429, "a156": 17095, "a157": 52429,
    "a158": 16921, "a159": 13107, "a160": 16821, "a161": 39322,
}


# Shape of the gateway status frame seen after reconnects; values are synthetic.
STATUS_FRAME = {key: f"synthetic-{key}" for key in sorted(GATEWAY_STATUS_KEYS)}


def _all_words(base: int = 16000) -> dict[str, int]:
    return {key: base for key in DOCUMENTED_KEYS}


def _full(words: dict[str, int], **extra) -> dict:
    return {"type": "3", "ADDR": "1", "sign": "J", "isTotal": 1, **words, **extra}


def _delta(words: dict[str, int], **extra) -> dict:
    return {"type": "3", "ADDR": "1", "sign": "J", **words, **extra}


def _map(payload, cache, at, event="e"):
    return map_frame(payload, cache, raw_event_id=event, received_at=at)


def _config() -> EngineConfig:
    return EngineConfig(
        timedelta(hours=1),
        {StreamKey("gw1", "m1", Utility.ELECTRIC, "power", "instant"):
         StreamPlan("kW")},
    )


def _raw(payload: dict, trailing_comma: bool = False) -> bytes:
    text = json.dumps(payload)
    if trailing_comma:
        text = text[:-1] + ",}"
    return text.encode("utf-8")


def _poll(ledger: SQLiteLedger, config: EngineConfig, records: int = 10):
    return poll_decode_page(ledger, config, max_page_records=records,
                            max_page_payload_bytes=65536,
                            max_total_body_bytes=1048576)


class RegisterMapTests(unittest.TestCase):
    def test_map_covers_only_documented_measurement_keys(self):
        self.assertEqual(len(REGISTERS), 35)
        self.assertEqual(len(DOCUMENTED_KEYS), 70)
        for undocumented in ("a6", "a15", "a60", "a63", "a150", "a155",
                             "2", "41", "isTotal", "type", "sign"):
            self.assertNotIn(undocumented, DOCUMENTED_KEYS)

    def test_document_sample_words_decode_to_documented_values(self):
        for name, (offset, high, low, expected) in DOC_SAMPLES.items():
            with self.subTest(name=name):
                text = float32_text(high, low)
                self.assertAlmostEqual(float(text), float(expected), places=2)
                mapped = _map({"ADDR": "1", f"a{offset}": high,
                               f"a{offset + 1}": low}, RegisterCache(), T0)
                entry = mapped.body["parameters"][name]
                self.assertEqual(entry["value"], text)
                self.assertEqual(entry["words"], WORDS_IN_MESSAGE)

    def test_user_frame_without_marker_is_a_delta_with_eight_values_missing(self):
        mapped = _map(USER_FRAME, RegisterCache(), T0)
        body = mapped.body
        self.assertEqual(body["frame_type"], "delta")
        self.assertEqual(body["documented_words_in_message"], 55)
        self.assertEqual(body["ignored_key_count"], 20)
        snap = body["snapshot"]
        self.assertEqual(snap["status"], SNAPSHOT_NO_FULL_FRAME)
        self.assertEqual((snap["values_in_message"], snap["values_missing"]), (27, 8))
        self.assertEqual(body["parameters"]["active_energy_import_kwh"]["words"],
                         WORDS_MISSING)

    def test_full_frame_anchors_and_deltas_keep_snapshot_complete(self):
        full = _map(_full(_all_words()), RegisterCache(), T0, "full-1")
        snap = full.body["snapshot"]
        self.assertEqual(full.body["frame_type"], "full")
        self.assertEqual((snap["status"], snap["values_in_message"]),
                         (SNAPSHOT_COMPLETE, 35))
        self.assertEqual(snap["anchor_raw_event_id"], "full-1")
        self.assertNotIn("isTotal", json.dumps(full.body["parameters"]))

        delta = _map(_delta({"a1": 36700}), full.cache, T0 + timedelta(seconds=3), "d1")
        snap = delta.body["snapshot"]
        self.assertEqual(snap["status"], SNAPSHOT_COMPLETE)
        self.assertIsNone(snap["suspected_loss"])
        self.assertEqual((snap["values_in_message"], snap["values_carried"]), (0, 35))
        self.assertEqual(snap["anchor_raw_event_id"], "full-1")
        self.assertEqual(snap["anchor_age_seconds"], 3.0)
        self.assertEqual(snap["seconds_since_previous_frame"], 3.0)
        self.assertEqual(delta.body["parameters"]["voltage_phase_a_v"]["value"],
                         float32_text(16000, 36700))

    def test_full_frame_missing_keys_marks_old_words_stale_until_refreshed(self):
        before = _map(_delta(_all_words()), RegisterCache(), T0)
        self.assertEqual(before.body["snapshot"]["status"], SNAPSHOT_NO_FULL_FRAME)
        partial = {k: v for k, v in _all_words(16100).items() if k not in ("a58", "a59")}
        full = _map(_full(partial), before.cache, T0 + timedelta(minutes=1))
        snap = full.body["snapshot"]
        self.assertEqual((snap["status"], snap["values_stale"]), (SNAPSHOT_INCOMPLETE, 1))
        entry = full.body["parameters"]["active_energy_import_kwh"]
        self.assertEqual(entry["words"], WORDS_STALE)
        self.assertEqual(entry["value"], float32_text(16000, 16000))
        half = _map(_delta({"a59": 5}), full.cache, T0 + timedelta(minutes=2))
        self.assertEqual(half.body["parameters"]["active_energy_import_kwh"]["words"],
                         WORDS_STALE)
        fixed = _map(_delta({"a58": 17545}), half.cache, T0 + timedelta(minutes=3))
        self.assertEqual(fixed.body["parameters"]["active_energy_import_kwh"]["words"],
                         WORDS_CARRIED)
        self.assertEqual(fixed.body["snapshot"]["status"], SNAPSHOT_COMPLETE)

    def test_overdue_after_confirmed_interval_and_restart_reanchors(self):
        full = _map(_full(_all_words()), RegisterCache(), T0, "full-1")
        on_time = _map(_delta({"a1": 1}), full.cache, T0 + timedelta(minutes=30))
        self.assertFalse(on_time.body["snapshot"]["full_frame_overdue"])
        late = _map(_delta({"a1": 2}), on_time.cache,
                    T0 + timedelta(minutes=30, seconds=1))
        self.assertTrue(late.body["snapshot"]["full_frame_overdue"])
        again = _map(_full(_all_words(16200)), late.cache,
                     T0 + timedelta(minutes=31), "full-2")
        snap = again.body["snapshot"]
        self.assertEqual((snap["anchor_raw_event_id"], snap["anchor_age_seconds"],
                          snap["full_frame_overdue"]), ("full-2", 0.0, False))

    def test_gateway_status_frame_marks_held_words_stale_until_full_frame(self):
        full = _map(_full(_all_words()), RegisterCache(), T0, "full-1")
        lost_at = T0 + timedelta(minutes=5)
        status = _map(STATUS_FRAME, full.cache, lost_at, "status-1")
        self.assertEqual((status.error, status.field, status.body),
                         (GATEWAY_STATUS_FRAME, None, None))
        self.assertEqual(status.cache.words, full.cache.words)
        self.assertEqual(status.cache.anchor_raw_event_id, "full-1")
        self.assertEqual(status.cache.previous_received_at, T0)

        after = _map(_delta({"a0": 17245, "a1": 36700}), status.cache,
                     lost_at + timedelta(seconds=2))
        snap = after.body["snapshot"]
        self.assertEqual(snap["suspected_loss"], {"reason": GATEWAY_STATUS_FRAME,
                                                  "received_at": "2026-10-25T14:35:00Z"})
        self.assertEqual((snap["status"], snap["values_in_message"], snap["values_stale"]),
                         (SNAPSHOT_INCOMPLETE, 1, 34))
        self.assertEqual(snap["seconds_since_previous_frame"], 302.0)
        params = after.body["parameters"]
        self.assertEqual(params["voltage_phase_a_v"]["words"], WORDS_IN_MESSAGE)
        self.assertEqual(params["voltage_phase_b_v"]["words"], WORDS_STALE)
        self.assertEqual(params["voltage_phase_b_v"]["value"], float32_text(16000, 16000))

        # A word sent after the loss is current again; its pair stays stale until both are.
        later = _map(_delta({"a2": 17264}), after.cache, lost_at + timedelta(seconds=4))
        params = later.body["parameters"]
        self.assertEqual(params["voltage_phase_a_v"]["words"], WORDS_CARRIED)
        self.assertEqual(params["voltage_phase_b_v"]["words"], WORDS_STALE)

        again = _map(_full(_all_words(16100)), later.cache,
                     lost_at + timedelta(minutes=1), "full-2")
        snap = again.body["snapshot"]
        self.assertEqual((snap["status"], snap["suspected_loss"], snap["anchor_raw_event_id"]),
                         (SNAPSHOT_COMPLETE, None, "full-2"))

    def test_gateway_status_frame_needs_every_status_key_and_no_addr(self):
        cache = _map(_full(_all_words()), RegisterCache(), T0).cache
        at = T0 + timedelta(seconds=1)
        missing = _map({k: v for k, v in STATUS_FRAME.items() if k != "TAC"}, cache, at)
        self.assertEqual((missing.error, missing.field), ("register_address_not_mapped", "ADDR"))
        self.assertIs(missing.cache, cache)
        extra = _map({**STATUS_FRAME, "NEW_FIELD": "x"}, cache, at)
        self.assertEqual((extra.error, extra.cache.loss_reason),
                         (GATEWAY_STATUS_FRAME, GATEWAY_STATUS_FRAME))
        with_addr = _map({**STATUS_FRAME, "ADDR": "1"}, cache, at)
        self.assertIsNone(with_addr.error)
        self.assertEqual(with_addr.body["ignored_key_count"], len(GATEWAY_STATUS_KEYS))

    def test_caller_marked_loss_before_and_after_first_full_frame(self):
        early = _map(_delta({"a0": 1, "a1": 2}),
                     mark_data_loss(RegisterCache(), reason="backlog_edge", received_at=T0), T0)
        snap = early.body["snapshot"]
        self.assertEqual((snap["status"], snap["suspected_loss"]["reason"]),
                         (SNAPSHOT_NO_FULL_FRAME, "backlog_edge"))
        full = _map(_full(_all_words()), early.cache, T0 + timedelta(minutes=1))
        self.assertIsNone(full.body["snapshot"]["suspected_loss"])

        at = T0 + timedelta(minutes=2)
        marked = mark_data_loss(full.cache, reason="arrival_gap", received_at=at)
        snap = _map(_delta({"a0": 3, "a1": 4}), marked, at).body["snapshot"]
        self.assertEqual(snap["suspected_loss"], {"reason": "arrival_gap",
                                                  "received_at": "2026-10-25T14:32:00Z"})
        self.assertEqual((snap["status"], snap["values_stale"]), (SNAPSHOT_INCOMPLETE, 34))
        for reason in ("", None):
            with self.subTest(reason=reason), self.assertRaises(ValueError):
                mark_data_loss(full.cache, reason=reason, received_at=at)
        with self.assertRaises(ValueError):
            mark_data_loss(full.cache, reason="arrival_gap", received_at=datetime(2026, 10, 25))

    def test_rejections_leave_cache_unchanged(self):
        cache = _map(_full(_all_words()), RegisterCache(), T0).cache
        for payload, code, field in (
            ({"ADDR": "0", "a1": 1}, "register_address_not_mapped", "ADDR"),
            ({"ADDR": 1, "a1": 1}, "register_address_not_mapped", "ADDR"),
            ({"a1": 1}, "register_address_not_mapped", "ADDR"),
            ({"ADDR": "1", "isTotal": True}, "invalid_full_frame_marker", "isTotal"),
            ({"ADDR": "1", "isTotal": 0}, "invalid_full_frame_marker", "isTotal"),
            ({"ADDR": "1", "isTotal": "1"}, "invalid_full_frame_marker", "isTotal"),
            ({"ADDR": "1", "a1": 70000}, "invalid_register_word", "a1"),
            ({"ADDR": "1", "a1": True}, "invalid_register_word", "a1"),
            ({"ADDR": "1", "a1": 1.5}, "invalid_register_word", "a1"),
        ):
            with self.subTest(payload=payload):
                mapped = _map(payload, cache, T0 + timedelta(seconds=1))
                self.assertEqual((mapped.error, mapped.field), (code, field))
                self.assertIs(mapped.cache, cache)
                self.assertIsNone(mapped.body)

    def test_rejected_frame_is_loss_unless_addressed_to_another_meter(self):
        cache = _map(_full(_all_words()), RegisterCache(), T0).cache
        at = T0 + timedelta(seconds=1)
        for code in ("payload_not_utf8", "payload_not_json_object",
                     "payload_duplicate_json_key", "payload_excessive_nesting",
                     "invalid_full_frame_marker", "invalid_register_word",
                     GATEWAY_STATUS_FRAME):
            with self.subTest(code=code):
                marked = mark_rejected_frame(cache, code=code, received_at=at)
                self.assertEqual((marked.loss_reason, marked.loss_received_at, marked.refreshed),
                                 (code, at, frozenset()))
                self.assertEqual((marked.words, marked.anchor_raw_event_id),
                                 (cache.words, cache.anchor_raw_event_id))
        self.assertIs(mark_rejected_frame(cache, code="register_address_not_mapped",
                                          received_at=at), cache)
        status = _map(STATUS_FRAME, cache, at)
        self.assertEqual(mark_rejected_frame(status.cache, code=GATEWAY_STATUS_FRAME,
                                             received_at=at), status.cache)

    def test_non_finite_float_is_flagged_and_snapshot_incomplete(self):
        words = _all_words()
        words.update({"a0": 0x7FC0, "a1": 0})
        mapped = _map(_full(words), RegisterCache(), T0)
        entry = mapped.body["parameters"]["voltage_phase_a_v"]
        self.assertEqual((entry["value"], entry["issue"]), (None, "non_finite_float"))
        self.assertEqual(mapped.body["snapshot"]["status"], SNAPSHOT_INCOMPLETE)

    def test_cache_state_round_trips(self):
        cache = _map(_delta({"a1": 2}), _map(_full(_all_words()), RegisterCache(), T0).cache,
                     T0 + timedelta(seconds=5)).cache
        restored = RegisterCache.from_state_body(json.loads(json.dumps(cache.to_state_body())))
        self.assertEqual(restored, cache)
        lost = mark_data_loss(cache, reason=GATEWAY_STATUS_FRAME,
                              received_at=T0 + timedelta(seconds=6))
        body = json.loads(json.dumps(lost.to_state_body()))
        self.assertEqual(RegisterCache.from_state_body(body), lost)
        with self.assertRaisesRegex(ValueError, "invalid word"):
            RegisterCache.from_state_body({"words": {"a6": 1}, "refreshed_since_reset": []})
        for marker in ({"reason": "x"}, {"reason": "", "received_at": "2026-10-25T14:30:06Z"},
                       {"reason": "x", "received_at": None}, "arrival_gap"):
            with self.subTest(marker=marker), self.assertRaisesRegex(ValueError, "loss marker"):
                RegisterCache.from_state_body({**body, "suspected_loss": marker})


class DecodeWorkerTramTongTests(unittest.TestCase):
    def test_snapshot_cache_persists_across_pages_and_restart(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            ledger = SQLiteLedger(path)
            config = _config()
            key = decode_worker_key(config)
            raw = [
                _raw(_full(_all_words()), trailing_comma=True),
                _raw(_delta({"a1": 36700}, a6=9)),
                _raw({"ADDR": "2", "a1": 36700}),
            ]
            ids = [ledger.append_raw(item, topic=TOPIC).identifier for item in raw]

            first = _poll(ledger, config, records=1)
            self.assertEqual((first.accepted, first.rejected), (1, 0))
            body = ledger.get_worker_l1(key, ids[0]).body
            self.assertEqual(body["normalization"], "trailing_commas_removed")
            self.assertEqual(body["snapshot"]["status"], SNAPSHOT_COMPLETE)
            self.assertIsNone(body["observed_at"])
            self.assertIn("received_at", body)

            reopened = SQLiteLedger(path)
            second = _poll(reopened, config, records=2)
            self.assertEqual((second.accepted, second.rejected), (1, 1))
            delta = reopened.get_worker_l1(key, ids[1]).body
            self.assertEqual(delta["snapshot"]["status"], SNAPSHOT_COMPLETE)
            self.assertEqual(delta["snapshot"]["anchor_raw_event_id"], ids[0])
            self.assertEqual(delta["parameters"]["voltage_phase_a_v"]["value"],
                             float32_text(16000, 36700))
            self.assertEqual(delta["ignored_key_count"], 3)
            rejected = reopened.get_worker_l1(key, ids[2])
            self.assertEqual(rejected.status, "rejected")
            self.assertEqual(rejected.body["issues"][0]["code"],
                             "register_address_not_mapped")
            state = reopened.get_worker_state(key, tram_tong_map.cache_stream_key())
            self.assertEqual(state.body["anchor_raw_event_id"], ids[0])
            self.assertEqual(state.body["words"]["a1"], 36700)
            self.assertEqual([reopened.get_raw(i).payload for i in ids], raw)

            quality = poll_quality_page(
                reopened, key, config, max_page_records=10,
                max_page_body_bytes=1048576, max_output_records=10,
                max_total_output_bytes=1048576,
            )
            self.assertEqual((quality.accepted, quality.rejected,
                              quality.register_frames_skipped), (0, 1, 2))

    def test_gateway_status_frame_is_rejected_and_loss_survives_restart(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            ledger = SQLiteLedger(path)
            config = _config()
            key = decode_worker_key(config)
            raw = [
                _raw(_full(_all_words()), trailing_comma=True),
                _raw(STATUS_FRAME, trailing_comma=True),
                _raw(_delta({"a0": 17245, "a1": 36700}), trailing_comma=True),
            ]
            ids = [ledger.append_raw(item, topic=TOPIC).identifier for item in raw]

            first = _poll(ledger, config, records=2)
            self.assertEqual((first.accepted, first.rejected), (1, 1))
            status = ledger.get_worker_l1(key, ids[1])
            self.assertEqual(status.status, "rejected")
            self.assertEqual((status.body["stage"], status.body["issues"],
                              status.body["normalization"]),
                             ("gateway_mapping",
                              [{"code": GATEWAY_STATUS_FRAME, "field": None}],
                              "trailing_commas_removed"))
            state = ledger.get_worker_state(key, tram_tong_map.cache_stream_key())
            self.assertEqual(state.body["suspected_loss"]["reason"], GATEWAY_STATUS_FRAME)
            self.assertEqual(state.body["refreshed_since_reset"], [])

            reopened = SQLiteLedger(path)
            second = _poll(reopened, config, records=1)
            self.assertEqual((second.accepted, second.rejected), (1, 0))
            body = reopened.get_worker_l1(key, ids[2]).body
            self.assertEqual(body["register_map_version"], tram_tong_map.REGISTER_MAP_VERSION)
            snap = body["snapshot"]
            self.assertEqual(snap["suspected_loss"]["reason"], GATEWAY_STATUS_FRAME)
            self.assertEqual((snap["status"], snap["values_stale"]), (SNAPSHOT_INCOMPLETE, 34))

    def test_rejected_station_frames_mark_loss_unless_addressed_to_another_meter(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            path = Path(directory) / "ledger.sqlite"
            ledger = SQLiteLedger(path)
            config = _config()
            key = decode_worker_key(config)
            raw = [
                _raw(_full(_all_words()), trailing_comma=True),
                b'{"type": "3", "ADDR": "1", "sign": "J", "a0": 172',  # cut-off frame
                _raw(_delta({"a0": 17245, "a1": 36700}), trailing_comma=True),
                _raw(_full(_all_words()), trailing_comma=True),
                _raw({"type": "3", "ADDR": "2", "sign": "J", "a1": 7}),
                _raw(_delta({"a1": 36701})),
                _raw(_delta({"a0": 70000})),
                _raw(_delta({"a1": 36702})),
            ]
            ids = [ledger.append_raw(item, topic=TOPIC).identifier for item in raw]

            first = _poll(ledger, config, records=2)
            self.assertEqual((first.accepted, first.rejected), (1, 1))
            cut = ledger.get_worker_l1(key, ids[1])
            self.assertEqual((cut.status, cut.body["stage"], cut.body["issues"]),
                             ("rejected", "decode",
                              [{"code": "payload_not_json_object", "field": None}]))
            cut_at = tram_tong_map._utc_text(ledger.get_raw(ids[1]).received_at)
            loss = {"reason": "payload_not_json_object", "received_at": cut_at}
            state = ledger.get_worker_state(key, tram_tong_map.cache_stream_key())
            self.assertEqual(state.body["suspected_loss"], loss)

            reopened = SQLiteLedger(path)
            while _poll(reopened, config, records=2) is not None:
                pass
            l1 = [reopened.get_worker_l1(key, event_id) for event_id in ids]
            self.assertEqual([item.status for item in l1],
                             ["accepted", "rejected", "accepted", "accepted",
                              "rejected", "accepted", "rejected", "accepted"])
            snap = l1[2].body["snapshot"]
            self.assertEqual(snap["suspected_loss"], loss)
            self.assertEqual((snap["status"], snap["values_stale"]), (SNAPSHOT_INCOMPLETE, 34))
            self.assertEqual(l1[4].body["issues"][0]["code"], "register_address_not_mapped")
            snap = l1[5].body["snapshot"]
            self.assertEqual((snap["status"], snap["suspected_loss"]), (SNAPSHOT_COMPLETE, None))
            self.assertEqual(l1[6].body["issues"][0]["code"], "invalid_register_word")
            snap = l1[7].body["snapshot"]
            self.assertEqual((snap["status"], snap["suspected_loss"]["reason"]),
                             (SNAPSHOT_INCOMPLETE, "invalid_register_word"))
            self.assertEqual([reopened.get_raw(event_id).payload for event_id in ids], raw)

    def test_other_topics_keep_draft_contract_path(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            ledger = SQLiteLedger(Path(directory) / "ledger.sqlite")
            config = _config()
            key = decode_worker_key(config)
            event = ledger.append_raw(_raw(_full(_all_words())),
                                      topic="iwoclouddat/DAT/INVT_COMMON_0000/x/r").identifier
            result = _poll(ledger, config)
            self.assertEqual(result.accepted, 0)
            self.assertEqual(ledger.get_worker_l1(key, event).body["stage"],
                             "schema_validation")
            self.assertIsNone(ledger.get_worker_state(key, tram_tong_map.cache_stream_key()))


if __name__ == "__main__":
    unittest.main()

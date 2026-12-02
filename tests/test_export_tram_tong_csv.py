"""Main-station CSV export: delivery and trust columns."""

from contextlib import redirect_stderr, redirect_stdout
import csv
from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from ems_ai.storage import SQLiteLedger  # noqa: E402
from ems_ai import tram_tong_map  # noqa: E402
from export_tram_tong_csv import export_tram_tong, main  # noqa: E402


T0 = datetime(2026, 10, 28, 9, 0, tzinfo=timezone.utc)
WORDS = {key: 16000 for key in tram_tong_map.DOCUMENTED_KEYS}
STATUS = {key: "synthetic" for key in tram_tong_map.GATEWAY_STATUS_KEYS}
LIMITS = {"max_records": 1000, "max_total_payload_bytes": 10 ** 6}
# Between the live windows of _timeline (at most 6 records) and its replayed queue (40).
WINDOW_MESSAGES = 20
CUT_OFF = '{"type": "3", "ADDR": "1", "sign": "J", "a0": 172'


def _with_trailing_comma(body: dict) -> str:
    return json.dumps(body)[:-1] + ",}"


def _frame(words: dict, full: bool = False) -> str:
    marker = {"isTotal": 1} if full else {}
    return _with_trailing_comma({"type": "3", "ADDR": "1", "sign": "J", **marker, **words})


def _timeline() -> list[tuple[float, str, str]]:
    """Queue replay at start, then live every 2 s with a gap and a reconnect."""
    topic = tram_tong_map.TOPIC
    events = [(0.0, topic, _frame({"a1": 1})), (0.01, topic, _frame(WORDS, full=True))]
    events += [(0.02 + i / 100, topic, _frame({"a1": 100 + i})) for i in range(38)]
    for second in range(20, 242, 2):
        if 100 <= second < 160:
            continue  # 62 s without messages
        if second == 200:
            payload = _with_trailing_comma(STATUS)
        elif second in (40, 180, 220):
            payload = _frame(WORDS, full=True)
        else:
            payload = _frame({"a1": second})
        events.append((float(second), topic, payload))
    events.append((50.5, "iwoclouddat/DAT/DAT_COMMON_0000/PUMP001/r",
                   json.dumps({"ADDR": 1, "a2610": 1})))
    return sorted(events)


def _append(path: Path, events: list[tuple[float, str, str]]) -> None:
    ledger = SQLiteLedger(path)
    for offset, topic, payload in events:
        stamp = (T0 + timedelta(seconds=offset)).isoformat()
        with patch.object(SQLiteLedger, "_now", return_value=stamp):
            ledger.append_raw(payload, topic=topic)


def _ledger(directory: str, events: list[tuple[float, str, str]] | None = None) -> Path:
    path = Path(directory) / "l0.sqlite"
    _append(path, _timeline() if events is None else events)
    return path


def _read(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def _offset(row: dict[str, str]) -> float:
    at = datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00"))
    return round((at - T0).total_seconds(), 2)


def _runs(rows: list[dict[str, str]]) -> list[tuple[str, str, int, float]]:
    """(delivery, trust, row count, first offset) for consecutive equal rows."""
    runs: list[list] = []
    for row in rows:
        if runs and runs[-1][:2] == [row["delivery"], row["trust"]]:
            runs[-1][2] += 1
        else:
            runs.append([row["delivery"], row["trust"], 1, _offset(row)])
    return [tuple(run) for run in runs]


class ExportTramTongTests(unittest.TestCase):
    def test_marks_backlog_gap_and_gateway_reconnect_until_next_full_frame(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            db = _ledger(directory)
            output = Path(directory) / "tram-tong.csv"
            counts = export_tram_tong(db, output, rows="anchored", gap_seconds=30,
                                      backlog_window_messages=WINDOW_MESSAGES, **LIMITS)
            self.assertEqual(counts, {
                "l0_records": 122, "station_frames": 121, "rejected": 0,
                "gateway_status_frames": 1, "loss_backlog_edge": 1, "loss_arrival_gap": 1,
                "loss_rejected_frame": 0, "skipped_before_full_frame": 1,
                "rows_written": 119, "full_frames": 4,
                "backlog_suspected": 39, "trust_ok": 90, "trust_after_gap": 29,
                "trust_no_full_frame_yet": 0,
            })
            rows = _read(output)
            self.assertEqual(list(rows[0])[:5], ["timestamp", "delivery", "trust",
                                                 "frame_type", "seconds_since_full_frame"])
            self.assertEqual(len(rows[0]), 5 + len(tram_tong_map.REGISTERS))
            self.assertEqual(_runs(rows), [
                ("backlog_suspected", "ok", 39, 0.01),
                ("live", "after_gap", 10, 20.0),   # leaving the replayed queue
                ("live", "ok", 30, 40.0),          # full frame
                ("live", "after_gap", 10, 160.0),  # 62 s gap > 30 s
                ("live", "ok", 10, 180.0),
                ("live", "after_gap", 9, 202.0),   # gateway status frame at 200 s
                ("live", "ok", 11, 220.0),
            ])
            first = rows[0]
            self.assertEqual((first["frame_type"], first["seconds_since_full_frame"]),
                             ("full", "0.0"))
            self.assertEqual(first["voltage_phase_a_v"], tram_tong_map.float32_text(16000, 16000))

    def test_all_rows_and_gap_threshold(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            db = _ledger(directory)
            output = Path(directory) / "tram-tong.csv"
            counts = export_tram_tong(db, output, rows="all", gap_seconds=30,
                                      backlog_window_messages=WINDOW_MESSAGES, **LIMITS)
            self.assertEqual((counts["rows_written"], counts["trust_no_full_frame_yet"],
                              counts["skipped_before_full_frame"]), (120, 1, 0))
            first = _read(output)[0]
            self.assertEqual((first["delivery"], first["trust"], first["frame_type"],
                              first["seconds_since_full_frame"], first["voltage_phase_a_v"]),
                             ("backlog_suspected", "no_full_frame_yet", "delta", "", ""))

            counts = export_tram_tong(db, output, rows="anchored", gap_seconds=100,
                                      backlog_window_messages=WINDOW_MESSAGES, **LIMITS)
            self.assertEqual((counts["loss_arrival_gap"], counts["trust_after_gap"]), (0, 19))

    def test_backlog_rule_compares_window_count_with_declared_threshold(self):
        topic = tram_tong_map.TOPIC
        events = [(0.0, topic, _frame(WORDS, full=True))]
        events += [(float(second), topic, _frame({"a1": second})) for second in range(2, 60, 2)]
        events += [(60 + i / 20, topic, _frame({"a1": 200 + i})) for i in range(13)]
        events += [(float(second), topic,
                    _frame(WORDS, full=True) if second == 80 else _frame({"a1": second}))
                   for second in range(70, 100, 2)]
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            db = _ledger(directory, events)
            output = Path(directory) / "tram-tong.csv"

            def export(window_messages: int) -> list[dict[str, str]]:
                export_tram_tong(db, output, rows="all", gap_seconds=30,
                                 backlog_window_messages=window_messages, **LIMITS)
                return _read(output)

            # The 60-70 s window holds 13 records: not more than 13, more than 12.
            self.assertEqual(_runs(export(13)), [("live", "ok", 58, 0.0)])
            burst = export(12)
            self.assertEqual(_runs(burst), [
                ("live", "ok", 30, 0.0),
                ("backlog_suspected", "after_gap", 13, 60.0),
                ("live", "after_gap", 5, 70.0),
                ("live", "ok", 10, 80.0),
            ])
            # A sparse tail lowers the typical window count; earlier rows must not change.
            _append(db, [(float(second), topic, _frame({"a1": second}))
                         for second in range(110, 510, 10)])
            grown = export(12)
            self.assertEqual(len(grown), len(burst) + 40)
            self.assertEqual(grown[:len(burst)], burst)

    def test_rejected_station_frames_mark_loss_unless_addressed_to_another_meter(self):
        topic = tram_tong_map.TOPIC
        special = {
            0: _frame(WORDS, full=True), 20: _frame(WORDS, full=True),
            40: _frame(WORDS, full=True),
            10: CUT_OFF,                                       # payload_not_json_object
            26: _with_trailing_comma({"type": "3", "ADDR": "2", "sign": "J", "a1": 7}),
            32: _frame({"a0": 70000}),                         # invalid_register_word
        }
        events = [(float(second), topic, special.get(second, _frame({"a1": second})))
                  for second in range(0, 44, 2)]
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            db = _ledger(directory, events)
            output = Path(directory) / "tram-tong.csv"
            counts = export_tram_tong(db, output, rows="anchored", gap_seconds=30,
                                      backlog_window_messages=WINDOW_MESSAGES, **LIMITS)
            self.assertEqual(_runs(_read(output)), [
                ("live", "ok", 5, 0.0),
                ("live", "after_gap", 4, 12.0),   # cut-off frame at 10 s
                ("live", "ok", 5, 20.0),          # ADDR "2" at 26 s is not a loss
                ("live", "after_gap", 3, 34.0),   # invalid word at 32 s
                ("live", "ok", 2, 40.0),
            ])
            self.assertEqual(counts, {
                "l0_records": 22, "station_frames": 22, "rejected": 3,
                "gateway_status_frames": 0, "loss_backlog_edge": 0, "loss_arrival_gap": 0,
                "loss_rejected_frame": 2, "skipped_before_full_frame": 0,
                "rows_written": 19, "full_frames": 3, "backlog_suspected": 0,
                "trust_ok": 12, "trust_after_gap": 7, "trust_no_full_frame_yet": 0,
            })

    def test_cli_requires_backlog_window_messages(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            db = _ledger(directory)
            output = Path(directory) / "tram-tong.csv"
            argv = ["export_tram_tong_csv.py", "--db", str(db), "--output", str(output),
                    "--rows", "all", "--gap-seconds", "30", "--max-records", "1000",
                    "--max-total-payload-bytes", "1000000"]
            with patch.object(sys, "argv", argv), redirect_stderr(io.StringIO()) as error, \
                    self.assertRaises(SystemExit) as stopped:
                main()
            self.assertEqual(stopped.exception.code, 2)
            self.assertIn("--backlog-window-messages", error.getvalue())
            self.assertFalse(output.exists())
            with patch.object(sys, "argv", [*argv, "--backlog-window-messages", "20"]), \
                    redirect_stdout(io.StringIO()) as printed:
                self.assertEqual(main(), 0)
            self.assertIn(" backlog_suspected=40 ", printed.getvalue())

    def test_rejects_invalid_gap_backlog_threshold_and_row_mode(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            db = _ledger(directory)
            output = Path(directory) / "tram-tong.csv"
            for gap in (0, -1, float("inf"), float("nan"), True, "30"):
                with self.subTest(gap=gap), self.assertRaisesRegex(ValueError, "gap_seconds"):
                    export_tram_tong(db, output, rows="anchored", gap_seconds=gap,
                                     backlog_window_messages=WINDOW_MESSAGES, **LIMITS)
            for threshold in (0, -1, True, 12.5, "20", None):
                with self.subTest(threshold=threshold), \
                        self.assertRaisesRegex(ValueError, "backlog_window_messages"):
                    export_tram_tong(db, output, rows="anchored", gap_seconds=30,
                                     backlog_window_messages=threshold, **LIMITS)
            with self.assertRaisesRegex(ValueError, "rows"):
                export_tram_tong(db, output, rows="every", gap_seconds=30,
                                 backlog_window_messages=WINDOW_MESSAGES, **LIMITS)
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()

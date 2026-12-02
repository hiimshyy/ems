"""Water/gas CSV export: delivery and trust columns."""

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
from export_water_gas_csv import STATIONS, export_water_gas, main  # noqa: E402


T0 = datetime(2026, 10, 31, 11, 0, tzinfo=timezone.utc)
WATER = STATIONS["nuoc-tong"].topic
LNG = STATIONS["lng-tong"].topic
WORDS = {"a3874": 16000, "a3875": 16000, "a2610": 16000, "a2611": 16000}
# A full frame is recognised by at least ten plain numeric keys.
PLAIN_KEYS = {str(number): 0 for number in range(1, 11)}
LIMITS = {"max_records": 1000, "max_total_payload_bytes": 10 ** 6}
# Live windows of these timelines hold at most 6 records.
WINDOW_MESSAGES = 20
CUT_OFF = '{"ADDR": 1, "SN": "synthetic", "a2610": 1'


def _frame(words: dict, *, addr: int = 1, full: bool = False) -> str:
    return json.dumps({"ADDR": addr, "SN": "synthetic", **(PLAIN_KEYS if full else {}), **words})


def _timeline() -> list[tuple[float, str, str]]:
    """Water ADDR=1 every 2 s; the 30-40 s window also holds 8 frames of other
    topics and ADDRs, 13 L0 records in all, with a full frame inside it."""
    events = [(float(second), WATER,
               _frame(WORDS, full=True) if second in (0, 34, 50) else _frame({"a2610": second}))
              for second in range(0, 60, 2)]
    events += [(31 + i / 10, LNG, _frame({"a30000": i}, addr=2)) for i in range(4)]
    events += [(35 + i / 10, WATER, _frame({"a8": i}, addr=5)) for i in range(4)]
    return sorted(events)


def _append(path: Path, events: list[tuple[float, str, str]]) -> None:
    ledger = SQLiteLedger(path)
    for offset, topic, payload in events:
        stamp = (T0 + timedelta(seconds=offset)).isoformat()
        with patch.object(SQLiteLedger, "_now", return_value=stamp):
            ledger.append_raw(payload, topic=topic)


def _ledger(directory: str, events: list[tuple[float, str, str]]) -> Path:
    path = Path(directory) / "l0.sqlite"
    _append(path, events)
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


class ExportWaterGasTests(unittest.TestCase):
    def test_backlog_rule_compares_window_count_with_declared_threshold(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            db = _ledger(directory, _timeline())
            output = Path(directory) / "csv"
            water = output / "nuoc-tong-l0.csv"

            def export(window_messages: int) -> list[dict[str, str]]:
                export_water_gas(db, output, gap_seconds=30,
                                 backlog_window_messages=window_messages, **LIMITS)
                return _read(water)

            # The 30-40 s window holds 13 records: not more than 13, more than 12.
            self.assertEqual(_runs(export(13)), [("live", "ok", 30, 0.0)])
            burst = export(12)
            self.assertEqual(_runs(burst), [
                ("live", "ok", 15, 0.0),
                ("backlog_suspected", "after_gap", 2, 30.0),  # entering the run
                ("backlog_suspected", "ok", 3, 34.0),         # full frame
                ("live", "after_gap", 5, 40.0),               # leaving the run
                ("live", "ok", 5, 50.0),                      # full frame
            ])
            # A sparse tail changes the snapshot's typical rate; earlier rows must not change.
            _append(db, [(float(second), WATER, _frame({"a2610": second}))
                         for second in range(110, 510, 10)])
            grown = export(12)
            self.assertEqual(len(grown), len(burst) + 40)
            self.assertEqual(grown[:len(burst)], burst)

    def test_rejected_station_frames_mark_loss_unless_addressed_to_another_addr(self):
        special = {
            0: _frame(WORDS, full=True), 20: _frame(WORDS, full=True),
            40: _frame(WORDS, full=True),
            10: CUT_OFF,                         # unreadable: may be an ADDR=1 frame
            26: _frame({"a2610": 7}, addr=2),    # another ADDR: not a loss
            32: _frame({"a2610": 70000}),        # ADDR=1 with an invalid word
        }
        events = [(float(second), WATER, special.get(second, _frame({"a2610": second})))
                  for second in range(0, 44, 2)]
        events.append((6.5, LNG, CUT_OFF))      # a loss for lng-tong only
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            db = _ledger(directory, sorted(events))
            output = Path(directory) / "csv"
            summary = export_water_gas(db, output, gap_seconds=30,
                                       backlog_window_messages=WINDOW_MESSAGES, **LIMITS)
            water = output / "nuoc-tong-l0.csv"
            self.assertEqual(_runs(_read(water)), [
                ("live", "ok", 5, 0.0),
                ("live", "after_gap", 4, 12.0),   # cut-off frame at 10 s
                ("live", "ok", 5, 20.0),          # ADDR 2 at 26 s is not a loss
                ("live", "after_gap", 3, 34.0),   # invalid word at 32 s
                ("live", "ok", 2, 40.0),
            ])
            self.assertEqual(summary[str(water)], {
                "rows": 19, "full_frames": 3, "invalid_word_rows": 1, "rejected_json": 1,
                "backlog_suspected": 0, "trust_ok": 12, "trust_after_gap": 7,
                "trust_no_full_frame_yet": 0,
            })
            self.assertEqual((summary[str(output / "lng-tong-l0.csv")]["rejected_json"],
                              summary[str(output / "lng-tong-l0.csv")]["rows"]), (1, 0))

    def test_cli_requires_backlog_window_messages(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as directory:
            db = _ledger(directory, _timeline())
            output = Path(directory) / "csv"
            argv = ["export_water_gas_csv.py", "--db", str(db), "--output-dir", str(output),
                    "--gap-seconds", "30", "--max-records", "1000",
                    "--max-total-payload-bytes", "1000000"]
            with patch.object(sys, "argv", argv), redirect_stderr(io.StringIO()) as error, \
                    self.assertRaises(SystemExit) as stopped:
                main()
            self.assertEqual(stopped.exception.code, 2)
            self.assertIn("--backlog-window-messages", error.getvalue())
            for threshold in (0, -1, True, 12.5, "20", None):
                with self.subTest(threshold=threshold), \
                        self.assertRaisesRegex(ValueError, "backlog_window_messages"):
                    export_water_gas(db, output, gap_seconds=30,
                                     backlog_window_messages=threshold, **LIMITS)
            self.assertFalse(output.exists())
            with patch.object(sys, "argv", [*argv, "--backlog-window-messages", "12"]), \
                    redirect_stdout(io.StringIO()) as printed:
                self.assertEqual(main(), 0)
            self.assertIn(" backlog_suspected=5 ", printed.getvalue())


if __name__ == "__main__":
    unittest.main()

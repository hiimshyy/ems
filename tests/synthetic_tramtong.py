"""Small deterministic synthetic Tram Tong CSV rows for tests.

Every number here is invented: no measured data, no plant limits. The rows use
the trust-annotated CSV layout (``delivery``, ``trust``, ``frame_type``,
``seconds_since_full_frame`` plus the 35 register metrics) so the same fixture
drives the CSV runner, the cleaning stage and the incremental scorer without
any gitignored file.
"""

from __future__ import annotations

import csv
from datetime import datetime, timedelta, timezone
from math import pi, sin
from pathlib import Path
import random
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ems_ai.tram_tong_map import REGISTERS  # noqa: E402


UTC = timezone.utc
START = datetime(2026, 10, 28, 0, 0, tzinfo=UTC)
CONTEXT_COLUMNS = ("timestamp", "delivery", "trust", "frame_type", "seconds_since_full_frame")
METRIC_COLUMNS = tuple(name for _, name, _ in REGISTERS)
HEADER = CONTEXT_COLUMNS + METRIC_COLUMNS


def _stamp(ts: datetime) -> str:
    return ts.isoformat().replace("+00:00", "Z")


def build_rows(
    *,
    count: int,
    step_seconds: float,
    seed: int = 7,
    start: datetime = START,
    spikes: tuple[tuple[int, int, float], ...] = (),
    gaps: tuple[tuple[int, float], ...] = (),
    untrusted: tuple[tuple[int, int], ...] = (),
    backlog: tuple[tuple[int, int], ...] = (),
    low_load: tuple[tuple[int, int], ...] = (),
    full_frame_every: int = 600,
) -> list[dict[str, str]]:
    """Return CSV-shaped rows.

    spikes:    (first_row, last_row, factor) multiply the load on those rows
    gaps:      (row, seconds) silence inserted before the row
    untrusted: (first_row, last_row) rows labelled ``trust=after_gap``
    backlog:   (first_row, last_row) rows labelled ``delivery=backlog_suspected``
    low_load:  (first_row, last_row) rows whose current is near zero
    """
    rng = random.Random(seed)
    rows: list[dict[str, str]] = []
    now = start
    import_kwh = 1000.0
    export_kwh = 100.0
    for i in range(count):
        gap = dict(gaps).get(i)
        now += timedelta(seconds=gap if gap is not None else step_seconds)
        phase = 2 * pi * ((now - start).total_seconds() / 86400.0)
        load = 40.0 + 12.0 * sin(phase) + rng.uniform(-0.8, 0.8)
        for first, last, factor in spikes:
            if first <= i <= last:
                load *= factor
        for first, last in low_load:
            if first <= i <= last:
                load = 0.1
        volts = 230.0 + rng.uniform(-1.0, 1.0)
        pf = 0.92 + rng.uniform(-0.01, 0.01)
        power = load * 0.38 * pf
        apparent = load * 0.38
        reactive = max(apparent * apparent - power * power, 0.0) ** 0.5
        import_kwh += max(power, 0.0) * step_seconds / 3600.0
        export_kwh += 0.0001
        full = i % full_frame_every == 0
        bad = any(first <= i <= last for first, last in untrusted)
        replay = any(first <= i <= last for first, last in backlog)
        values = {name: "0.0" for name in METRIC_COLUMNS}
        values.update({
            "voltage_phase_a_v": f"{volts:.3f}",
            "voltage_phase_b_v": f"{volts + 0.4:.3f}",
            "voltage_phase_c_v": f"{volts - 0.4:.3f}",
            "average_current_a": f"{load:.4f}",
            "active_power_phase_a_kw": f"{power / 3:.4f}",
            "active_power_phase_b_kw": f"{power / 3:.4f}",
            "active_power_phase_c_kw": f"{power / 3:.4f}",
            "total_active_power_kw": f"{power:.4f}",
            "total_apparent_power_kva": f"{apparent:.4f}",
            "total_reactive_power_kvar": f"{reactive:.4f}",
            "total_power_factor": f"{pf:.4f}",
            "frequency_hz": f"{50.0 + rng.uniform(-0.05, 0.05):.4f}",
            "active_energy_import_kwh": f"{import_kwh:.4f}",
            "active_energy_export_kwh": f"{export_kwh:.4f}",
        })
        rows.append({
            "timestamp": _stamp(now),
            "delivery": "backlog_suspected" if replay else "live",
            "trust": "after_gap" if bad else "ok",
            "frame_type": "full" if full else "delta",
            "seconds_since_full_frame": "0.0" if full else "2.0",
            **values,
        })
    return rows


def write_csv(path: str | Path, rows: list[dict[str, str]]) -> str:
    with open(path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=HEADER)
        writer.writeheader()
        writer.writerows(rows)
    return str(path)


LOAD_COLUMNS = ("average_current_a", "total_active_power_kw", "total_apparent_power_kva")


def inject_anomalies(rows: list[dict[str, str]], plan: list[tuple[str, int, int]]) -> list[dict[str, str]]:
    """Return a copy of ``rows`` with synthetic anomalies; the input is not changed.

    plan items are (kind, first_row, row_count), kind one of
    ``spike`` (x4), ``step`` (x2.5), ``dip`` (x0.1), ``drop`` (to zero) and
    ``flatline`` (every load column frozen at the value of the first row).
    """
    out = [dict(row) for row in rows]
    for kind, first, count in plan:
        frozen = {name: out[first][name] for name in LOAD_COLUMNS}
        for i in range(first, first + count):
            for name in LOAD_COLUMNS:
                original = float(rows[i][name])
                if kind == "spike":
                    out[i][name] = f"{original * 4.0:.4f}"
                elif kind == "step":
                    out[i][name] = f"{original * 2.5:.4f}"
                elif kind == "dip":
                    out[i][name] = f"{original * 0.1:.4f}"
                elif kind == "drop":
                    out[i][name] = "0.0000"
                elif kind == "flatline":
                    out[i][name] = frozen[name]
                else:
                    raise ValueError(f"unknown injection kind {kind!r}")
    return out
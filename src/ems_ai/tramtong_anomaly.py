"""Anomaly detection runner for the Tram Tong Dien (main electric meter) CSV flow.

This is an adapter, not a new detector. It feeds the causal detectors in
``anomaly.py`` (rolling median/MAD and engineering thresholds) with the flat,
high-rate CSV produced for gateway ``F06265036767`` (SELEC MFM384, 3-phase,
220 V nominal, 50 Hz). No future leakage: every reading is scored only against
earlier valid readings on the same metric.

Quality mapping from the trust-annotated CSV columns:
  - empty / non-finite value        -> missing   (data_quality, abstain)
  - trust other than ``ok``          -> estimated (data_quality, abstain): the
    exporter marks ``after_gap`` rows because carried words may be stale after
    a suspected data loss, and ``no_full_frame_yet`` also hides any loss
    before the first full frame
  - delivery ``backlog_suspected``   -> estimated (data_quality, abstain): the
    broker replayed its queue, so the timestamp is the delivery time
  - frame_type/ssf                   -> kept as evidence, value still scored

Engineering thresholds below are grid-tolerance and nameplate defaults, NOT
operator-approved plant limits. ponytail: hard bounds are placeholders; replace
with operator sign-off before any plant use. Baseline (median/MAD) cutoffs are
statistical, so they adapt to the data and need no engineering input.

The report prints counts, timestamps, event types, severities and baseline
scores, never measured values (AGENTS.md). ``--max-rows`` is required: a CSV
with more data rows stops with an error.

Usage:
    python -m ems_ai.tramtong_anomaly data/tram-tong-20261028-29-overnight-trust.csv --max-rows 100000
    python -m ems_ai.tramtong_anomaly data/tram-tong-20261028-29-overnight.csv --max-rows 100000 --max-report 20
"""
from __future__ import annotations

import argparse
import collections
import dataclasses
import sys

from .cleaning import PF_GATE_ON, PF_METRIC, clean_csv
from .pipeline_config import CleaningConfig
from .anomaly import (
    BaselineConfig,
    Observation,
    SeverityBands,
    ThresholdRule,
    detect_baseline_residuals,
    detect_thresholds,
)


# Trust-file columns that are not measurements. The plain CSV lacks these.
TRUST_COLS = ("delivery", "trust", "frame_type", "seconds_since_full_frame")
DELIVERY_BACKLOG = "backlog_suspected"

# Model version strings travel into every detection for traceability.
THRESHOLD_VERSION = "tramtong-threshold-draft-1"
BASELINE_VERSION = "tramtong-baseline-draft-1"


def _bands(medium: float, high: float) -> SeverityBands:
    return SeverityBands(medium_at=medium, high_at=high)


# Engineering threshold rules keyed by metric column.
# scale = physical units per 1.0 of score; severity cutoffs are score multiples.
# ponytail: bounds are grid-tolerance/nameplate placeholders, not plant limits.
THRESHOLD_RULES: dict[str, ThresholdRule] = {
    "frequency_hz": ThresholdRule(
        rule_id="freq_grid_band",
        version=THRESHOLD_VERSION,
        scale=0.1,  # 0.1 Hz per score unit
        severity=_bands(2.0, 5.0),  # medium at 0.2 Hz, high at 0.5 Hz outside band
        lower=49.5,
        upper=50.5,
    ),
    "voltage_phase_a_v": ThresholdRule(
        rule_id="volt_a_tolerance",
        version=THRESHOLD_VERSION,
        scale=11.0,  # 5% of 220 V per score unit
        severity=_bands(1.0, 2.0),  # medium at +/-5%, high at +/-10%
        lower=187.0,  # 220 - 15%
        upper=253.0,  # 220 + 15%
    ),
    "voltage_phase_b_v": ThresholdRule(
        rule_id="volt_b_tolerance",
        version=THRESHOLD_VERSION,
        scale=11.0,
        severity=_bands(1.0, 2.0),
        lower=187.0,
        upper=253.0,
    ),
    "voltage_phase_c_v": ThresholdRule(
        rule_id="volt_c_tolerance",
        version=THRESHOLD_VERSION,
        scale=11.0,
        severity=_bands(1.0, 2.0),
        lower=187.0,
        upper=253.0,
    ),
}

# Metrics scored by rolling median/MAD against their own recent history.
# min_scale is a floor in the metric unit so flat histories do not over-flag.
BASELINE_METRICS: dict[str, float] = {
    "average_current_a": 0.5,
    "total_active_power_kw": 0.3,
    "total_apparent_power_kva": 0.3,
    "total_reactive_power_kvar": 0.3,
    "total_power_factor": 0.05,
    "voltage_phase_a_v": 1.0,
    "voltage_phase_b_v": 1.0,
    "voltage_phase_c_v": 1.0,
}

# A time gap longer than this resets baseline history: a reading after a long
# silence must not be scored against pre-gap context. 60 s sits well above the
# ~1.8 s live cadence and isolates the 30 real gaps seen in the overnight data.
# ponytail: gap threshold is cadence-derived, not operator-set; revisit if the
# gateway cadence changes.
GAP_RESET_SECONDS = 60.0

# Power factor is undefined when almost no current flows, so near-zero load
# makes it swing wildly and over-flag. Gate it to ``missing`` below this current
# so the detector abstains instead of scoring meter noise.
PF_MIN_CURRENT_A = 1.0
PF_GATE_METRIC = PF_METRIC

# The v0 profile: what this runner always did, written as the explicit cleaning
# configuration that ``cleaning.py`` requires. phase_sum_* and counter_max_* only
# feed context tags and energy deltas, which v0 does not use.
V0_CLEANING = CleaningConfig(
    gap_seconds=GAP_RESET_SECONDS,
    pf_min_current_a=PF_MIN_CURRENT_A,
    exclude_backlog=True,
    phase_sum_tolerance=0.01,
    phase_sum_min_kw=0.3,
    counter_max_power_kw=2000.0,
    frozen_metrics=(),
)


def _baseline_config(min_scale: float) -> BaselineConfig:
    # lookback 300 ~ last 300 readings of context; threshold 6 MAD is a common
    # robust-outlier cutoff. These are statistical, not engineering, choices.
    return BaselineConfig(
        version=BASELINE_VERSION,
        lookback=300,
        min_history=30,
        score_threshold=6.0,
        min_scale=min_scale,
        severity=_bands(6.0, 10.0),
    )


def read_all(
    path: str, metrics: list[str], *, max_rows: int, exclude_backlog: bool = True
) -> tuple[dict[str, list[Observation]], collections.Counter]:
    """Read every requested metric in one file pass into causal Observations.

    Quality decisions come from the shared cleaning stage (``cleaning.py``)
    with the v0 profile ``V0_CLEANING``. Empty or non-finite values become
    ``missing`` so the detectors abstain rather than invent a number.
    ``total_power_factor`` is gated to ``missing`` when ``average_current_a`` is
    below ``PF_MIN_CURRENT_A``, because power factor is meaningless at
    near-zero load. When the ``trust`` column is present, values on rows whose
    trust is not ``ok`` become ``estimated``, so the detectors report
    data_quality instead of scoring possibly stale words. The same holds for
    rows with ``delivery=backlog_suspected`` unless ``exclude_backlog`` is False
    (only for reproducing the pre-gating v0 counts): a replayed broker queue
    carries delivery times, not measurement times, so those rows are never
    scored and never enter the baseline history. The counter tallies
    delivery/frame context when the trust columns are present. A file with more
    than ``max_rows`` data rows stops with an error. A row whose timestamp is
    not later than the last kept row is dropped as ``duplicate_timestamp`` (the
    first one stays), exactly like the event pipeline, and counted in the
    returned counter under ``dropped=duplicate_timestamp``. So ``analyze_metric``
    only ever sees strictly increasing times from this reader and agrees with
    ``IncrementalBaseline``.
    """
    cleaning = dataclasses.replace(V0_CLEANING, exclude_backlog=exclude_backlog)
    series, stats = clean_csv(path, metrics, cleaning, max_rows=max_rows, strict_order=True)
    for reason, count in stats.rows_dropped.items():
        stats.context[f"dropped={reason}"] += count
    return series, stats.context

def split_on_gaps(observations: list[Observation], gap_seconds: float) -> list[list[Observation]]:
    """Cut a series wherever consecutive timestamps are farther apart than the gap.

    Each segment is scored independently so a reading after a long silence is
    never compared against pre-gap history.
    """
    if not observations:
        return []
    segments: list[list[Observation]] = [[observations[0]]]
    for prev, cur in zip(observations, observations[1:]):
        if (cur.timestamp - prev.timestamp).total_seconds() > gap_seconds:
            segments.append([])
        segments[-1].append(cur)
    return segments


def detectors_for(metric):
    """Detectors configured for a metric, threshold first.

    Voltage metrics have both an engineering threshold rule and a baseline
    entry. They used to run only the threshold rule, which left the baseline
    configuration dead; now both run.
    """
    found = []
    if metric in THRESHOLD_RULES:
        found.append("threshold")
    if metric in BASELINE_METRICS:
        found.append("baseline")
    return found


def scan_plan(*, include_voltage_baseline=True):
    """Ordered (metric, detector) pairs the runner scores.

    ``include_voltage_baseline=False`` is the pre-fix v0 plan, kept only to
    reproduce the counts measured before the configuration bug was fixed.
    """
    plan = [(metric, "threshold") for metric in THRESHOLD_RULES]
    plan += [(metric, "baseline") for metric in BASELINE_METRICS
             if include_voltage_baseline or metric not in THRESHOLD_RULES]
    return plan


def analyze_metric(observations, metric, detector=None):
    """Run one detector for one metric and return its detections.

    ``detector`` is ``"threshold"`` or ``"baseline"``. It may be omitted only for
    a metric with exactly one detector; a voltage metric has two, so omitting
    it raises ValueError instead of silently choosing one.

    Threshold rules are stateless per reading, so gaps are irrelevant. Baseline
    scoring carries history, so the series is split on long gaps and each
    segment scored independently.
    """
    available = detectors_for(metric)
    if not available:
        raise KeyError(f"no detector configured for metric {metric!r}")
    if detector is None:
        if len(available) > 1:
            raise ValueError(f"metric {metric!r} has detectors {available}; pass detector=")
        detector = available[0]
    if detector not in available:
        raise KeyError(f"metric {metric!r} has no {detector!r} detector")
    if detector == "threshold":
        return detect_thresholds(observations, THRESHOLD_RULES[metric])
    config = _baseline_config(BASELINE_METRICS[metric])
    detections = []
    for segment in split_on_gaps(observations, GAP_RESET_SECONDS):
        detections.extend(detect_baseline_residuals(segment, config))
    return detections

def summarize(detections):
    """Collapse a detection list into counts by status and severity."""
    status = collections.Counter(d.status for d in detections)
    severity = collections.Counter(d.severity for d in detections if d.status == "anomaly")
    return status, severity


def _fmt_detection(d, metric):
    # No measured value is printed (AGENTS.md). A threshold score is
    # (value - bound) / scale with constants from this module, so it would give
    # the value back; only baseline scores, against an unprinted median, show.
    bits = [f"{d.timestamp.isoformat()}", metric, d.event_type, f"sev={d.severity}"]
    if d.score is not None and d.event_type == "baseline_deviation":
        bits.append(f"score={d.score:.2f}")
    return "  " + " ".join(bits)


def run(path, max_report, max_rows):
    plan = scan_plan()
    metrics = list(dict.fromkeys(metric for metric, _ in plan))
    total = collections.Counter()
    print(f"# Tram Tong anomaly report\nsource: {path}\n")
    series, context = read_all(path, metrics, max_rows=max_rows)
    if context:
        print("delivery/frame context:", dict(context), "\n")
    for metric, detector in plan:
        observations = series[metric]
        detections = analyze_metric(observations, metric, detector)
        status, severity = summarize(detections)
        total.update(status)
        anomalies = [d for d in detections if d.status == "anomaly"]
        print(f"## {metric} ({detector})")
        print(f"   rows={len(observations)} status={dict(status)} severity={dict(severity)}")
        if anomalies:
            anomalies.sort(key=lambda d: (d.score or 0.0), reverse=True)
            for d in anomalies[:max_report]:
                print(_fmt_detection(d, metric))
            if len(anomalies) > max_report:
                print(f"   ... {len(anomalies) - max_report} more anomalies")
        print()
    print("# totals by status:", dict(total))
    return 0

def main(argv=None):
    parser = argparse.ArgumentParser(description="Anomaly detection for Tram Tong Dien CSV")
    parser.add_argument("path", help="CSV path (trust-annotated or plain)")
    parser.add_argument("--max-report", type=int, default=10, help="top anomalies to print per metric")
    parser.add_argument("--max-rows", type=int, required=True,
                        help="stop with an error when the CSV holds more data rows than this")
    args = parser.parse_args(argv)
    return run(args.path, args.max_report, args.max_rows)


if __name__ == "__main__":
    sys.exit(main())

"""False-alarm report (S7): counts, tags and review metrics, never a measured value.

What it measures, and what it does not:

* M1 incidents per local day, M2 the share of incidents that sit on a known data
  artefact, and the v0/v1 comparison are computed for *every* incident.
* M3 review coverage, M4 precision on the reviewed sample and M5 false alarms per
  day on that sample need operator labels. Without a labels file they are
  ``null`` and the report says so; an unreviewed incident is never counted as
  right or wrong, and the precision is a sample statistic, not a fleet figure.
* M7 (recall on injected anomalies) lives in ``tests/test_bucket_detector.py``;
  field recall is not measurable without labels ("no evidence").

The v0 profile is the row-level detector of ``tramtong_anomaly`` as it ran
before the backlog gate and the voltage-baseline fix, so the counts measured on
7 December 2026 can be reproduced.
"""
from __future__ import annotations

import collections
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from statistics import median
from typing import Iterable, Mapping, Sequence

from .cleaning import FLAG_BACKLOG, CleaningStats, clean_csv
from .tramtong_anomaly import (
    V0_CLEANING,
    analyze_metric,
    scan_plan,
)
from .tramtong_buckets import Bucket
from .tramtong_incidents import Incident
from .tramtong_pipeline import PipelineResult
from .tramtong_tags import ARTEFACT_TAGS, TAG_PHASE_SKEW, FlagIndex, tags_for_window


REPORT_VERSION = "fa-report-v1"
LABELS = ("anomaly", "normal", "unresolved")
REASON_TAGS = ("load_change", "regime_change", "data_error", "other")
V0_EPISODE_GAP_SECONDS = 60.0
VN_OFFSET = timedelta(hours=7)
# phase_sum_skew is on about 4 % of the rows, so nearly every 15-minute window holds one:
# a share that counts it says little. Both shares are reported.
STRICT_ARTEFACT_TAGS = ARTEFACT_TAGS - {TAG_PHASE_SKEW}


class ReviewError(ValueError):
    """The labels file is not usable."""


@dataclass(frozen=True)
class V0Episode:
    metric: str
    start: datetime
    end: datetime
    detections: int


@dataclass(frozen=True)
class V0Profile:
    """Counts of the v0 run; ``episodes`` are per metric, merged when closer than 60 s."""

    anomalies: int
    anomalies_in_backlog_rows: int
    by_metric: dict[str, int]
    episodes: list[V0Episode]
    rows: int
    flags: CleaningStats


def run_v0_profile(csv_path: str, *, max_rows: int) -> V0Profile:
    """The v0 detector exactly as measured on 07/12/2026 (no backlog gate, no voltage baseline)."""
    import dataclasses

    plan = scan_plan(include_voltage_baseline=False)
    metrics = list(dict.fromkeys(metric for metric, _ in plan))
    cleaning = dataclasses.replace(V0_CLEANING, exclude_backlog=False)
    series, stats = clean_csv(csv_path, metrics, cleaning, max_rows=max_rows, strict_order=True)
    index = FlagIndex(stats)
    anomalies = backlog = 0
    by_metric: collections.Counter = collections.Counter()
    episodes: list[V0Episode] = []
    for metric, detector in plan:
        times = [d.timestamp for d in analyze_metric(series[metric], metric, detector)
                 if d.status == "anomaly"]
        anomalies += len(times)
        by_metric[metric] += len(times)
        backlog += sum(index.contains(FLAG_BACKLOG, ts) for ts in times)
        start = end = None
        count = 0
        for ts in times:
            if start is not None and (ts - end).total_seconds() > V0_EPISODE_GAP_SECONDS:
                episodes.append(V0Episode(metric, start, end, count))
                start, count = None, 0
            if start is None:
                start = ts
            end, count = ts, count + 1
        if start is not None:
            episodes.append(V0Episode(metric, start, end, count))
    return V0Profile(anomalies, backlog, dict(by_metric), episodes, stats.rows_read, stats)


def _vn_day(ts: datetime) -> str:
    return (ts.astimezone(timezone.utc) + VN_OFFSET).date().isoformat()


def full_days(buckets: Sequence[Bucket], bucket_seconds: int, min_hours: float) -> set[str]:
    """Local days with at least ``min_hours`` of buckets that hold usable data."""
    seconds: collections.Counter = collections.Counter()
    for bucket in buckets:
        if bucket.any_valid:
            seconds[_vn_day(bucket.start)] += bucket_seconds
    return {day for day, total in seconds.items() if total >= min_hours * 3600}


def _per_day(days: Iterable[str], keep: set[str]) -> dict[str, int]:
    counts = collections.Counter(d for d in days if d in keep)
    return {day: counts.get(day, 0) for day in sorted(keep)}


def _spread(per_day: Mapping[str, int]) -> dict[str, object]:
    values = sorted(per_day.values())
    if not values:
        return {"days": 0, "median": None, "p90": None, "max": None}
    p90 = values[min(len(values) - 1, int(0.9 * len(values)))]
    return {"days": len(values), "median": float(median(values)), "p90": p90, "max": values[-1]}


def load_reviews(path: str | Path, event_keys: set[str], *, max_lines: int) -> list[dict]:
    """Operator labels, one JSON object per line.

    Fields: ``event_key``, ``label`` (anomaly/normal/unresolved), ``reviewer_id``,
    ``selection_basis`` (how the incident was picked) and, for ``normal``, a
    ``reason_tag``. An unknown key, a duplicate or a missing field stops with an
    error. The reviewer is not authenticated by this repository.
    """
    if isinstance(max_lines, bool) or not isinstance(max_lines, int) or max_lines < 1:
        raise ValueError("max_lines must be a positive integer")
    reviews: list[dict] = []
    seen: set[str] = set()
    with open(path, encoding="utf-8") as handle:
        for count, line in enumerate(handle, start=1):
            if count > max_lines:
                raise ReviewError(f"labels file holds more than max_lines={max_lines} lines")
            if not line.strip():
                continue
            item = json.loads(line)
            for name in ("event_key", "label", "reviewer_id", "selection_basis"):
                if not isinstance(item.get(name), str) or not item[name].strip():
                    raise ReviewError(f"line {count}: {name} is required")
            if item["label"] not in LABELS:
                raise ReviewError(f"line {count}: label must be one of {LABELS}")
            if item["event_key"] not in event_keys:
                raise ReviewError(f"line {count}: event_key is not an incident of this run")
            if item["event_key"] in seen:
                raise ReviewError(f"line {count}: duplicate label for one incident")
            if item["label"] == "normal" and item.get("reason_tag") not in REASON_TAGS:
                raise ReviewError(f"line {count}: a normal label needs reason_tag in {REASON_TAGS}")
            seen.add(item["event_key"])
            reviews.append(item)
    return reviews


def _review_metrics(reviews: Sequence[Mapping], incidents: int, days: int) -> dict[str, object]:
    labelled = collections.Counter(r["label"] for r in reviews)
    decided = labelled["anomaly"] + labelled["normal"]
    if not reviews:
        return {"reviewed": 0, "m3_coverage": None, "m4_precision_on_sample": None,
                "m5_false_alarms_per_day_on_sample": None,
                "note": "chưa có nhãn của người vận hành: chưa có bằng chứng về báo nhầm"}
    return {
        "reviewed": len(reviews), "labels": dict(labelled), "decided": decided,
        "m3_coverage": round(decided / incidents, 4) if incidents else None,
        "m4_precision_on_sample": round(labelled["anomaly"] / decided, 4) if decided else None,
        "m4_n": decided,
        "m5_false_alarms_per_day_on_sample": round(labelled["normal"] / days, 4) if days else None,
        "normal_reason_tags": dict(collections.Counter(
            r["reason_tag"] for r in reviews if r["label"] == "normal")),
        "selection_basis": sorted({r["selection_basis"] for r in reviews}),
        "reviewers": sorted({r["reviewer_id"] for r in reviews}),
        "note": "mẫu đã xem, không ngoại suy ra toàn bộ; người xem chưa được xác thực danh tính",
    }


def build_fa_report(
    result: PipelineResult,
    *,
    min_day_coverage_hours: float,
    v0: V0Profile | None = None,
    reviews: Sequence[Mapping] = (),
    tags_by_key: Mapping[str, Sequence[str]],
    pipeline_version: str,
) -> dict[str, object]:
    """The report as plain JSON-able data (counts, tags, timestamps, no measured value)."""
    cfg = result.config
    keep = full_days(result.buckets, cfg.buckets.bucket_seconds, min_day_coverage_hours)
    reportable = [i for i in result.incidents if i.reportable]
    per_day_v1 = _per_day((_vn_day(i.window_start) for i in reportable), keep)
    tagged = [tags_by_key.get(i.event_key, ()) for i in reportable]
    artefact = sum(bool(ARTEFACT_TAGS & set(tags)) for tags in tagged)
    strict = sum(bool(STRICT_ARTEFACT_TAGS & set(tags)) for tags in tagged)
    tag_counts = collections.Counter(t for tags in tagged for t in tags)
    report: dict[str, object] = {
        "report_version": REPORT_VERSION,
        "pipeline_version": pipeline_version,
        "config_sha256": cfg.sha256,
        "input_sha256": result.input_sha256,
        "time_basis": "received_at",
        "days_full": sorted(keep),
        "v1": {
            "model_version": cfg.detector.model_version,
            "detections_anomaly": sum(d.detection.status == "anomaly" for d in result.detections),
            "incidents_total": len(result.incidents),
            "incidents_reportable": len(reportable),
            "m1_incidents_per_day": _spread(per_day_v1),
            "m2_artefact_share": round(artefact / len(reportable), 4) if reportable else None,
            "m2_artefact_incidents": artefact,
            "m2_artefact_share_without_phase_sum_skew":
                round(strict / len(reportable), 4) if reportable else None,
            "tag_counts": dict(sorted(tag_counts.items())),
            "incidents": [
                {"event_key": i.event_key, "event_type": i.event_type, "severity": i.severity,
                 "score": round(i.score, 4), "window_start": i.window_start.isoformat(),
                 "window_end": i.window_end.isoformat(), "metrics": list(i.metrics),
                 "lifecycle": i.lifecycle, "tags": sorted(tags_by_key.get(i.event_key, ()))}
                for i in reportable],
        },
        "review": _review_metrics(reviews, len(reportable), len(keep)),
        "m7_injection_recall": {
            "source": "tests/test_bucket_detector.py::InjectionTests",
            "field_recall": "chưa có bằng chứng: không có nhãn thực địa"},
    }
    if v0 is not None:
        index = FlagIndex(v0.flags)
        per_day_v0 = _per_day((_vn_day(e.start) for e in v0.episodes), keep)
        v0_tags = [tags_for_window(index, e.start, e.end, [e.metric], [], first_row_ts=e.start)
                   for e in v0.episodes]
        v0_artefact = sum(bool(ARTEFACT_TAGS & set(tags)) for tags in v0_tags)
        v0_strict = sum(bool(STRICT_ARTEFACT_TAGS & set(tags)) for tags in v0_tags)
        report["v0"] = {
            "rows": v0.rows,
            "anomalies": v0.anomalies,
            "anomalies_in_backlog_rows": v0.anomalies_in_backlog_rows,
            "by_metric": v0.by_metric,
            "episodes": len(v0.episodes),
            "m1_episodes_per_day": _spread(per_day_v0),
            "m2_artefact_share": round(v0_artefact / len(v0.episodes), 4) if v0.episodes else None,
            "m2_artefact_episodes": v0_artefact,
            "m2_artefact_share_without_phase_sum_skew":
                round(v0_strict / len(v0.episodes), 4) if v0.episodes else None,
            "profile": "row-level detector before the backlog gate and the voltage baseline fix",
        }
        report["m6_v0_vs_v1"] = {
            "same_input_sha256": result.input_sha256,
            "m1_median_per_day": {"v0_episodes": report["v0"]["m1_episodes_per_day"]["median"],  # type: ignore[index]
                                  "v1_incidents": report["v1"]["m1_incidents_per_day"]["median"]},  # type: ignore[index]
            "m2_artefact_share": {"v0": report["v0"]["m2_artefact_share"],  # type: ignore[index]
                                  "v1": report["v1"]["m2_artefact_share"]},  # type: ignore[index]
            "m2_artefact_share_without_phase_sum_skew": {
                "v0": report["v0"]["m2_artefact_share_without_phase_sum_skew"],  # type: ignore[index]
                "v1": report["v1"]["m2_artefact_share_without_phase_sum_skew"]},  # type: ignore[index]
            "note": "v0 đếm episode theo từng metric (gộp <= 60 s), v1 đếm incident đã gộp các metric",
        }
    return report


def render_markdown(report: Mapping[str, object]) -> str:
    """A short Vietnamese summary of the report. Only numbers already in the JSON."""
    v1 = report["v1"]  # type: ignore[index]
    review = report["review"]  # type: ignore[index]
    lines = [
        "# Báo cáo báo nhầm trạm tổng (fa-report-v1)",
        "",
        f"- Phiên bản mã: `{report['pipeline_version']}`; cấu hình SHA-256: `{report['config_sha256']}`",
        f"- Dữ liệu vào SHA-256: `{report['input_sha256']}`; cơ sở thời gian: `{report['time_basis']}`",
        f"- Số ngày VN đủ dữ liệu: {len(report['days_full'])}",  # type: ignore[arg-type]
        "",
        "## v1 (bucket robust z-score)",
        f"- Incident: {v1['incidents_total']} (đủ ngưỡng báo: {v1['incidents_reportable']})",  # type: ignore[index]
        f"- M1 incident/ngày: {v1['m1_incidents_per_day']}",  # type: ignore[index]
        f"- M2 tỷ lệ gắn nhân tạo dữ liệu: {v1['m2_artefact_share']} "  # type: ignore[index]
        f"({v1['m2_artefact_incidents']} incident); không tính phase_sum_skew: "  # type: ignore[index]
        f"{v1['m2_artefact_share_without_phase_sum_skew']}. Đây là tỷ lệ tự giải thích, không phải báo nhầm đã xác nhận",  # type: ignore[index]
        f"- Tag: {v1['tag_counts']}",  # type: ignore[index]
        "",
        "## Review của người vận hành",
        f"- {review}",
        "",
    ]
    if "v0" in report:
        v0 = report["v0"]  # type: ignore[index]
        lines += [
            "## v0 (mốc so sánh)",
            f"- Phát hiện: {v0['anomalies']}; trong dòng backlog: {v0['anomalies_in_backlog_rows']}",  # type: ignore[index]
            f"- Episode (gộp <= 60 s theo metric): {v0['episodes']}",  # type: ignore[index]
            f"- M1 episode/ngày: {v0['m1_episodes_per_day']}; M2: {v0['m2_artefact_share']} "  # type: ignore[index]
            f"(không tính phase_sum_skew: {v0['m2_artefact_share_without_phase_sum_skew']})",  # type: ignore[index]
            "",
            "## So sánh v0 và v1 (M6)",
            f"- {report['m6_v0_vs_v1']}",  # type: ignore[index]
            "",
        ]
    lines += [
        "## Giới hạn",
        "- Không có nhãn thực địa thì precision, báo nhầm/ngày và recall chưa có bằng chứng.",
        "- Mốc thời gian là thời điểm nhận (`received_at`), chưa phải thời điểm đo.",
        "",
    ]
    return "\n".join(lines)


def write_report_files(report: Mapping[str, object], out_dir: str | Path) -> dict[str, str]:
    """Write ``fa_report.json`` and ``fa_report.md`` (never over an existing file); return their SHA-256."""
    from hashlib import sha256

    body = (json.dumps(report, sort_keys=True, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")
    text = render_markdown(report).encode("utf-8")
    for name, data in (("fa_report.json", body), ("fa_report.md", text)):
        with open(Path(out_dir) / name, "xb") as handle:
            handle.write(data)
    return {"fa_report.json": sha256(body).hexdigest(), "fa_report.md": sha256(text).hexdigest()}


def run_cli(args, parser) -> int:
    """``ems-ai tramtong-fa-report``: write ``fa_report.json`` and ``fa_report.md``."""
    from hashlib import sha256

    from .pipeline_config import ConfigError, load_pipeline_config
    from .tramtong_pipeline import default_tags_fn, git_head, run_csv_pipeline

    if not args.csv.is_file():
        parser.error(f"CSV does not exist: {args.csv}")
    if args.reviews is not None and args.max_review_lines is None:
        parser.error("--max-review-lines is required with --reviews")
    if isinstance(args.min_day_coverage_hours, bool) or not 0 < args.min_day_coverage_hours <= 24:
        parser.error("--min-day-coverage-hours must be in (0, 24]")
    try:
        cfg = load_pipeline_config(args.config)
        version = args.pipeline_version or git_head(Path.cwd())
        tagger = default_tags_fn()
        result = run_csv_pipeline(args.csv, cfg, max_rows=args.max_rows, pipeline_version=version,
                                  tags_fn=tagger)
        tags_by_key = {i.event_key: tagger(i, result.stats, result.buckets) for i in result.incidents}
        reviews = (load_reviews(args.reviews, {i.event_key for i in result.incidents if i.reportable},
                                max_lines=args.max_review_lines) if args.reviews else [])
        v0 = run_v0_profile(str(args.csv), max_rows=args.max_rows) if args.with_v0 else None
    except (ConfigError, ReviewError, ValueError, KeyError, RuntimeError) as exc:
        parser.error(str(exc))
    report = build_fa_report(result, min_day_coverage_hours=args.min_day_coverage_hours, v0=v0,
                             reviews=reviews, tags_by_key=tags_by_key, pipeline_version=version)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    try:
        hashes = write_report_files(report, args.out_dir)
    except FileExistsError as exc:
        parser.error(f"refusing to overwrite {exc.filename}")
    print(json.dumps({"fa_report_sha256": hashes["fa_report.json"],
                      "incidents_reportable": report["v1"]["incidents_reportable"],  # type: ignore[index]
                      "with_v0": v0 is not None, "reviewed": report["review"]["reviewed"]},  # type: ignore[index]
                     sort_keys=True))
    return 0
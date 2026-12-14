"""One pass from a Tram Tong CSV to incidents, events and data-quality events.

``run_csv_pipeline`` chains the stages: cleaning (S2), buckets (S3), detector
(S4), grouping (S5) and the event records (S6). Everything is bounded by the
explicit ``max_rows`` and the configuration; the result holds counts, events
and buckets in memory, and prints nothing.
"""
from __future__ import annotations

import collections
from dataclasses import dataclass, field
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import subprocess
import time
from typing import Callable, Mapping, Sequence

from .bucket_detector import MetricDetection, detections_hash, make_detector
from .cleaning import CleaningStats, iter_clean_csv
from .pipeline_config import PipelineConfig
from .tramtong_buckets import (
    Bucket,
    BucketBuilder,
    dq_counter_spans,
    dq_low_coverage_spans,
)
from .tramtong_events import build_dq_events, build_event, load_emitted_state
from .tramtong_incidents import EmittedState, Incident, diff_events, group_incidents

TagsFn = Callable[[Incident, CleaningStats, Sequence[Bucket]], Sequence[str]]


@dataclass
class PipelineResult:
    config: PipelineConfig
    stats: CleaningStats
    buckets: list[Bucket]
    detections: list[MetricDetection]
    incidents: list[Incident]
    events: list[dict]
    dq_events: list[dict]
    input_sha256: str
    detections_sha256: str
    data_end: datetime | None
    seconds: dict[str, float] = field(default_factory=dict)

    def counts(self) -> dict[str, object]:
        """Counts only, safe to print."""
        statuses = collections.Counter(d.detection.status for d in self.detections)
        severities = collections.Counter(i.severity for i in self.incidents)
        return {
            "rows_read": self.stats.rows_read, "rows_kept": self.stats.rows_kept,
            "rows_dropped": dict(self.stats.rows_dropped), "buckets": len(self.buckets),
            "detection_status": dict(statuses), "incidents": len(self.incidents),
            "incidents_reportable": sum(i.reportable for i in self.incidents),
            "incident_severity": dict(severities), "events": len(self.events),
            "dq_events": len(self.dq_events),
        }


def sha256_file(path: str | Path) -> str:
    digest = sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def git_head(repo: str | Path) -> str:
    """The 40-hex commit of ``repo``; stops with an error when it cannot be read."""
    done = subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"],
                          capture_output=True, text=True, check=False)
    head = done.stdout.strip()
    if done.returncode != 0 or len(head) != 40:
        raise RuntimeError("cannot read the git commit; pass pipeline_version explicitly")
    return head


def scored_metrics(cfg: PipelineConfig) -> list[str]:
    return list(dict.fromkeys([*cfg.buckets.metrics, *cfg.buckets.energy_counters]))


def run_csv_pipeline(
    csv_path: str | Path,
    cfg: PipelineConfig,
    *,
    max_rows: int,
    pipeline_version: str,
    previous_events: str | Path | None = None,
    max_previous_lines: int | None = None,
    tags_fn: TagsFn | None = None,
) -> PipelineResult:
    """Run the whole chain on one CSV. ``max_rows`` is required; more rows stop with an error."""
    started = time.perf_counter()
    input_sha = sha256_file(csv_path)
    stats = CleaningStats()
    builder = BucketBuilder(cfg.buckets, cfg.cleaning)
    detector = make_detector(cfg.detector, cfg.cleaning)
    buckets: list[Bucket] = []
    detections: list[MetricDetection] = []

    def take(closed: Sequence[Bucket]) -> None:
        for bucket in closed:
            buckets.append(bucket)
            detections.extend(detector.advance(bucket))

    for row in iter_clean_csv(str(csv_path), scored_metrics(cfg), cfg.cleaning, stats,
                              max_rows=max_rows, strict_order=True):
        take(builder.add(row))
    take(builder.flush())
    dq_low_coverage_spans(buckets, stats)
    dq_counter_spans(buckets, stats)
    clean_done = time.perf_counter()

    data_end = buckets[-1].last_ts if buckets else None
    incidents = group_incidents(detections, cfg.grouping, data_end=data_end) if data_end else []
    emitted: Mapping[str, EmittedState] = {}
    if previous_events is not None:
        if max_previous_lines is None:
            raise ValueError("max_previous_lines is required with previous_events")
        emitted = load_emitted_state(previous_events, max_lines=max_previous_lines)
    records = diff_events(emitted, incidents)
    by_index = {b.index: b for b in buckets}
    input_ref = {"input_kind": "csv", "input_sha256": input_sha, "config_sha256": cfg.sha256,
                 "rows_read": stats.rows_read}
    events: list[dict] = []
    for record in records:
        tags = tags_fn(record.incident, stats, buckets) if (tags_fn and record.incident) else ()
        events.append(build_event(record, cfg, detected_at=data_end, pipeline_version=pipeline_version,
                                  input_ref=input_ref, buckets_by_index=by_index, tags=tags))
    dq_events = build_dq_events(stats.spans, cfg)
    done = time.perf_counter()
    return PipelineResult(
        config=cfg, stats=stats, buckets=buckets, detections=detections, incidents=incidents,
        events=events, dq_events=dq_events, input_sha256=input_sha,
        detections_sha256=detections_hash(detections), data_end=data_end,
        seconds={"clean_bucket_detect": round(clean_done - started, 3),
                 "group_and_events": round(done - clean_done, 3), "total": round(done - started, 3)},
    )


def schema_problems(result: PipelineResult) -> list[str]:
    """Violations of ``ems-event-v1`` / ``ems-dq-event-v1`` in the generated records (empty = valid)."""
    from .schema_check import load_schema, validate

    docs = Path(__file__).resolve().parents[2] / "docs"
    event_schema = load_schema(docs / "ems-event-v1.schema.json")
    dq_schema = load_schema(docs / "ems-dq-event-v1.schema.json")
    problems = [e for event in result.events for e in validate(event, event_schema)]
    problems += [e for event in result.dq_events for e in validate(event, dq_schema)]
    return problems


def run_cli(args, parser) -> int:
    """``ems-ai tramtong-events``: write events and data-quality events, optionally stage them."""
    import json

    from .delivery_outbox import queue_events
    from .pipeline_config import ConfigError, load_pipeline_config
    from .storage import SQLiteLedger
    from .tramtong_events import write_jsonl

    if not args.csv.is_file():
        parser.error(f"CSV does not exist: {args.csv}")
    if args.previous_events is not None and args.max_previous_lines is None:
        parser.error("--max-previous-lines is required with --previous-events")
    if args.db is not None and not args.db.is_file():
        parser.error(f"ledger does not exist: {args.db}")
    try:
        cfg = load_pipeline_config(args.config)
        version = args.pipeline_version or git_head(Path.cwd())
        result = run_csv_pipeline(
            args.csv, cfg, max_rows=args.max_rows, pipeline_version=version,
            previous_events=args.previous_events, max_previous_lines=args.max_previous_lines,
            tags_fn=default_tags_fn())
    except (ConfigError, ValueError, KeyError, RuntimeError) as exc:
        parser.error(str(exc))
    problems = schema_problems(result)
    if problems:
        parser.error(f"generated records violate their schema, nothing written: {problems[:3]}")
    args.out_dir.mkdir(parents=True, exist_ok=True)
    try:
        events_sha = write_jsonl(args.out_dir / "events.jsonl", result.events, max_records=args.max_events)
        dq_sha = write_jsonl(args.out_dir / "dq-events.jsonl", result.dq_events, max_records=args.max_events)
    except (FileExistsError, ValueError) as exc:
        parser.error(str(exc))
    summary: dict[str, object] = {**result.counts(), "events_sha256": events_sha,
                                  "dq_events_sha256": dq_sha, "detections_sha256": result.detections_sha256,
                                  "config_sha256": cfg.sha256, "input_sha256": result.input_sha256}
    status = 0
    if args.db is not None:
        outcome = queue_events(SQLiteLedger(args.db), result.events)
        summary["outbox"] = outcome
        status = 1 if outcome["conflicts"] else 0
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
    return status


def default_tags_fn() -> TagsFn | None:
    """The false-alarm context tags (T1..T8) written into each event."""
    from .tramtong_tags import IncidentTagger

    return IncidentTagger()
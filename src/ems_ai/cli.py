"""Small operational CLI for capturing and inspecting gateway MQTT data."""

from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import time
from typing import Sequence

from .batch_job import BatchJobResult, analyze_ledger
from .anomaly_evaluation import evaluate_reviewed_anomalies
from .benchmark import benchmark_ledger
from .config import ConfigError, load_engine_config
from .contract import Utility
from .decode_worker import decode_worker_key, poll_decode_page
from .delivery_outbox import queue_report
from .device_validation import run_device_validation
from .engine import StreamKey
from .forecast_evaluation import ForecastEvaluationError, evaluate_forecast_report
from .mqtt_adapter import MQTTConfig, MQTTIngress
from .operator_review import ReviewError, record_review
from .quality_worker import poll_quality_page, quality_worker_key
from .observation_review import (
    ObservationReviewError, evaluate_baseline_reviews, record_observation_review,
)
from .schema_profile import profile_ledger
from .result_projection import project_report
from .runtime_smoke import smoke_test_runtime
from .sample_import import import_sample
from .storage import SQLiteLedger
from .synthetic_load import generate_synthetic_load
from .watch_job import poll_durable_analysis


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ems-ai", description="EMS AI Engine PoC")
    commands = parser.add_subparsers(dest="command", required=True)

    capture = commands.add_parser("capture", help="store gateway MQTT payloads as immutable L0")
    capture.add_argument("--db", type=Path, required=True, help="SQLite ledger path")
    capture.add_argument("--host", required=True, help="MQTT broker host")
    capture.add_argument("--port", type=int, required=True, help="MQTT broker port")
    capture.add_argument("--topic", action="append", required=True,
                         help="MQTT filter; repeat for nonoverlapping filters")
    capture.add_argument("--client-id", required=True, help="stable subscriber ID")
    capture.add_argument("--qos", type=int, choices=(0, 1, 2), required=True)
    capture.add_argument("--max-payload-bytes", type=int, required=True,
                         help="explicit per-message byte limit before L0 persistence")
    capture.add_argument("--max-raw-records", type=int, required=True,
                         help="explicit L0 record cap; capture stops before exceeding it")
    capture.add_argument("--max-total-raw-payload-bytes", type=int, required=True,
                         help="explicit cumulative L0 payload byte cap")
    capture.add_argument("--protocol", choices=("3.1.1",), required=True,
                         help="explicit MQTT protocol version supported by this PoC")
    capture.add_argument("--username")
    capture.add_argument("--password-env", help="name of environment variable holding MQTT password")
    transport = capture.add_mutually_exclusive_group(required=True)
    transport.add_argument("--tls", action="store_true")
    transport.add_argument("--no-tls", action="store_true", help="explicitly allow plaintext MQTT in a trusted test network")
    capture.add_argument("--ca-certs")

    inspect = commands.add_parser("inspect", help="show L0 record and payload-byte usage without contents")
    inspect.add_argument("--db", type=Path, required=True)

    profile = commands.add_parser("profile", help="summarize L0 payload structure without values")
    profile.add_argument("--db", type=Path, required=True)
    profile.add_argument("--max-records", type=int, required=True)
    profile.add_argument("--max-payload-bytes", type=int, required=True)

    sample = commands.add_parser("import-sample", help="import a bounded offline MQTT JSONL export into L0")
    sample.add_argument("--db", type=Path, required=True)
    sample.add_argument("--file", type=Path, required=True)
    sample.add_argument("--max-records", type=int, required=True)
    sample.add_argument("--max-export-bytes", type=int, required=True)
    sample.add_argument("--max-total-payload-bytes", type=int, required=True)

    synthetic = commands.add_parser("generate-synthetic", help="create a bounded three-utility benchmark fixture")
    synthetic.add_argument("--template", type=Path, required=True)
    synthetic.add_argument("--db", type=Path, required=True)
    synthetic.add_argument("--config-out", type=Path, required=True)
    synthetic.add_argument("--start", required=True, help="UTC ISO 8601, aligned to bucket width")
    synthetic.add_argument("--steps", type=int, required=True)
    synthetic.add_argument("--copies", type=int, required=True)
    synthetic.add_argument("--max-records", type=int, required=True)
    synthetic.add_argument("--max-total-payload-bytes", type=int, required=True)

    review = commands.add_parser("review-label", help="append an operator review of one auto-rule label")
    review.add_argument("--db", type=Path, required=True)
    review.add_argument("--review-id", required=True)
    review.add_argument("--source-label-id", required=True)
    review.add_argument("--reviewer-id", required=True)
    review.add_argument("--value", choices=("normal", "anomaly", "unresolved"), required=True)
    review.add_argument("--reason", required=True)

    observation_review = commands.add_parser(
        "review-observation", help="review one report bucket without requiring a rule label",
    )
    observation_review.add_argument("--db", type=Path, required=True)
    observation_review.add_argument("--review-id", required=True)
    observation_review.add_argument("--report-id", required=True)
    observation_review.add_argument("--source-id", required=True)
    observation_review.add_argument("--meter-id", required=True)
    observation_review.add_argument("--utility", choices=tuple(item.value for item in Utility), required=True)
    observation_review.add_argument("--metric", required=True)
    observation_review.add_argument("--representation",
                                    choices=("instant", "counter_delta", "interval_total"), required=True)
    observation_review.add_argument("--timestamp", required=True, help="reviewed bucket end in UTC ISO 8601")
    observation_review.add_argument("--reviewer-id", required=True)
    observation_review.add_argument("--value", choices=("normal", "anomaly", "unresolved"), required=True)
    observation_review.add_argument("--selection-basis", required=True,
                                    help="why this bucket was selected for review")
    observation_review.add_argument("--reason", required=True)

    evaluate_anomaly = commands.add_parser("evaluate-anomaly", help="compare rule labels with selected operator reviews")
    evaluate_anomaly.add_argument("--db", type=Path, required=True)
    evaluate_anomaly.add_argument("--review-id", action="append", required=True)
    evaluate_anomaly.add_argument("--max-reviews", type=int, required=True)
    evaluate_anomaly.add_argument("--max-eligible-labels", type=int, required=True)

    evaluate_baseline = commands.add_parser(
        "evaluate-baseline", help="compare baseline detections with selected observation reviews",
    )
    evaluate_baseline.add_argument("--db", type=Path, required=True)
    evaluate_baseline.add_argument("--review-id", action="append", required=True)
    evaluate_baseline.add_argument("--max-reviews", type=int, required=True)
    evaluate_baseline.add_argument("--max-eligible-observations", type=int, required=True)

    analyze = commands.add_parser("analyze", help="replay a bounded L0 snapshot through the draft AI pipeline")
    analyze.add_argument("--db", type=Path, required=True)
    analyze.add_argument("--config", type=Path, required=True)
    analyze.add_argument("--max-records", type=int, required=True)
    analyze.add_argument("--max-total-payload-bytes", type=int, required=True)
    analyze.add_argument("--queue-results", action="store_true",
                         help="stage draft results in the internal outbox after analysis")

    decode_l1 = commands.add_parser(
        "decode-l1", help="materialize bounded draft schema-only L1 pages from L0",
    )
    decode_l1.add_argument("--db", type=Path, required=True)
    decode_l1.add_argument("--config", type=Path, required=True)
    decode_l1.add_argument("--max-page-records", type=int, required=True)
    decode_l1.add_argument("--max-page-payload-bytes", type=int, required=True)
    decode_l1.add_argument("--max-total-body-bytes", type=int, required=True)
    decode_l1.add_argument("--max-pages", type=int, required=True)

    quality_l1 = commands.add_parser(
        "quality-l1", help="record bounded arrival-order quality hints from materialized L1",
    )
    quality_l1.add_argument("--db", type=Path, required=True)
    quality_l1.add_argument("--config", type=Path, required=True)
    quality_l1.add_argument("--max-page-records", type=int, required=True)
    quality_l1.add_argument("--max-page-body-bytes", type=int, required=True)
    quality_l1.add_argument("--max-output-records", type=int, required=True)
    quality_l1.add_argument("--max-total-output-bytes", type=int, required=True)
    quality_l1.add_argument("--max-pages", type=int, required=True)

    watch = commands.add_parser("watch", help="reanalyze new bounded L0 snapshots with a durable checkpoint")
    watch.add_argument("--db", type=Path, required=True)
    watch.add_argument("--config", type=Path, required=True)
    watch.add_argument("--max-records", type=int, required=True)
    watch.add_argument("--max-total-payload-bytes", type=int, required=True)
    watch.add_argument("--poll-seconds", type=float, required=True)
    watch.add_argument("--queue-results", action="store_true",
                       help="stage each new draft report in the internal outbox")

    benchmark = commands.add_parser("benchmark", help="time read-only replay of a fixed L0 snapshot")
    benchmark.add_argument("--db", type=Path, required=True)
    benchmark.add_argument("--config", type=Path, required=True)
    benchmark.add_argument("--max-records", type=int, required=True)
    benchmark.add_argument("--max-total-payload-bytes", type=int, required=True)
    benchmark.add_argument("--iterations", type=int, required=True)

    smoke = commands.add_parser("smoke-test", help="run disposable offline three-utility pipeline check")
    smoke.add_argument("--template", type=Path,
                       help="synthetic template; omit for the bundled PoC fixture")
    smoke.add_argument("--work-dir", type=Path, required=True)
    smoke.add_argument("--start", required=True, help="UTC ISO 8601 aligned to template bucket width")
    smoke.add_argument("--steps", type=int, required=True)
    smoke.add_argument("--copies", type=int, required=True)
    smoke.add_argument("--max-records", type=int, required=True)
    smoke.add_argument("--max-total-payload-bytes", type=int, required=True)
    smoke.add_argument("--iterations", type=int, required=True)

    validate_device = commands.add_parser(
        "validate-device", help="save offline synthetic smoke and device metadata",
    )
    validate_device.add_argument("--output-parent", type=Path, required=True)
    validate_device.add_argument("--template", type=Path,
                                 help="synthetic template; omit for bundled PoC fixture")
    validate_device.add_argument("--start", required=True)
    validate_device.add_argument("--steps", type=int, required=True)
    validate_device.add_argument("--copies", type=int, required=True)
    validate_device.add_argument("--max-records", type=int, required=True)
    validate_device.add_argument("--max-total-payload-bytes", type=int, required=True)
    validate_device.add_argument("--iterations", type=int, required=True)

    report = commands.add_parser("report", help="show a stored analysis result JSON document")
    report.add_argument("--db", type=Path, required=True)
    report.add_argument("--id", required=True)

    events = commands.add_parser("events", help="show draft EMS result projection from a report")
    events.add_argument("--db", type=Path, required=True)
    events.add_argument("--id", required=True)

    queue = commands.add_parser("queue-report", help="stage a draft result envelope in the internal outbox")
    queue.add_argument("--db", type=Path, required=True)
    queue.add_argument("--id", required=True)

    pending = commands.add_parser("pending-deliveries", help="show bounded internal outbox metadata")
    pending.add_argument("--db", type=Path, required=True)
    pending.add_argument("--max-records", type=int, required=True)
    pending.add_argument("--max-total-body-bytes", type=int, required=True)

    evaluate = commands.add_parser("evaluate-forecast", help="compare forecast baselines from one report")
    evaluate.add_argument("--db", type=Path, required=True)
    evaluate.add_argument("--report-id", required=True)
    evaluate.add_argument("--source-id", required=True)
    evaluate.add_argument("--meter-id", required=True)
    evaluate.add_argument("--utility", choices=tuple(item.value for item in Utility), required=True)
    evaluate.add_argument("--metric", required=True)
    evaluate.add_argument("--representation", choices=("instant", "counter_delta", "interval_total"), required=True)
    evaluate.add_argument("--steps-ahead", type=int, required=True)
    evaluate.add_argument("--moving-window", type=int, required=True)
    evaluate.add_argument("--seasonal-period", type=int, required=True)
    evaluate.add_argument("--min-evaluated", type=int, required=True)
    evaluate.add_argument("--max-points", type=int, required=True)
    evaluate.add_argument("--value-domain", choices=("signed", "nonnegative"), required=True)

    tramtong = commands.add_parser(
        "tramtong-events",
        help="run a Tram Tong CSV through cleaning, buckets, detector and write ems-event-v1 files",
    )
    tramtong.add_argument("--csv", type=Path, required=True)
    tramtong.add_argument("--config", type=Path, required=True)
    tramtong.add_argument("--max-rows", type=int, required=True)
    tramtong.add_argument("--max-events", type=int, required=True)
    tramtong.add_argument("--out-dir", type=Path, required=True)
    tramtong.add_argument("--pipeline-version", help="40-hex commit; default is git HEAD of the current directory")
    tramtong.add_argument("--previous-events", type=Path, help="events.jsonl of an earlier run to diff against")
    tramtong.add_argument("--max-previous-lines", type=int)
    tramtong.add_argument("--db", type=Path, help="ledger whose outbox stages the events")

    fa = commands.add_parser(
        "tramtong-fa-report",
        help="false-alarm report for a Tram Tong CSV: tags, per-day counts, review metrics (no values)",
    )
    fa.add_argument("--csv", type=Path, required=True)
    fa.add_argument("--config", type=Path, required=True)
    fa.add_argument("--max-rows", type=int, required=True)
    fa.add_argument("--out-dir", type=Path, required=True)
    fa.add_argument("--min-day-coverage-hours", type=float, required=True,
                    help="a local day counts as full with at least this many hours of usable buckets")
    fa.add_argument("--pipeline-version", help="40-hex commit; default is git HEAD of the current directory")
    fa.add_argument("--with-v0", action="store_true", help="also run the v0 row detector as the comparison baseline")
    fa.add_argument("--reviews", type=Path, help="operator labels, one JSON object per line")
    fa.add_argument("--max-review-lines", type=int)

    base = commands.add_parser(
        "baseline-run",
        help="one run from a Tram Tong snapshot CSV to events, dq events, fa report and manifest.json",
    )
    base.add_argument("--csv", type=Path, required=True)
    base.add_argument("--config", type=Path, required=True)
    base.add_argument("--max-rows", type=int, required=True)
    base.add_argument("--max-events", type=int, required=True)
    base.add_argument("--out-dir", type=Path, required=True, help="must not exist or must be empty")
    base.add_argument("--min-day-coverage-hours", type=float, required=True)
    base.add_argument("--pipeline-version", help="40-hex commit; default is git HEAD of the current directory")
    base.add_argument("--with-v0", action="store_true")
    base.add_argument("--reviews", type=Path)
    base.add_argument("--max-review-lines", type=int)

    model = commands.add_parser("model", help="show a stored forecast evaluation model card")
    model.add_argument("--db", type=Path, required=True)
    model.add_argument("--id", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "inspect":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        ledger = SQLiteLedger(args.db)
        usage = ledger.raw_usage()
        print(json.dumps({"raw_records": usage.record_count,
                          "raw_payload_bytes": usage.total_payload_bytes}, ensure_ascii=False))
        return 0

    if args.command == "profile":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        try:
            summary = profile_ledger(
                SQLiteLedger(args.db), max_records=args.max_records,
                max_payload_bytes=args.max_payload_bytes,
            )
        except ValueError as exc:
            parser.error(str(exc))
        print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
        return 0

    if args.command == "import-sample":
        try:
            summary = import_sample(
                SQLiteLedger(args.db), args.file,
                max_records=args.max_records,
                max_export_bytes=args.max_export_bytes,
                max_total_payload_bytes=args.max_total_payload_bytes,
            )
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
        print(json.dumps(vars(summary), ensure_ascii=False, sort_keys=True))
        return 0

    if args.command == "generate-synthetic":
        try:
            start = datetime.fromisoformat(args.start.replace("Z", "+00:00"))
            summary = generate_synthetic_load(
                args.template, args.db, args.config_out, start=start,
                steps=args.steps, copies=args.copies, max_records=args.max_records,
                max_total_payload_bytes=args.max_total_payload_bytes,
            )
        except (OSError, ValueError, ConfigError) as exc:
            parser.error(str(exc))
        print(json.dumps({**vars(summary), "db": str(args.db),
                          "config": str(args.config_out)}, ensure_ascii=False))
        return 0

    if args.command == "review-label":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        try:
            outcome = record_review(
                SQLiteLedger(args.db), review_id=args.review_id,
                source_label_id=args.source_label_id, reviewer_id=args.reviewer_id,
                value=args.value, reason=args.reason,
            )
        except (ReviewError, ValueError) as exc:
            parser.error(str(exc))
        print(json.dumps({"review_doc_id": outcome.identifier, "inserted": outcome.inserted}, ensure_ascii=False))
        return 0

    if args.command == "review-observation":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        try:
            stamp = datetime.fromisoformat(args.timestamp.replace("Z", "+00:00"))
            key = StreamKey(
                args.source_id, args.meter_id, Utility(args.utility),
                args.metric, args.representation,
            )
            outcome = record_observation_review(
                SQLiteLedger(args.db), review_id=args.review_id,
                report_id=args.report_id, stream_key=key, timestamp=stamp,
                reviewer_id=args.reviewer_id, value=args.value,
                selection_basis=args.selection_basis, reason=args.reason,
            )
        except (ObservationReviewError, ValueError) as exc:
            parser.error(str(exc))
        print(json.dumps({"review_doc_id": outcome.identifier,
                          "inserted": outcome.inserted}, ensure_ascii=False))
        return 0

    if args.command == "evaluate-anomaly":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        try:
            result = evaluate_reviewed_anomalies(
                SQLiteLedger(args.db), args.review_id,
                max_reviews=args.max_reviews,
                max_eligible_labels=args.max_eligible_labels,
            )
        except ReviewError as exc:
            parser.error(str(exc))
        print(json.dumps(result, ensure_ascii=False, sort_keys=True, allow_nan=False))
        return 0

    if args.command == "evaluate-baseline":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        try:
            result = evaluate_baseline_reviews(
                SQLiteLedger(args.db), args.review_id,
                max_reviews=args.max_reviews,
                max_eligible_observations=args.max_eligible_observations,
            )
        except (ObservationReviewError, ValueError) as exc:
            parser.error(str(exc))
        print(json.dumps(result, ensure_ascii=False, sort_keys=True, allow_nan=False))
        return 0

    if args.command == "decode-l1":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        if args.max_pages < 1:
            parser.error("max-pages must be positive")
        try:
            config = load_engine_config(args.config)
            ledger = SQLiteLedger(args.db)
            key = decode_worker_key(config)
            page_count = accepted = rejected = payload_bytes = 0
            for _ in range(args.max_pages):
                result = poll_decode_page(
                    ledger, config, max_page_records=args.max_page_records,
                    max_page_payload_bytes=args.max_page_payload_bytes,
                    max_total_body_bytes=args.max_total_body_bytes,
                )
                if result is None:
                    break
                page_count += 1
                accepted += result.accepted
                rejected += result.rejected
                payload_bytes += result.payload_bytes
            checkpoint = ledger.get_worker_checkpoint(key)
            summary = {
                "worker_key": key, "cursor_rowid": checkpoint.cursor_rowid if checkpoint else 0,
                "pages": page_count, "accepted": accepted, "rejected": rejected,
                "payload_bytes": payload_bytes, "scope": "draft_schema_only_l1",
            }
        except (ConfigError, OSError, ValueError) as exc:
            parser.error(str(exc))
        print(json.dumps(summary, ensure_ascii=False))
        return 0

    if args.command == "quality-l1":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        if args.max_pages < 1:
            parser.error("max-pages must be positive")
        try:
            config = load_engine_config(args.config)
            ledger = SQLiteLedger(args.db)
            source_key = decode_worker_key(config)
            source_checkpoint = ledger.get_worker_checkpoint(source_key)
            if ledger.raw_count() and source_checkpoint is None:
                raise ValueError("decode-l1 must materialize this mapper version first")
            key = quality_worker_key(source_key, config)
            page_count = accepted = rejected = out_of_order = late = register_frames = 0
            for _ in range(args.max_pages):
                result = poll_quality_page(
                    ledger, source_key, config,
                    max_page_records=args.max_page_records,
                    max_page_body_bytes=args.max_page_body_bytes,
                    max_output_records=args.max_output_records,
                    max_total_output_bytes=args.max_total_output_bytes,
                )
                if result is None:
                    break
                page_count += 1
                accepted += result.accepted
                rejected += result.rejected
                out_of_order += result.out_of_order
                late += result.late
                register_frames += result.register_frames_skipped
            checkpoint = ledger.get_worker_checkpoint(key)
            summary = {
                "worker_key": key, "source_l1_key": source_key,
                "cursor_rowid": checkpoint.cursor_rowid if checkpoint else 0,
                "source_l1_cursor_rowid": source_checkpoint.cursor_rowid if source_checkpoint else 0,
                "raw_high_watermark": ledger.raw_snapshot().high_watermark,
                "pages": page_count, "accepted": accepted, "rejected": rejected,
                "out_of_order": out_of_order, "late": late,
                "register_frames_skipped": register_frames,
                "scope": "arrival_order_quality_hints_only",
            }
        except (ConfigError, OSError, ValueError) as exc:
            parser.error(str(exc))
        print(json.dumps(summary, ensure_ascii=False))
        return 0

    if args.command == "watch":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        if not 0 < args.poll_seconds <= 3600:
            parser.error("poll-seconds must be within (0, 3600]")
        try:
            config = load_engine_config(args.config)
            ledger = SQLiteLedger(args.db)
            while True:
                polled = poll_durable_analysis(
                    ledger, config, max_records=args.max_records,
                    max_total_payload_bytes=args.max_total_payload_bytes,
                    queue_results=args.queue_results,
                )
                if polled is not None:
                    summary = _analysis_summary(polled.analyzed)
                    if polled.delivery is not None:
                        summary.update({"delivery_id": polled.delivery.identifier,
                                        "delivery_inserted": polled.delivery.inserted})
                    print(json.dumps(summary, ensure_ascii=False), flush=True)
                time.sleep(args.poll_seconds)
        except KeyboardInterrupt:
            return 130
        except (ConfigError, OSError, ValueError) as exc:
            parser.error(str(exc))

    if args.command == "analyze":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        try:
            config = load_engine_config(args.config)
            ledger = SQLiteLedger(args.db)
            outcome = analyze_ledger(
                ledger, config, max_records=args.max_records,
                max_total_payload_bytes=args.max_total_payload_bytes,
            )
            summary = _analysis_summary(outcome)
            if args.queue_results:
                delivery = queue_report(ledger, outcome.persisted.report_id)
                summary.update({"delivery_id": delivery.identifier,
                                "delivery_inserted": delivery.inserted})
        except (ConfigError, OSError, ValueError) as exc:
            parser.error(str(exc))
        print(json.dumps(summary, ensure_ascii=False))
        return 0

    if args.command == "benchmark":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        try:
            config = load_engine_config(args.config)
            summary = benchmark_ledger(
                SQLiteLedger(args.db), config, max_records=args.max_records,
                max_total_payload_bytes=args.max_total_payload_bytes,
                iterations=args.iterations,
            )
        except (ConfigError, OSError, ValueError, RuntimeError) as exc:
            parser.error(str(exc))
        print(json.dumps(summary, ensure_ascii=False, allow_nan=False))
        return 0

    if args.command == "smoke-test":
        try:
            start = datetime.fromisoformat(args.start.replace("Z", "+00:00"))
            summary = smoke_test_runtime(
                args.template, args.work_dir, start=start,
                steps=args.steps, copies=args.copies,
                max_records=args.max_records,
                max_total_payload_bytes=args.max_total_payload_bytes,
                iterations=args.iterations,
            )
        except (ConfigError, OSError, ValueError, RuntimeError) as exc:
            parser.error(str(exc))
        print(json.dumps(summary, ensure_ascii=False, allow_nan=False))
        return 0

    if args.command == "validate-device":
        try:
            start = datetime.fromisoformat(args.start.replace("Z", "+00:00"))
            result = run_device_validation(
                args.output_parent, args.template, start=start,
                steps=args.steps, copies=args.copies,
                max_records=args.max_records,
                max_total_payload_bytes=args.max_total_payload_bytes,
                iterations=args.iterations,
            )
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
        print(json.dumps(result.to_jsonable(), ensure_ascii=False, allow_nan=False))
        return 0 if result.status == "passed" else 1

    if args.command == "report":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        document = SQLiteLedger(args.db).get_document("results", args.id)
        if document is None:
            parser.error(f"report not found: {args.id}")
        print(json.dumps(document, ensure_ascii=False, allow_nan=False))
        return 0

    if args.command == "events":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        document = SQLiteLedger(args.db).get_document("results", args.id)
        if document is None:
            parser.error(f"report not found: {args.id}")
        try:
            projection = project_report(args.id, document)
        except ValueError as exc:
            parser.error(str(exc))
        print(json.dumps(projection, ensure_ascii=False, allow_nan=False))
        return 0

    if args.command == "queue-report":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        try:
            outcome = queue_report(SQLiteLedger(args.db), args.id)
        except ValueError as exc:
            parser.error(str(exc))
        print(json.dumps({"delivery_id": outcome.identifier, "inserted": outcome.inserted}, ensure_ascii=False))
        return 0

    if args.command == "pending-deliveries":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        ledger = SQLiteLedger(args.db)
        try:
            batch = ledger.pending_deliveries(
                max_records=args.max_records,
                max_total_body_bytes=args.max_total_body_bytes,
            )
        except ValueError as exc:
            parser.error(str(exc))
        print(json.dumps({
            "pending_total": ledger.pending_delivery_count(),
            "batch": [{"delivery_id": item.delivery_id, "report_id": item.report_id,
                       "projection_version": item.projection_version,
                       "created_at": item.created_at.isoformat()} for item in batch],
        }, ensure_ascii=False))
        return 0

    if args.command == "evaluate-forecast":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        try:
            key = StreamKey(
                args.source_id, args.meter_id, Utility(args.utility),
                args.metric, args.representation,
            )
            outcome = evaluate_forecast_report(
                SQLiteLedger(args.db), report_id=args.report_id, stream_key=key,
                steps_ahead=args.steps_ahead, moving_window=args.moving_window,
                seasonal_period=args.seasonal_period, min_evaluated=args.min_evaluated,
                max_points=args.max_points, value_domain=args.value_domain,
            )
        except (ForecastEvaluationError, ValueError) as exc:
            parser.error(str(exc))
        print(json.dumps({"model_doc_id": outcome.model_doc_id,
                          "status": outcome.status,
                          "best_mae_model": outcome.best_mae_model}, ensure_ascii=False))
        return 0

    if args.command == "tramtong-events":
        from .tramtong_pipeline import run_cli

        return run_cli(args, parser)

    if args.command == "tramtong-fa-report":
        from .fa_report import run_cli as run_fa_report

        return run_fa_report(args, parser)

    if args.command == "baseline-run":
        import sys

        from .baseline_run import run_cli as run_baseline

        args.raw_argv = list(argv) if argv is not None else sys.argv[1:]
        return run_baseline(args, parser)

    if args.command == "model":
        if not args.db.is_file():
            parser.error(f"ledger does not exist: {args.db}")
        document = SQLiteLedger(args.db).get_document("models", args.id)
        if document is None:
            parser.error(f"model card not found: {args.id}")
        print(json.dumps(document, ensure_ascii=False, allow_nan=False))
        return 0

    password = None
    if args.password_env:
        password = os.environ.get(args.password_env)
        if password is None:
            parser.error(f"environment variable {args.password_env} is not set")
    config = MQTTConfig(
        host=args.host,
        port=args.port,
        topics=tuple(args.topic),
        client_id=args.client_id,
        qos=args.qos,
        protocol=args.protocol,
        max_payload_bytes=args.max_payload_bytes,
        max_raw_records=args.max_raw_records,
        max_total_raw_payload_bytes=args.max_total_raw_payload_bytes,
        username=args.username,
        password=password,
        tls=args.tls,
        ca_certs=args.ca_certs,
    )
    ingress = MQTTIngress(config, SQLiteLedger(args.db))
    try:
        ingress.run_forever()
    except KeyboardInterrupt:
        ingress.client.disconnect()
        return 130
    return 0


def _analysis_summary(outcome: BatchJobResult) -> dict:
    return {
        "report_id": outcome.persisted.report_id,
        "raw_records": outcome.analyzed.raw_count + len(outcome.raw_decode_errors),
        "decoded_measurements": outcome.analyzed.raw_count,
        "raw_decode_errors": len(outcome.raw_decode_errors),
        "rejected_measurements": len(outcome.analyzed.rejected),
        "rule_labels": len(outcome.persisted.label_ids),
        "streams": [
            {"meter_id": stream.stream.meter_id, "utility": stream.stream.utility.value,
             "metric": stream.stream.metric, "status": stream.status}
            for stream in outcome.analyzed.streams
        ],
    }


if __name__ == "__main__":
    raise SystemExit(main())

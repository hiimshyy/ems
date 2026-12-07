"""``ems-ai baseline-run``: one command from a Tram Tong snapshot to the evidence set.

It runs cleaning, buckets, detector, grouping and the false-alarm report once and
writes, into a new directory:

    events.jsonl      ems-event-v1 records (may hold measured values in evidence.peak)
    dq-events.jsonl   ems-dq-event-v1 records
    fa_report.json    counts, tags and review metrics, no measured value
    fa_report.md      the same, short, in Vietnamese
    manifest.json     what produced them: commit, input and config SHA-256, command,
                      output SHA-256, timings, peak memory (Linux) and counts

Same input, configuration and commit give the same four result files byte for
byte; the manifest also carries timings, so it differs between runs. Caps are
required, nothing is overwritten, nothing is printed except counts and hashes.
"""
from __future__ import annotations

import json
from hashlib import sha256
import platform
import subprocess
import time
from pathlib import Path

MANIFEST_VERSION = "baseline-manifest-v1"


def peak_ram_kb() -> int | None:
    """Peak resident memory (VmHWM) of this process in kB; None where /proc is not available."""
    try:
        for line in Path("/proc/self/status").read_text(encoding="ascii").splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except (OSError, ValueError):
        return None
    return None


def git_dirty(repo: str | Path) -> bool | None:
    done = subprocess.run(["git", "-C", str(repo), "status", "--porcelain", "--untracked-files=no"],
                          capture_output=True, text=True, check=False)
    return bool(done.stdout.strip()) if done.returncode == 0 else None


def _sha256_bytes(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


def run_cli(args, parser) -> int:
    from .fa_report import ReviewError, build_fa_report, load_reviews, run_v0_profile, write_report_files
    from .pipeline_config import ConfigError, load_pipeline_config
    from .tramtong_events import write_jsonl
    from .tramtong_pipeline import default_tags_fn, git_head, run_csv_pipeline, schema_problems

    started = time.perf_counter()
    if not args.csv.is_file():
        parser.error(f"CSV does not exist: {args.csv}")
    if args.reviews is not None and args.max_review_lines is None:
        parser.error("--max-review-lines is required with --reviews")
    if isinstance(args.min_day_coverage_hours, bool) or not 0 < args.min_day_coverage_hours <= 24:
        parser.error("--min-day-coverage-hours must be in (0, 24]")
    out = args.out_dir
    if out.exists() and any(out.iterdir()):
        parser.error(f"output directory is not empty: {out}")
    try:
        cfg = load_pipeline_config(args.config)
        version = args.pipeline_version or git_head(Path.cwd())
        dirty = git_dirty(Path.cwd())
        tagger = default_tags_fn()
        result = run_csv_pipeline(args.csv, cfg, max_rows=args.max_rows, pipeline_version=version,
                                  tags_fn=tagger)
        problems = schema_problems(result)
        if problems:
            parser.error(f"generated records violate their schema, nothing written: {problems[:3]}")
        tags_by_key = {i.event_key: tagger(i, result.stats, result.buckets) for i in result.incidents}
        reviews = (load_reviews(args.reviews, {i.event_key for i in result.incidents if i.reportable},
                                max_lines=args.max_review_lines) if args.reviews else [])
        v0_started = time.perf_counter()
        v0 = run_v0_profile(str(args.csv), max_rows=args.max_rows) if args.with_v0 else None
        v0_seconds = round(time.perf_counter() - v0_started, 3)
    except (ConfigError, ReviewError, ValueError, KeyError, RuntimeError) as exc:
        parser.error(str(exc))
    report = build_fa_report(result, min_day_coverage_hours=args.min_day_coverage_hours, v0=v0,
                             reviews=reviews, tags_by_key=tags_by_key, pipeline_version=version)
    out.mkdir(parents=True, exist_ok=True)
    try:
        outputs = {
            "events.jsonl": write_jsonl(out / "events.jsonl", result.events, max_records=args.max_events),
            "dq-events.jsonl": write_jsonl(out / "dq-events.jsonl", result.dq_events,
                                           max_records=args.max_events),
        }
        outputs.update(write_report_files(report, out))
    except (FileExistsError, ValueError) as exc:
        parser.error(str(exc))
    counts = result.counts()
    manifest = {
        "manifest_version": MANIFEST_VERSION,
        "pipeline_version": version,
        "worktree_dirty": dirty,
        "command": ["ems-ai", *getattr(args, "raw_argv", ["baseline-run"])],
        "arguments": {
            "csv_name": args.csv.name, "config_name": args.config.name, "max_rows": args.max_rows,
            "max_events": args.max_events, "min_day_coverage_hours": args.min_day_coverage_hours,
            "with_v0": bool(args.with_v0), "reviews": args.reviews.name if args.reviews else None,
        },
        "input": {"sha256": result.input_sha256, "rows_read": result.stats.rows_read},
        "config": {"sha256": cfg.sha256, "file_sha256": _sha256_bytes(args.config),
                   "config_id": cfg.config_id},
        "outputs_sha256": outputs,
        "detections_sha256": result.detections_sha256,
        "counts": counts,
        "environment": {"python": platform.python_version(), "platform": platform.system()},
        "timings_seconds": {**result.seconds, "v0_profile": v0_seconds if args.with_v0 else None,
                            "wall_total": round(time.perf_counter() - started, 3)},
        "peak_ram_kb": peak_ram_kb(),
        "exit_code": 0,
    }
    with open(out / "manifest.json", "xb") as handle:
        handle.write((json.dumps(manifest, sort_keys=True, ensure_ascii=False, indent=2,
                                 allow_nan=False) + "\n").encode("utf-8"))
    print(json.dumps({"manifest": str(out / "manifest.json"), "outputs_sha256": outputs,
                      "events": counts["events"], "dq_events": counts["dq_events"],
                      "incidents_reportable": counts["incidents_reportable"],
                      "wall_total_seconds": manifest["timings_seconds"]["wall_total"]}, sort_keys=True))
    return 0

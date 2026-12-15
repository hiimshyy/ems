# AGENTS.md

## Project

EMS AI Engine (`ems-ai-engine`, Python ≥3.10) — a bounded PoC of edge analytics for electric/water/gas time series on a Jetson Orin Nano Super. A gateway publishes MQTT to the Jetson; this engine captures raw payloads into SQLite, then pages them through schema checks (L1), features/metrics (L2), anomaly/forecast/condition analysis, and labels/reviews (L3). Core uses stdlib only; `paho-mqtt` is an optional extra (`[mqtt]`) needed solely for `capture`.

**Language split:** code, docstrings, and tests are English; README and `docs/*.md` are Vietnamese. Keep that split.

Git repository with `origin` = `github.com/hiimshyy/ems` (branch `main`). Bot work goes on `bot/ems-*` branches pushed for review; `main` is merged by the owner only. Measured data (`data/*.csv`, `*.sqlite`), build/temp artifacts, `.agents/`, and `.claude/` are gitignored; never commit captured measurements. `.gitattributes` forces LF for `*.sh` so scripts run on the Jetson.

## Commands

The dev environment is managed by **uv** (`.python-version` pins Python 3.10 to match JetPack 6 and the Dockerfile; `uv.lock` pins `paho-mqtt`). Do not use bare `pip install` into the project.

```sh
uv sync --extra mqtt                                  # create/update .venv (editable install)
uv run python -m unittest discover -s tests -v        # full test suite
uv run python -m unittest tests.test_storage -v       # single module
$env:EMS_DATA_DIR="<folder with the real CSVs>"       # optional, read-only: runs the tests that need gitignored data
uv run ems-ai baseline-run --help                     # Tram Tong snapshot -> events, dq events, fa report, manifest
uv run ems-ai --help                                  # CLI entry point
uv build --wheel --out-dir dist/jetson-capture        # wheel for Jetson deployment
```

No lint, typecheck, or formatter is configured. Tests are `unittest` (not pytest); each test file does `sys.path.insert(0, .../src)` itself. `[tool.uv] link-mode = "copy"` is set because the uv cache (C:) and workspace (D:, OneDrive) are on different drives.

## Layout

- `src/ems_ai/` — the whole package. `mqtt_adapter.py`/`storage.py` (L0 ingress), `decode_worker.py` (L1), `quality_worker.py`, `pipeline.py`/`contract.py` (normalize), `anomaly.py`, `forecast.py`, `condition.py`, `incremental_baseline.py`, `batch_job.py`/`watch_job.py`/`report_store.py`, `result_projection.py`/`delivery_outbox.py`, Tram Tong event chain (`pipeline_config.py`, `cleaning.py`, `tramtong_buckets.py`, `bucket_detector.py`, `tramtong_incidents.py`, `tramtong_events.py`, `tramtong_tags.py`, `fa_report.py`, `baseline_run.py`; see `docs/TRAMTONG_EVENT_PIPELINE.md`), `operator_review.py`/`observation_review.py`, `dataset*.py`/`features.py`, `cli.py`.
- `tests/` — unittest suite; fixtures live in `src/ems_ai/fixtures/`.
- `docs/` — draft contracts and design docs (see below).
- `scripts/` — `export_l0_csv.py`, `mqtt_connect_probe.py` (prompts for password), `jetson_offline_validate.sh` (cannot run on this Windows host).
- `examples/synthetic-config.json` — synthetic fixture config; every value in it is illustrative, never operational.
- `examples/tramtong-pipeline*.json` — Tram Tong pipeline configuration proposals (15-minute and spec 60-second variants); proposals, not operator-approved limits. `docs/*.schema.json` — draft `ems-event-v1` / `ems-dq-event-v1`.
- `data/`, `benchmarks/`, `build/`, `dist/` — run artifacts; `*.sqlite` is gitignored.

## Architecture rules that matter for edits

- **L0 is immutable.** Raw MQTT bytes + topic/QoS/retained/DUP metadata are stored before QoS 1/2 ACK and never rewritten. Everything downstream is derived and re-derivable.
- **Bounded processing is a design invariant.** Every CLI command and worker takes explicit caps (`--max-records`, `--max-payload-bytes`, `--max-total-*-bytes`, `--max-pages`). Never add an unbounded read, a "sensible default" limit, or silent truncation — exceed limits must stop with an error.
- **Workers advance by cursor in one atomic transaction** (decode → `worker_l1`, quality → `worker_quality_events`, watch checkpoint, outbox). Cursor and writes commit together or not at all; replays must be idempotent by ID.
- **Separation of concerns:** data-quality/missing-data states (`insufficient_data`, `data_quality`, decode errors) are distinct from operational anomalies. Rule-generated labels are provisional; only independently reviewed labels count for evaluation. L3 review docs are immutable.
- **Forecast domains:** streams declare `signed` or `nonnegative`; out-of-domain forecasts are flagged `out_of_domain` and kept as-is — never clamp to 0.
- **The Tram Tong pipeline has no defaults in code.** Every cleaning, bucket, detector and grouping parameter comes from the JSON config; a missing or unknown key stops with `ConfigError`. `counter_max_power_kw` is 80 kW in both example configs (set by the owner on 2026-12-15, replacing the 2000 kW placeholder); the basis (CT, meter rating or measured load) is not recorded yet. Cleaning is shared by the CSV and L1 routes; backlog rows are never scored, and a repeated or earlier timestamp is dropped and counted (`duplicate_timestamp`) by every reader. Event output is deterministic (`detected_at` = end of the processed data) and never overwrites a file.
- Reports snapshot config + module hashes + schema versions. CLI changes and SQLite write mechanics deliberately do **not** change the analysis hash; only decode/analysis modules do.

## Safety and operational gotchas

- **Never print or persist measured values.** `profile` reports schema structure only; reports keep only `raw_event_id`/hash/error code for rejected payloads. Topic and field names can also be sensitive when sharing.
- **Credentials:** MQTT passwords come from an env var via `--password-env`, never on the command line, never stored in the workspace.
- MQTT dev client ID is `NDCR2487`. Do **not** use the older `NDCR248` (may hold a live session). Protocol is MQTT 3.1.1 only; `--protocol`, `--qos`, and `--tls/--no-tls` are always explicit.
- Ingest is **not exactly-once**: duplicates may exist in L0; the `DUP` flag is kept for investigation, never used to drop messages.
- Result JSON (`draft-1` from `events`/`result_projection.py`) is an internal PoC projection, not an approved EMS contract. The outbox has no sender and no real ACK yet.
- `benchmark` reads `VmRSS`/`VmHWM` from `/proc/self/status` — Linux only; RAM numbers are `null` elsewhere. Dev host is Windows; Jetson numbers must be measured on-device.
- Tests that need the real CSVs skip with a message unless `EMS_DATA_DIR` points at them; they only read. Test fixtures for the Tram Tong chain are invented (`tests/synthetic_tramtong.py`).
- `watch` re-analyzes the whole finite snapshot per poll — it is not a streaming worker; `incremental_baseline.py` is not yet wired into it.

## Docs to read before changing sensitive areas

- `docs/DECISIONS.md` — confirmed requirements vs. PoC assumptions; read first for any design question.
- `docs/MQTT_CONTRACT_DRAFT.md` — payload/topic contract (draft; real register map still pending).
- `docs/RESULT_CONTRACT_DRAFT.md` — before touching `result_projection.py`/outbox.
- `docs/INCREMENTAL_WORKER_DESIGN.md` — before touching `watch_job.py`/worker state.
- `docs/OPERATOR_REVIEW_DRAFT.md` — before touching L3 review/evaluation flows.
- `docs/REQUIREMENTS_TRACEABILITY.md` — what is tested vs. still unverified.

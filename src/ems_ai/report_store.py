"""Persist analytics results and rule labels separately from immutable L0."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
from typing import Any, Mapping, Sequence

from . import __version__
from .engine import EngineConfig, EngineResult, config_to_jsonable
from .storage import DocumentInput, SQLiteLedger


REPORT_SCHEMA_VERSION = "1"
ANALYSIS_SOURCE_FILES = (
    "anomaly.py",
    "condition.py",
    "config.py",
    "contract.py",
    "engine.py",
    "forecast.py",
    "ledger_adapter.py",
    "pipeline.py",
)


@dataclass(frozen=True)
class PersistedReport:
    report_id: str
    label_ids: tuple[str, ...]


def _content_id(body: Mapping[str, Any]) -> str:
    canonical = json.dumps(body, sort_keys=True, ensure_ascii=False,
                           separators=(",", ":"), allow_nan=False)
    return sha256(canonical.encode("utf-8")).hexdigest()


def engine_code_hash() -> str:
    """Hash code that defines L0 decoding and L1/L2/AI report values.

    CLI, storage transactions, offline fixtures and the EMS result projection
    do not affect this hash. A report serialization change must instead bump
    REPORT_SCHEMA_VERSION so its immutable artifact gets a new identity.
    """
    digest = sha256()
    for name in ANALYSIS_SOURCE_FILES:
        path = Path(__file__).parent / name
        digest.update(path.name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def persist_report(
    ledger: SQLiteLedger,
    result: EngineResult,
    *,
    config: EngineConfig,
    decoder_version: str,
    raw_event_ids: Sequence[str],
    raw_decode_errors: Sequence[Mapping[str, str]] = (),
) -> PersistedReport:
    """Append a reproducible result snapshot and provisional L3 rule labels.

    Identical reruns are idempotent. A backfill or rule change creates a new
    document rather than overwriting L0, earlier results, or earlier labels.
    """

    if not decoder_version or decoder_version.strip() != decoder_version:
        raise ValueError("decoder_version must be a nonempty, trimmed string")
    document = {
        "report_schema_version": REPORT_SCHEMA_VERSION,
        "engine_version": __version__,
        "engine_code_hash": engine_code_hash(),
        "engine_code_hash_scope": list(ANALYSIS_SOURCE_FILES),
        "decoder_version": decoder_version,
        "config": config_to_jsonable(config),
        "input_event_ids": list(raw_event_ids),
        "raw_decode_errors": [dict(item) for item in raw_decode_errors],
        "analysis": result.to_jsonable(),
    }
    report_id = _content_id(document)
    records = [DocumentInput("results", report_id, document)]
    label_ids: list[str] = []
    for label in document["analysis"]["labels"]:
        label_doc = {**label, "provenance": "auto_rule", "report_id": report_id}
        label_id = _content_id(label_doc)
        records.append(DocumentInput("labels", label_id, label_doc))
        label_ids.append(label_id)
    ledger.append_documents_batch(records, max_records=len(records))
    return PersistedReport(report_id, tuple(label_ids))

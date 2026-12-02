"""Durable, transport-neutral staging of draft AI results for EMS review.

This module does not send to EMS. Topic/API, authentication, lifecycle and ACK
semantics remain an integration contract decision.
"""

from __future__ import annotations

from hashlib import sha256

from .result_projection import PROJECTION_VERSION, project_report
from .storage import InsertOutcome, SQLiteLedger


def queue_report(ledger: SQLiteLedger, report_id: str) -> InsertOutcome:
    """Stage one complete report projection with a deterministic delivery ID.

    Requeueing the same report is idempotent. Changing projection contents
    without changing PROJECTION_VERSION causes an immutable conflict, which
    prevents silently replacing a previously staged envelope.
    """
    if not isinstance(report_id, str) or not report_id or report_id.strip() != report_id:
        raise ValueError("report_id must be a nonempty, trimmed string")
    report = ledger.get_document("results", report_id)
    if report is None:
        raise ValueError(f"report {report_id!r} does not exist")
    projected = project_report(report_id, report)
    delivery_id = sha256(f"{PROJECTION_VERSION}\0{report_id}".encode("utf-8")).hexdigest()
    return ledger.enqueue_delivery(delivery_id, report_id, PROJECTION_VERSION, projected)

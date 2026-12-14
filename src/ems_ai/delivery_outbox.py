"""Durable, transport-neutral staging of draft AI results for EMS review.

This module does not send to EMS. Topic/API, authentication, lifecycle and ACK
semantics remain an integration contract decision.
"""

from __future__ import annotations

from hashlib import sha256
from typing import Mapping, Sequence

from .result_projection import PROJECTION_VERSION, project_report
from .storage import ImmutableConflict, InsertOutcome, SQLiteLedger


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


EVENT_PROJECTION_VERSION = "ems-event-v1"


def queue_events(ledger: SQLiteLedger,
                 events: Sequence[Mapping[str, object]]) -> dict[str, object]:
    """Stage ``ems-event-v1`` records with a delivery ID of (event_key, revision).

    The ID does not depend on the run, and `report_id` is the `event_key`, so
    staging the same events again inserts nothing. A record with the same key and revision but different content is
    reported under ``conflicts`` and left out: it needs a new revision, never a
    silent replacement. Sending and ACK are not implemented (no EMS contract).
    """
    inserted = repeated = 0
    conflicts: list[str] = []
    for event in events:
        key, revision = event["event_key"], event["revision"]
        delivery_id = sha256(f"{EVENT_PROJECTION_VERSION}\0{key}\0{revision}".encode("utf-8")).hexdigest()
        try:
            outcome = ledger.enqueue_delivery(delivery_id, str(key), EVENT_PROJECTION_VERSION, event)
        except ImmutableConflict:
            conflicts.append(delivery_id)
            continue
        if outcome.inserted:
            inserted += 1
        else:
            repeated += 1
    return {"inserted": inserted, "repeated": repeated, "conflicts": conflicts}
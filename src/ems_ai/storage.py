"""Append-only local ledger for EMS payloads, labels, results, and metadata.

This is a PoC storage adapter. Retention, ownership of long-term history, and
replication are decisions for the EMS integration contract. MQTT payload bytes
are retained exactly as received, so labels can be regenerated without changing
the L0 record.
"""

from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any, Iterator, Mapping
from uuid import uuid4


DOCUMENT_LAYERS = frozenset({"labels", "results", "models"})


@dataclass(frozen=True)
class InsertOutcome:
    identifier: str
    inserted: bool


@dataclass(frozen=True)
class RawRecord:
    event_id: str
    received_at: datetime
    payload: bytes
    topic: str
    qos: int
    retained: bool
    dup: bool | None = None


@dataclass(frozen=True)
class RawInput:
    payload: bytes | str
    event_id: str | None = None
    topic: str = ""
    qos: int = 0
    retained: bool = False
    dup: bool | None = None


@dataclass(frozen=True)
class RawSnapshot:
    high_watermark: int
    record_count: int
    total_payload_bytes: int
    largest_payload_bytes: int


@dataclass(frozen=True)
class RawUsage:
    record_count: int
    total_payload_bytes: int


@dataclass(frozen=True)
class RawPageItem:
    rowid: int
    record: RawRecord


@dataclass(frozen=True)
class RawPage:
    items: tuple[RawPageItem, ...]
    next_after_rowid: int
    through_rowid: int
    total_payload_bytes: int
    has_more: bool


@dataclass(frozen=True)
class DocumentRecord:
    layer: str
    doc_id: str
    created_at: datetime
    body: dict[str, Any]


@dataclass(frozen=True)
class DocumentInput:
    layer: str
    doc_id: str
    body: Mapping[str, Any]


@dataclass(frozen=True)
class WorkerStateUpdate:
    stream_key: str
    state_version: str
    body: Mapping[str, Any]


@dataclass(frozen=True)
class WorkerL1Input:
    raw_rowid: int
    raw_event_id: str
    status: str
    body: Mapping[str, Any]


@dataclass(frozen=True)
class WorkerL1Record:
    raw_rowid: int
    raw_event_id: str
    status: str
    body: dict[str, Any]


@dataclass(frozen=True)
class WorkerL1Page:
    items: tuple[WorkerL1Record, ...]
    next_after_rowid: int
    through_rowid: int
    total_body_bytes: int
    has_more: bool


@dataclass(frozen=True)
class WorkerQualityEventInput:
    raw_event_id: str
    code: str
    body: Mapping[str, Any]


@dataclass(frozen=True)
class WorkerQualityEvent:
    raw_event_id: str
    code: str
    body: dict[str, Any]


@dataclass(frozen=True)
class DeliveryInput:
    delivery_id: str
    report_id: str
    projection_version: str
    body: Mapping[str, Any]


@dataclass(frozen=True)
class WorkerCheckpoint:
    worker_key: str
    cursor_rowid: int


@dataclass(frozen=True)
class WorkerState:
    stream_key: str
    state_version: str
    body: dict[str, Any]


@dataclass(frozen=True)
class DeliveryEnvelope:
    delivery_id: str
    report_id: str
    projection_version: str
    created_at: datetime
    body: dict[str, Any]


@dataclass(frozen=True)
class WatchCheckpoint:
    checkpoint_key: str
    high_watermark: int
    report_id: str


class ImmutableConflict(ValueError):
    """An identifier already exists with different content."""


class WorkerCursorConflict(ValueError):
    """Another worker already advanced this checkpoint."""


class SQLiteLedger:
    """Small durable store with append-only semantics at the application API.

    `event_id` should be a stable source message ID when one is available.
    Otherwise a new UUID preserves every delivery; byte-identical messages may
    be legitimate measurements until the EMS/gateway contract says otherwise.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as conn:
            with conn:
                conn.executescript(
                    """
                    BEGIN IMMEDIATE;
                    CREATE TABLE IF NOT EXISTS raw_events (
                        event_id TEXT PRIMARY KEY,
                        received_at TEXT NOT NULL,
                        payload BLOB NOT NULL,
                        topic TEXT NOT NULL,
                        qos INTEGER NOT NULL,
                        retained INTEGER NOT NULL,
                        dup INTEGER CHECK(dup IN (0, 1) OR dup IS NULL)
                    );
                    CREATE TABLE IF NOT EXISTS documents (
                        layer TEXT NOT NULL CHECK(layer IN ('labels','results','models')),
                        doc_id TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        body TEXT NOT NULL,
                        PRIMARY KEY (layer, doc_id)
                    );
                    CREATE INDEX IF NOT EXISTS idx_raw_received_at
                        ON raw_events(received_at);
                    CREATE TABLE IF NOT EXISTS raw_usage (
                        singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                        record_count INTEGER NOT NULL CHECK(record_count >= 0),
                        total_payload_bytes INTEGER NOT NULL CHECK(total_payload_bytes >= 0)
                    );
                    CREATE TABLE IF NOT EXISTS raw_max_payload (
                        singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                        largest_payload_bytes INTEGER NOT NULL CHECK(largest_payload_bytes >= 0)
                    );
                    CREATE TRIGGER IF NOT EXISTS raw_events_count_insert
                        AFTER INSERT ON raw_events
                        BEGIN
                            UPDATE raw_usage SET
                                record_count = record_count + 1,
                                total_payload_bytes = total_payload_bytes + LENGTH(NEW.payload)
                            WHERE singleton = 1;
                        END;
                    CREATE TRIGGER IF NOT EXISTS raw_events_max_insert
                        AFTER INSERT ON raw_events
                        BEGIN
                            UPDATE raw_max_payload SET
                                largest_payload_bytes = MAX(largest_payload_bytes, LENGTH(NEW.payload))
                            WHERE singleton = 1;
                        END;
                    CREATE TRIGGER IF NOT EXISTS raw_events_no_update
                        BEFORE UPDATE ON raw_events
                        BEGIN SELECT RAISE(ABORT, 'raw_events are immutable'); END;
                    CREATE TRIGGER IF NOT EXISTS raw_events_no_delete
                        BEFORE DELETE ON raw_events
                        BEGIN SELECT RAISE(ABORT, 'raw_events are immutable'); END;
                    CREATE INDEX IF NOT EXISTS idx_documents_layer_created
                        ON documents(layer, created_at);
                    CREATE TABLE IF NOT EXISTS delivery_outbox (
                        delivery_id TEXT PRIMARY KEY,
                        report_id TEXT NOT NULL,
                        projection_version TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        body TEXT NOT NULL,
                        acknowledged_at TEXT,
                        external_receipt TEXT
                    );
                    CREATE INDEX IF NOT EXISTS idx_delivery_pending
                        ON delivery_outbox(acknowledged_at, created_at);
                    CREATE TABLE IF NOT EXISTS watch_checkpoints (
                        checkpoint_key TEXT PRIMARY KEY,
                        high_watermark INTEGER NOT NULL CHECK(high_watermark > 0),
                        report_id TEXT NOT NULL,
                        committed_at TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS worker_checkpoints (
                        worker_key TEXT PRIMARY KEY,
                        cursor_rowid INTEGER NOT NULL CHECK(cursor_rowid > 0),
                        committed_at TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS worker_states (
                        worker_key TEXT NOT NULL,
                        stream_key TEXT NOT NULL,
                        state_version TEXT NOT NULL,
                        body TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        PRIMARY KEY(worker_key, stream_key)
                    );
                    CREATE TABLE IF NOT EXISTS worker_l1 (
                        worker_key TEXT NOT NULL,
                        raw_rowid INTEGER NOT NULL CHECK(raw_rowid > 0),
                        raw_event_id TEXT NOT NULL,
                        status TEXT NOT NULL CHECK(status IN ('accepted','rejected')),
                        body TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        PRIMARY KEY(worker_key, raw_event_id),
                        UNIQUE(worker_key, raw_rowid)
                    );
                    CREATE INDEX IF NOT EXISTS idx_worker_l1_page
                        ON worker_l1(worker_key, raw_rowid);
                    CREATE TRIGGER IF NOT EXISTS worker_l1_no_update
                        BEFORE UPDATE ON worker_l1
                        BEGIN SELECT RAISE(ABORT, 'worker_l1 is immutable'); END;
                    CREATE TRIGGER IF NOT EXISTS worker_l1_no_delete
                        BEFORE DELETE ON worker_l1
                        BEGIN SELECT RAISE(ABORT, 'worker_l1 is immutable'); END;
                    CREATE TABLE IF NOT EXISTS worker_quality_events (
                        worker_key TEXT NOT NULL,
                        raw_event_id TEXT NOT NULL,
                        code TEXT NOT NULL,
                        body TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        PRIMARY KEY(worker_key, raw_event_id, code)
                    );
                    CREATE INDEX IF NOT EXISTS idx_worker_quality_event
                        ON worker_quality_events(worker_key, raw_event_id);
                    CREATE TRIGGER IF NOT EXISTS worker_quality_events_no_update
                        BEFORE UPDATE ON worker_quality_events
                        BEGIN SELECT RAISE(ABORT, 'worker_quality_events are immutable'); END;
                    CREATE TRIGGER IF NOT EXISTS worker_quality_events_no_delete
                        BEFORE DELETE ON worker_quality_events
                        BEGIN SELECT RAISE(ABORT, 'worker_quality_events are immutable'); END;
                    CREATE TRIGGER IF NOT EXISTS delivery_payload_no_update
                        BEFORE UPDATE ON delivery_outbox
                        WHEN NEW.report_id != OLD.report_id
                          OR NEW.projection_version != OLD.projection_version
                          OR NEW.body != OLD.body
                        BEGIN SELECT RAISE(ABORT, 'delivery payload is immutable'); END;
                    INSERT INTO raw_usage(singleton, record_count, total_payload_bytes)
                        SELECT 1,
                            (SELECT COUNT(*) FROM raw_events),
                            (SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM raw_events)
                        WHERE NOT EXISTS (SELECT 1 FROM raw_usage WHERE singleton = 1);
                    INSERT INTO raw_max_payload(singleton, largest_payload_bytes)
                        SELECT 1,
                            (SELECT COALESCE(MAX(LENGTH(payload)), 0) FROM raw_events)
                        WHERE NOT EXISTS (SELECT 1 FROM raw_max_payload WHERE singleton = 1);
                    COMMIT;
                    """
                )
                conn.execute("BEGIN IMMEDIATE")
                columns = {row[1] for row in conn.execute("PRAGMA table_info(raw_events)")}
                if "dup" not in columns:
                    conn.execute(
                        "ALTER TABLE raw_events ADD COLUMN dup INTEGER "
                        "CHECK(dup IN (0, 1) OR dup IS NULL)"
                    )

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=10.0)
        conn.execute("PRAGMA busy_timeout=10000")
        return conn

    @staticmethod
    def _now() -> str:
        return datetime.now(timezone.utc).isoformat()

    def append_raw(
        self,
        payload: bytes | str,
        event_id: str | None = None,
        *,
        topic: str = "",
        qos: int = 0,
        retained: bool = False,
        dup: bool | None = None,
        max_raw_records: int | None = None,
        max_total_raw_payload_bytes: int | None = None,
    ) -> InsertOutcome:
        data = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        if qos not in (0, 1, 2):
            raise ValueError("qos must be 0, 1, or 2")
        if dup is not None and not isinstance(dup, bool):
            raise ValueError("dup must be boolean or None")
        identifier = event_id if event_id is not None else uuid4().hex
        if not identifier.strip():
            raise ValueError("event_id must not be empty")
        for name, limit in (("max_raw_records", max_raw_records),
                            ("max_total_raw_payload_bytes", max_total_raw_payload_bytes)):
            if limit is not None and (
                isinstance(limit, bool) or not isinstance(limit, int) or limit < 1
            ):
                raise ValueError(f"{name} must be a positive integer")
        with closing(self._connect()) as conn:
            with conn:
                if max_raw_records is not None or max_total_raw_payload_bytes is not None:
                    conn.execute("BEGIN IMMEDIATE")
                    existing = conn.execute(
                        "SELECT payload, topic, qos, retained FROM raw_events WHERE event_id = ?",
                        (identifier,),
                    ).fetchone()
                    if existing is not None:
                        if existing != (data, topic, qos, int(retained)):
                            raise ImmutableConflict(f"Raw event ID {identifier!r} has different content")
                        return InsertOutcome(identifier, False)
                    usage = conn.execute(
                        "SELECT record_count, total_payload_bytes FROM raw_usage WHERE singleton = 1"
                    ).fetchone()
                    if usage is None:
                        raise RuntimeError("raw usage counter is missing")
                    if max_raw_records is not None and usage[0] + 1 > max_raw_records:
                        raise ValueError("L0 would exceed configured max_raw_records")
                    if (max_total_raw_payload_bytes is not None
                            and usage[1] + len(data) > max_total_raw_payload_bytes):
                        raise ValueError("L0 would exceed configured max_total_raw_payload_bytes")
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO raw_events"
                    "(event_id, received_at, payload, topic, qos, retained, dup) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (identifier, self._now(), data, topic, qos, int(retained),
                     int(dup) if dup is not None else None),
                )
                if cursor.rowcount == 0:
                    existing = conn.execute(
                        "SELECT payload, topic, qos, retained FROM raw_events WHERE event_id = ?",
                        (identifier,),
                    ).fetchone()
                    if existing is None or existing != (data, topic, qos, int(retained)):
                        raise ImmutableConflict(f"Raw event ID {identifier!r} has different content")
                return InsertOutcome(identifier, cursor.rowcount == 1)

    def append_raw_batch(
        self, records: list[RawInput] | tuple[RawInput, ...], *, max_records: int,
    ) -> tuple[InsertOutcome, ...]:
        """Append a pre-bounded offline batch atomically in one transaction.

        MQTT live ingress still uses `append_raw` so each QoS ACK follows its
        own durable commit. A conflicting ID rolls back this entire batch.
        """
        if isinstance(max_records, bool) or not isinstance(max_records, int) or max_records < 1:
            raise ValueError("max_records must be a positive integer")
        if not isinstance(records, (list, tuple)) or len(records) > max_records:
            raise ValueError("records must be a bounded list or tuple")
        prepared = []
        for record in records:
            if not isinstance(record, RawInput):
                raise ValueError("every batch record must be RawInput")
            if not isinstance(record.payload, (bytes, str)):
                raise ValueError("payload must be bytes or str")
            data = record.payload.encode("utf-8") if isinstance(record.payload, str) else record.payload
            identifier = record.event_id if record.event_id is not None else uuid4().hex
            if not isinstance(identifier, str) or not identifier.strip():
                raise ValueError("event_id must not be empty")
            if isinstance(record.qos, bool) or record.qos not in (0, 1, 2):
                raise ValueError("qos must be 0, 1, or 2")
            if not isinstance(record.topic, str) or not isinstance(record.retained, bool):
                raise ValueError("topic and retained have invalid types")
            if record.dup is not None and not isinstance(record.dup, bool):
                raise ValueError("dup must be boolean or None")
            prepared.append((identifier, bytes(data), record.topic, record.qos,
                             int(record.retained), int(record.dup) if record.dup is not None else None))
        outcomes: list[InsertOutcome] = []
        with closing(self._connect()) as conn:
            with conn:
                for identifier, data, topic, qos, retained, dup in prepared:
                    cursor = conn.execute(
                        "INSERT OR IGNORE INTO raw_events"
                        "(event_id, received_at, payload, topic, qos, retained, dup) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (identifier, self._now(), data, topic, qos, retained, dup),
                    )
                    if cursor.rowcount == 0:
                        existing = conn.execute(
                            "SELECT payload, topic, qos, retained FROM raw_events WHERE event_id = ?",
                            (identifier,),
                        ).fetchone()
                        if existing != (data, topic, qos, retained):
                            raise ImmutableConflict(f"Raw event ID {identifier!r} has different content")
                    outcomes.append(InsertOutcome(identifier, cursor.rowcount == 1))
        return tuple(outcomes)

    def get_raw(self, event_id: str) -> RawRecord | None:
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT event_id, received_at, payload, topic, qos, retained, dup "
                "FROM raw_events WHERE event_id = ?",
                (event_id,),
            ).fetchone()
        if row is None:
            return None
        return RawRecord(row[0], datetime.fromisoformat(row[1]), row[2], row[3], row[4],
                         bool(row[5]), bool(row[6]) if row[6] is not None else None)

    def raw_snapshot(self) -> RawSnapshot:
        """Return one consistent SQL-statement view of L0 size and boundary."""
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT (SELECT COALESCE(MAX(rowid), 0) FROM raw_events), "
                "record_count, total_payload_bytes, largest_payload_bytes "
                "FROM raw_usage CROSS JOIN raw_max_payload"
            ).fetchone()
        assert row is not None
        return RawSnapshot(*(int(value) for value in row))

    def read_raw_page(
        self, *, after_rowid: int, through_rowid: int,
        max_records: int, max_total_payload_bytes: int,
    ) -> RawPage:
        """Read one bounded page within a previously captured L0 watermark.

        The cursor is a SQLite rowid, not an MQTT message ID. Callers persist it
        only after downstream state is durable. A payload larger than the page
        byte limit fails instead of being skipped. This API alone does not make
        anomaly, forecast, or condition inference incremental.
        """
        for name, value, minimum in (
            ("after_rowid", after_rowid, 0),
            ("through_rowid", through_rowid, 0),
            ("max_records", max_records, 1),
            ("max_total_payload_bytes", max_total_payload_bytes, 1),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
                raise ValueError(f"{name} must be an integer >= {minimum}")
        if after_rowid >= through_rowid:
            return RawPage((), after_rowid, through_rowid, 0, False)
        with closing(self._connect()) as conn:
            conn.execute("BEGIN")
            metadata = conn.execute(
                "SELECT rowid, LENGTH(payload) FROM raw_events "
                "WHERE rowid > ? AND rowid <= ? ORDER BY rowid LIMIT ?",
                (after_rowid, through_rowid, max_records + 1),
            ).fetchall()
            selected: list[int] = []
            total_bytes = 0
            for rowid, length in metadata[:max_records]:
                length = int(length)
                if total_bytes + length > max_total_payload_bytes:
                    if not selected:
                        raise ValueError("next L0 payload exceeds configured page byte limit")
                    break
                selected.append(int(rowid))
                total_bytes += length
            rows = [] if not selected else conn.execute(
                "SELECT rowid, event_id, received_at, payload, topic, qos, retained, dup "
                "FROM raw_events WHERE rowid > ? AND rowid <= ? ORDER BY rowid",
                (after_rowid, selected[-1]),
            ).fetchall()
        if [int(row[0]) for row in rows] != selected:
            raise RuntimeError("L0 page changed during read")
        items = tuple(
            RawPageItem(int(rowid), RawRecord(
                event_id, datetime.fromisoformat(received_at), payload,
                topic, qos, bool(retained), bool(dup) if dup is not None else None,
            ))
            for rowid, event_id, received_at, payload, topic, qos, retained, dup in rows
        )
        return RawPage(
            items, selected[-1] if selected else after_rowid, through_rowid,
            total_bytes, len(selected) < len(metadata),
        )

    def iter_raw(
        self, batch_size: int = 256, *, through_rowid: int | None = None
    ) -> Iterator[RawRecord]:
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
            raise ValueError("batch_size must be positive")
        if through_rowid is not None and (
            isinstance(through_rowid, bool) or not isinstance(through_rowid, int)
            or through_rowid < 0
        ):
            raise ValueError("through_rowid must be a nonnegative integer")
        if through_rowid is None:
            with closing(self._connect()) as conn:
                maximum = conn.execute("SELECT COALESCE(MAX(rowid), 0) FROM raw_events").fetchone()[0]
        else:
            maximum = through_rowid
        last_rowid = 0
        while last_rowid < maximum:
            with closing(self._connect()) as conn:
                rows = conn.execute(
                    "SELECT rowid, event_id, received_at, payload, topic, qos, retained, dup "
                    "FROM raw_events WHERE rowid > ? AND rowid <= ? "
                    "ORDER BY rowid LIMIT ?",
                    (last_rowid, maximum, batch_size),
                ).fetchall()
            if not rows:
                break
            for rowid, event_id, received_at, payload, topic, qos, retained, dup in rows:
                yield RawRecord(event_id, datetime.fromisoformat(received_at), payload,
                                topic, qos, bool(retained), bool(dup) if dup is not None else None)
                last_rowid = rowid

    def get_watch_checkpoint(self, checkpoint_key: str) -> WatchCheckpoint | None:
        if not isinstance(checkpoint_key, str) or not checkpoint_key or checkpoint_key.strip() != checkpoint_key:
            raise ValueError("checkpoint_key must be a nonempty, trimmed string")
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT high_watermark, report_id FROM watch_checkpoints WHERE checkpoint_key = ?",
                (checkpoint_key,),
            ).fetchone()
        return WatchCheckpoint(checkpoint_key, int(row[0]), row[1]) if row is not None else None

    def commit_watch_checkpoint(
        self, checkpoint_key: str, high_watermark: int, report_id: str,
    ) -> WatchCheckpoint:
        """Advance only after a persisted report (and optional outbox write).

        A crash before this transaction can replay work safely. A second worker
        cannot move the cursor backwards or attach two reports to one boundary.
        """
        if not isinstance(checkpoint_key, str) or not checkpoint_key or checkpoint_key.strip() != checkpoint_key:
            raise ValueError("checkpoint_key must be a nonempty, trimmed string")
        if isinstance(high_watermark, bool) or not isinstance(high_watermark, int) or high_watermark < 1:
            raise ValueError("high_watermark must be a positive integer")
        if not isinstance(report_id, str) or not report_id or report_id.strip() != report_id:
            raise ValueError("report_id must be a nonempty, trimmed string")
        with closing(self._connect()) as conn:
            with conn:
                report = conn.execute(
                    "SELECT 1 FROM documents WHERE layer = 'results' AND doc_id = ?",
                    (report_id,),
                ).fetchone()
                if report is None:
                    raise ValueError("watch checkpoint requires an existing report")
                row = conn.execute(
                    "SELECT high_watermark, report_id FROM watch_checkpoints WHERE checkpoint_key = ?",
                    (checkpoint_key,),
                ).fetchone()
                if row is not None:
                    existing = WatchCheckpoint(checkpoint_key, int(row[0]), row[1])
                    if existing.high_watermark > high_watermark:
                        return existing
                    if existing.high_watermark == high_watermark:
                        if existing.report_id != report_id:
                            raise ImmutableConflict("watch boundary has a different report")
                        return existing
                    conn.execute(
                        "UPDATE watch_checkpoints SET high_watermark = ?, report_id = ?, committed_at = ? "
                        "WHERE checkpoint_key = ?",
                        (high_watermark, report_id, self._now(), checkpoint_key),
                    )
                else:
                    conn.execute(
                        "INSERT INTO watch_checkpoints(checkpoint_key, high_watermark, report_id, committed_at) "
                        "VALUES (?, ?, ?, ?)",
                        (checkpoint_key, high_watermark, report_id, self._now()),
                    )
        return WatchCheckpoint(checkpoint_key, high_watermark, report_id)

    def get_worker_checkpoint(self, worker_key: str) -> WorkerCheckpoint | None:
        if not isinstance(worker_key, str) or not worker_key or worker_key.strip() != worker_key:
            raise ValueError("worker_key must be a nonempty, trimmed string")
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT cursor_rowid FROM worker_checkpoints WHERE worker_key = ?",
                (worker_key,),
            ).fetchone()
        return WorkerCheckpoint(worker_key, int(row[0])) if row is not None else None

    def get_worker_state(self, worker_key: str, stream_key: str) -> WorkerState | None:
        for name, value in (("worker_key", worker_key), ("stream_key", stream_key)):
            if not isinstance(value, str) or not value or value.strip() != value:
                raise ValueError(f"{name} must be a nonempty, trimmed string")
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT state_version, body FROM worker_states "
                "WHERE worker_key = ? AND stream_key = ?",
                (worker_key, stream_key),
            ).fetchone()
        return WorkerState(stream_key, row[0], json.loads(row[1])) if row is not None else None

    def get_worker_l1(self, worker_key: str, raw_event_id: str) -> WorkerL1Record | None:
        for name, value in (("worker_key", worker_key), ("raw_event_id", raw_event_id)):
            if not isinstance(value, str) or not value or value.strip() != value:
                raise ValueError(f"{name} must be a nonempty, trimmed string")
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT raw_rowid, status, body FROM worker_l1 "
                "WHERE worker_key = ? AND raw_event_id = ?",
                (worker_key, raw_event_id),
            ).fetchone()
        return (WorkerL1Record(int(row[0]), raw_event_id, row[1], json.loads(row[2]))
                if row is not None else None)

    def get_worker_quality_events(
        self, worker_key: str, raw_event_id: str,
    ) -> tuple[WorkerQualityEvent, ...]:
        for name, value in (("worker_key", worker_key), ("raw_event_id", raw_event_id)):
            if not isinstance(value, str) or not value or value.strip() != value:
                raise ValueError(f"{name} must be a nonempty, trimmed string")
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT code, body FROM worker_quality_events "
                "WHERE worker_key = ? AND raw_event_id = ? ORDER BY code",
                (worker_key, raw_event_id),
            ).fetchall()
        return tuple(WorkerQualityEvent(raw_event_id, code, json.loads(body))
                     for code, body in rows)

    def read_worker_l1_page(
        self, *, worker_key: str, after_rowid: int, through_rowid: int,
        max_records: int, max_total_body_bytes: int,
    ) -> WorkerL1Page:
        """Read a bounded L1 page without crossing its committed L0 cursor.

        Every L0 row in the selected range must have a materialized L1 record.
        A gap fails instead of silently treating an undecoded row as absent.
        The bound counts UTF-8 bytes of serialized L1 bodies, not Python RAM.
        """
        if not isinstance(worker_key, str) or not worker_key or worker_key.strip() != worker_key:
            raise ValueError("worker_key must be a nonempty, trimmed string")
        for name, value, minimum in (
            ("after_rowid", after_rowid, 0),
            ("through_rowid", through_rowid, 0),
            ("max_records", max_records, 1),
            ("max_total_body_bytes", max_total_body_bytes, 1),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
                raise ValueError(f"{name} must be an integer >= {minimum}")
        with closing(self._connect()) as conn:
            conn.execute("BEGIN")
            checkpoint = conn.execute(
                "SELECT cursor_rowid FROM worker_checkpoints WHERE worker_key = ?",
                (worker_key,),
            ).fetchone()
            committed = int(checkpoint[0]) if checkpoint is not None else 0
            if through_rowid > committed:
                raise ValueError("L1 page watermark exceeds committed decode cursor")
            if after_rowid >= through_rowid:
                return WorkerL1Page((), after_rowid, through_rowid, 0, False)
            metadata = conn.execute(
                "SELECT raw.rowid, raw.event_id, l1.raw_event_id, "
                "LENGTH(CAST(l1.body AS BLOB)) "
                "FROM raw_events AS raw LEFT JOIN worker_l1 AS l1 "
                "ON l1.worker_key = ? AND l1.raw_rowid = raw.rowid "
                "WHERE raw.rowid > ? AND raw.rowid <= ? "
                "ORDER BY raw.rowid LIMIT ?",
                (worker_key, after_rowid, through_rowid, max_records + 1),
            ).fetchall()
            selected: list[tuple[int, str]] = []
            total_bytes = 0
            for rowid, event_id, l1_event_id, length in metadata[:max_records]:
                if l1_event_id != event_id or length is None:
                    raise RuntimeError("L1 page has an undecoded L0 row")
                body_bytes = int(length)
                if total_bytes + body_bytes > max_total_body_bytes:
                    if not selected:
                        raise ValueError("next L1 body exceeds configured page byte limit")
                    break
                selected.append((int(rowid), event_id))
                total_bytes += body_bytes
            rows = [] if not selected else conn.execute(
                "SELECT raw_rowid, raw_event_id, status, body FROM worker_l1 "
                "WHERE worker_key = ? AND raw_rowid > ? AND raw_rowid <= ? "
                "ORDER BY raw_rowid",
                (worker_key, after_rowid, selected[-1][0]),
            ).fetchall()
        if [(int(row[0]), row[1]) for row in rows] != selected:
            raise RuntimeError("L1 page changed during read")
        items = tuple(WorkerL1Record(int(rowid), event_id, status, json.loads(body))
                      for rowid, event_id, status, body in rows)
        return WorkerL1Page(items, selected[-1][0] if selected else after_rowid,
                            through_rowid, total_bytes, len(selected) < len(metadata))

    def commit_worker_page(
        self, *, worker_key: str, expected_after_rowid: int, page: RawPage,
        state_updates: list[WorkerStateUpdate] | tuple[WorkerStateUpdate, ...],
        l1_records: list[WorkerL1Input] | tuple[WorkerL1Input, ...] = (),
        documents: list[DocumentInput] | tuple[DocumentInput, ...] = (),
        deliveries: list[DeliveryInput] | tuple[DeliveryInput, ...] = (),
        max_page_records: int, max_page_payload_bytes: int,
        max_output_records: int, max_total_body_bytes: int,
    ) -> WorkerCheckpoint:
        """Atomically store state, immutable outputs, outbox and L0 cursor.

        This only commits already computed page results. It does not determine
        event-time finalization or invoke models. The caller must namespace
        worker_key by its effective mapper/configuration and retain L0 for
        replay of late data.
        """
        if not isinstance(worker_key, str) or not worker_key or worker_key.strip() != worker_key:
            raise ValueError("worker_key must be a nonempty, trimmed string")
        if (isinstance(expected_after_rowid, bool) or not isinstance(expected_after_rowid, int)
                or expected_after_rowid < 0):
            raise ValueError("expected_after_rowid must be nonnegative")
        for name, value in (
            ("max_page_records", max_page_records),
            ("max_page_payload_bytes", max_page_payload_bytes),
            ("max_output_records", max_output_records),
            ("max_total_body_bytes", max_total_body_bytes),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be positive")
        if not isinstance(page, RawPage) or not page.items or len(page.items) > max_page_records:
            raise ValueError("page must be a nonempty bounded RawPage")
        if (page.next_after_rowid <= expected_after_rowid
                or page.next_after_rowid != page.items[-1].rowid
                or page.through_rowid < page.next_after_rowid):
            raise ValueError("page cursor or watermark is inconsistent")
        rowids = [item.rowid for item in page.items]
        if rowids != sorted(set(rowids)) or rowids[0] <= expected_after_rowid:
            raise ValueError("page rowids must increase after the expected cursor")
        if (page.total_payload_bytes != sum(len(item.record.payload) for item in page.items)
                or page.total_payload_bytes > max_page_payload_bytes):
            raise ValueError("page payload bytes exceed the configured limit")
        for name, values in (("state_updates", state_updates), ("l1_records", l1_records),
                             ("documents", documents), ("deliveries", deliveries)):
            if not isinstance(values, (list, tuple)):
                raise ValueError(f"{name} must be a bounded list or tuple")
        if len(state_updates) + len(l1_records) + len(documents) + len(deliveries) > max_output_records:
            raise ValueError("worker outputs exceed max_output_records")
        prepared_l1: list[tuple[int, str, str, str]] = []
        if l1_records and len(l1_records) != len(page.items):
            raise ValueError("L1 output must cover every raw item in the page")
        for item, raw_item in zip(l1_records, page.items):
            if (not isinstance(item, WorkerL1Input)
                    or item.raw_rowid != raw_item.rowid
                    or item.raw_event_id != raw_item.record.event_id
                    or item.status not in {"accepted", "rejected"}
                    or not isinstance(item.body, Mapping)):
                raise ValueError("L1 output must match the raw page in order")
            prepared_l1.append((item.raw_rowid, item.raw_event_id, item.status,
                                json.dumps(item.body, sort_keys=True, ensure_ascii=False,
                                           separators=(",", ":"), allow_nan=False)))
        (prepared_states, prepared_documents, prepared_deliveries,
         body_bytes) = self._prepare_worker_outputs(state_updates, documents, deliveries)
        body_bytes += sum(len(body.encode("utf-8")) for _, _, _, body in prepared_l1)
        if body_bytes > max_total_body_bytes:
            raise ValueError("worker outputs exceed max_total_body_bytes")

        with closing(self._connect()) as conn:
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                current_row = conn.execute(
                    "SELECT cursor_rowid FROM worker_checkpoints WHERE worker_key = ?",
                    (worker_key,),
                ).fetchone()
                current = int(current_row[0]) if current_row is not None else 0
                if current != expected_after_rowid:
                    raise WorkerCursorConflict("worker cursor advanced; reload state before retry")
                maximum = int(conn.execute("SELECT COALESCE(MAX(rowid), 0) FROM raw_events").fetchone()[0])
                if page.through_rowid > maximum:
                    raise ValueError("page watermark is beyond current L0")
                actual = conn.execute(
                    "SELECT rowid, event_id, received_at, payload, topic, qos, retained, dup FROM raw_events "
                    "WHERE rowid > ? AND rowid <= ? ORDER BY rowid LIMIT ?",
                    (expected_after_rowid, page.next_after_rowid, len(page.items) + 1),
                ).fetchall()
                if ([(int(row[0]), row[1]) for row in actual]
                        != [(item.rowid, item.record.event_id) for item in page.items]):
                    raise ValueError("page does not cover the next L0 records exactly")
                if [row[3] for row in actual] != [item.record.payload for item in page.items]:
                    raise ValueError("page payload differs from stored L0 bytes")
                if any(
                    (datetime.fromisoformat(row[2]), row[4], int(row[5]), bool(row[6]),
                     bool(row[7]) if row[7] is not None else None)
                    != (item.record.received_at, item.record.topic, item.record.qos,
                        item.record.retained, item.record.dup)
                    for row, item in zip(actual, page.items)
                ):
                    raise ValueError("page metadata differs from stored L0 record")
                for raw_rowid, raw_event_id, status, encoded in prepared_l1:
                    cursor = conn.execute(
                        "INSERT OR IGNORE INTO worker_l1 "
                        "(worker_key, raw_rowid, raw_event_id, status, body, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (worker_key, raw_rowid, raw_event_id, status, encoded, self._now()),
                    )
                    if cursor.rowcount == 0:
                        existing = conn.execute(
                            "SELECT raw_rowid, status, body FROM worker_l1 "
                            "WHERE worker_key = ? AND raw_event_id = ?",
                            (worker_key, raw_event_id),
                        ).fetchone()
                        if existing != (raw_rowid, status, encoded):
                            raise ImmutableConflict("worker L1 ID has different content")
                self._write_worker_outputs(
                    conn, worker_key, page.next_after_rowid,
                    prepared_states, prepared_documents, prepared_deliveries,
                )
        return WorkerCheckpoint(worker_key, page.next_after_rowid)

    def commit_worker_l1_page(
        self, *, source_worker_key: str, worker_key: str,
        expected_after_rowid: int, page: WorkerL1Page,
        state_updates: list[WorkerStateUpdate] | tuple[WorkerStateUpdate, ...],
        quality_events: list[WorkerQualityEventInput] | tuple[WorkerQualityEventInput, ...] = (),
        documents: list[DocumentInput] | tuple[DocumentInput, ...] = (),
        deliveries: list[DeliveryInput] | tuple[DeliveryInput, ...] = (),
        max_page_records: int, max_page_body_bytes: int,
        max_output_records: int, max_total_output_bytes: int,
    ) -> WorkerCheckpoint:
        """Atomically commit a downstream worker's L1 cursor and outputs.

        This does not infer event-time finality. The downstream worker key must
        include the source L1 version and its own effective processing config.
        """
        for name, value in (("source_worker_key", source_worker_key),
                            ("worker_key", worker_key)):
            if not isinstance(value, str) or not value or value.strip() != value:
                raise ValueError(f"{name} must be a nonempty, trimmed string")
        if source_worker_key == worker_key:
            raise ValueError("downstream worker key must differ from source L1 key")
        if (isinstance(expected_after_rowid, bool) or not isinstance(expected_after_rowid, int)
                or expected_after_rowid < 0):
            raise ValueError("expected_after_rowid must be nonnegative")
        for name, value in (
            ("max_page_records", max_page_records),
            ("max_page_body_bytes", max_page_body_bytes),
            ("max_output_records", max_output_records),
            ("max_total_output_bytes", max_total_output_bytes),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be positive")
        if (not isinstance(page, WorkerL1Page) or not page.items
                or len(page.items) > max_page_records):
            raise ValueError("page must be a nonempty bounded WorkerL1Page")
        if any(
            not isinstance(item, WorkerL1Record)
            or isinstance(item.raw_rowid, bool) or not isinstance(item.raw_rowid, int)
            or not isinstance(item.raw_event_id, str) or not item.raw_event_id
            or item.status not in {"accepted", "rejected"}
            or not isinstance(item.body, Mapping)
            for item in page.items
        ):
            raise ValueError("L1 page contains an invalid record")
        if (page.next_after_rowid <= expected_after_rowid
                or page.next_after_rowid != page.items[-1].raw_rowid
                or page.through_rowid < page.next_after_rowid):
            raise ValueError("L1 page cursor or watermark is inconsistent")
        rowids = [item.raw_rowid for item in page.items]
        if rowids != sorted(set(rowids)) or rowids[0] <= expected_after_rowid:
            raise ValueError("L1 page rowids must increase after the expected cursor")
        for name, values in (("state_updates", state_updates),
                             ("quality_events", quality_events),
                             ("documents", documents), ("deliveries", deliveries)):
            if not isinstance(values, (list, tuple)):
                raise ValueError(f"{name} must be a bounded list or tuple")
        if (len(state_updates) + len(quality_events) + len(documents)
                + len(deliveries) > max_output_records):
            raise ValueError("worker outputs exceed max_output_records")
        page_event_ids = {item.raw_event_id for item in page.items}
        prepared_events: list[tuple[str, str, str]] = []
        seen_events: set[tuple[str, str]] = set()
        for item in quality_events:
            if (not isinstance(item, WorkerQualityEventInput)
                    or item.raw_event_id not in page_event_ids
                    or not isinstance(item.code, str) or not item.code
                    or item.code.strip() != item.code
                    or not isinstance(item.body, Mapping)):
                raise ValueError("quality event must reference this L1 page")
            identity = (item.raw_event_id, item.code)
            if identity in seen_events:
                raise ValueError("duplicate quality event in worker output")
            seen_events.add(identity)
            prepared_events.append((
                item.raw_event_id, item.code,
                json.dumps(item.body, sort_keys=True, ensure_ascii=False,
                           separators=(",", ":"), allow_nan=False),
            ))
        encoded_items = [json.dumps(item.body, sort_keys=True, ensure_ascii=False,
                                    separators=(",", ":"), allow_nan=False)
                         for item in page.items]
        body_bytes = sum(len(body.encode("utf-8")) for body in encoded_items)
        if page.total_body_bytes != body_bytes or body_bytes > max_page_body_bytes:
            raise ValueError("L1 page body bytes exceed configured limit or differ from page")
        (states, docs, sends, output_bytes) = self._prepare_worker_outputs(
            state_updates, documents, deliveries,
        )
        output_bytes += sum(len(body.encode("utf-8")) for _, _, body in prepared_events)
        if output_bytes > max_total_output_bytes:
            raise ValueError("worker outputs exceed max_total_output_bytes")
        expected = [
            (item.raw_rowid, item.raw_event_id, item.raw_event_id, item.status, encoded)
            for item, encoded in zip(page.items, encoded_items)
        ]
        with closing(self._connect()) as conn:
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                cursor = conn.execute(
                    "SELECT cursor_rowid FROM worker_checkpoints WHERE worker_key = ?",
                    (worker_key,),
                ).fetchone()
                current = int(cursor[0]) if cursor is not None else 0
                if current != expected_after_rowid:
                    raise WorkerCursorConflict("worker cursor advanced; reload state before retry")
                source = conn.execute(
                    "SELECT cursor_rowid FROM worker_checkpoints WHERE worker_key = ?",
                    (source_worker_key,),
                ).fetchone()
                if source is None or int(source[0]) < page.through_rowid:
                    raise ValueError("L1 source watermark is not committed")
                actual = conn.execute(
                    "SELECT raw.rowid, raw.event_id, l1.raw_event_id, l1.status, l1.body "
                    "FROM raw_events AS raw LEFT JOIN worker_l1 AS l1 "
                    "ON l1.worker_key = ? AND l1.raw_rowid = raw.rowid "
                    "WHERE raw.rowid > ? AND raw.rowid <= ? "
                    "ORDER BY raw.rowid LIMIT ?",
                    (source_worker_key, expected_after_rowid,
                     page.next_after_rowid, len(page.items) + 1),
                ).fetchall()
                if actual != expected:
                    raise ValueError("L1 page differs from committed source or skips L0 rows")
                for raw_event_id, code, encoded in prepared_events:
                    cursor = conn.execute(
                        "INSERT OR IGNORE INTO worker_quality_events "
                        "(worker_key, raw_event_id, code, body, created_at) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (worker_key, raw_event_id, code, encoded, self._now()),
                    )
                    if cursor.rowcount == 0:
                        existing = conn.execute(
                            "SELECT body FROM worker_quality_events "
                            "WHERE worker_key = ? AND raw_event_id = ? AND code = ?",
                            (worker_key, raw_event_id, code),
                        ).fetchone()
                        if existing is None or existing[0] != encoded:
                            raise ImmutableConflict("worker quality event ID has different content")
                self._write_worker_outputs(
                    conn, worker_key, page.next_after_rowid, states, docs, sends,
                )
        return WorkerCheckpoint(worker_key, page.next_after_rowid)

    def _write_worker_outputs(
        self, conn: sqlite3.Connection, worker_key: str, cursor_rowid: int,
        states: list[tuple[str, str, str]],
        documents: list[tuple[str, str, str]],
        deliveries: list[tuple[str, str, str, str]],
    ) -> None:
        """Write prepared outputs inside the caller's open transaction."""
        for layer, doc_id, encoded in documents:
            cursor = conn.execute(
                "INSERT OR IGNORE INTO documents(layer, doc_id, created_at, body) "
                "VALUES (?, ?, ?, ?)", (layer, doc_id, self._now(), encoded),
            )
            if cursor.rowcount == 0:
                existing = conn.execute(
                    "SELECT body FROM documents WHERE layer = ? AND doc_id = ?",
                    (layer, doc_id),
                ).fetchone()
                if existing is None or existing[0] != encoded:
                    raise ImmutableConflict("worker document ID has different content")
        for delivery_id, report_id, projection_version, encoded in deliveries:
            if conn.execute(
                "SELECT 1 FROM documents WHERE layer = 'results' AND doc_id = ?",
                (report_id,),
            ).fetchone() is None:
                raise ValueError("worker delivery requires an existing result report")
            cursor = conn.execute(
                "INSERT OR IGNORE INTO delivery_outbox "
                "(delivery_id, report_id, projection_version, created_at, body) "
                "VALUES (?, ?, ?, ?, ?)",
                (delivery_id, report_id, projection_version, self._now(), encoded),
            )
            if cursor.rowcount == 0:
                existing = conn.execute(
                    "SELECT report_id, projection_version, body FROM delivery_outbox "
                    "WHERE delivery_id = ?", (delivery_id,),
                ).fetchone()
                if existing != (report_id, projection_version, encoded):
                    raise ImmutableConflict("worker delivery ID has different content")
        for stream_key, state_version, encoded in states:
            conn.execute(
                "INSERT INTO worker_states(worker_key, stream_key, state_version, body, updated_at) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(worker_key, stream_key) DO UPDATE SET "
                "state_version = excluded.state_version, body = excluded.body, "
                "updated_at = excluded.updated_at",
                (worker_key, stream_key, state_version, encoded, self._now()),
            )
        conn.execute(
            "INSERT INTO worker_checkpoints(worker_key, cursor_rowid, committed_at) "
            "VALUES (?, ?, ?) ON CONFLICT(worker_key) DO UPDATE SET "
            "cursor_rowid = excluded.cursor_rowid, committed_at = excluded.committed_at",
            (worker_key, cursor_rowid, self._now()),
        )

    @staticmethod
    def _prepare_worker_outputs(
        state_updates: list[WorkerStateUpdate] | tuple[WorkerStateUpdate, ...],
        documents: list[DocumentInput] | tuple[DocumentInput, ...],
        deliveries: list[DeliveryInput] | tuple[DeliveryInput, ...],
    ) -> tuple[list[tuple[str, str, str]], list[tuple[str, str, str]],
               list[tuple[str, str, str, str]], int]:
        states: list[tuple[str, str, str]] = []
        docs: list[tuple[str, str, str]] = []
        sends: list[tuple[str, str, str, str]] = []
        seen_states: set[str] = set()
        seen_documents: set[tuple[str, str]] = set()
        seen_deliveries: set[str] = set()
        for item in state_updates:
            if not isinstance(item, WorkerStateUpdate) or not isinstance(item.body, Mapping):
                raise ValueError("state_updates must contain WorkerStateUpdate objects")
            for name, value in (("stream_key", item.stream_key),
                                ("state_version", item.state_version)):
                if not isinstance(value, str) or not value or value.strip() != value:
                    raise ValueError(f"{name} must be a nonempty, trimmed string")
            if item.stream_key in seen_states:
                raise ValueError("duplicate stream state update")
            seen_states.add(item.stream_key)
            states.append((item.stream_key, item.state_version,
                           json.dumps(item.body, sort_keys=True, ensure_ascii=False,
                                      separators=(",", ":"), allow_nan=False)))
        for item in documents:
            if (not isinstance(item, DocumentInput) or item.layer not in DOCUMENT_LAYERS
                    or not isinstance(item.doc_id, str) or not item.doc_id
                    or item.doc_id.strip() != item.doc_id
                    or not isinstance(item.body, Mapping)):
                raise ValueError("documents must contain valid DocumentInput")
            identity = item.layer, item.doc_id
            if identity in seen_documents:
                raise ValueError("duplicate document in worker output")
            seen_documents.add(identity)
            docs.append((item.layer, item.doc_id,
                         json.dumps(item.body, sort_keys=True, ensure_ascii=False,
                                    separators=(",", ":"), allow_nan=False)))
        for item in deliveries:
            if not isinstance(item, DeliveryInput) or not isinstance(item.body, Mapping):
                raise ValueError("deliveries must contain DeliveryInput objects")
            for name, value in (("delivery_id", item.delivery_id),
                                ("report_id", item.report_id),
                                ("projection_version", item.projection_version)):
                if not isinstance(value, str) or not value or value.strip() != value:
                    raise ValueError(f"{name} must be a nonempty, trimmed string")
            if item.delivery_id in seen_deliveries:
                raise ValueError("duplicate delivery in worker output")
            seen_deliveries.add(item.delivery_id)
            sends.append((item.delivery_id, item.report_id, item.projection_version,
                          json.dumps(item.body, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":"), allow_nan=False)))
        body_bytes = sum(len(body.encode("utf-8")) for _, _, body in (*states, *docs))
        body_bytes += sum(len(body.encode("utf-8")) for _, _, _, body in sends)
        return states, docs, sends, body_bytes

    def raw_count(self) -> int:
        return self.raw_usage().record_count

    def raw_usage(self) -> RawUsage:
        """Read the transactionally maintained L0 payload counters."""
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT record_count, total_payload_bytes FROM raw_usage WHERE singleton = 1"
            ).fetchone()
        if row is None:
            raise RuntimeError("raw usage counter is missing")
        return RawUsage(int(row[0]), int(row[1]))

    def append_document(
        self, layer: str, doc_id: str, body: Mapping[str, Any]
    ) -> InsertOutcome:
        if layer not in DOCUMENT_LAYERS:
            raise ValueError(f"Unknown document layer: {layer!r}")
        if not doc_id.strip():
            raise ValueError("doc_id must not be empty")
        encoded = json.dumps(body, ensure_ascii=False, sort_keys=True, allow_nan=False)
        with closing(self._connect()) as conn:
            with conn:
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO documents(layer, doc_id, created_at, body) "
                    "VALUES (?, ?, ?, ?)",
                    (layer, doc_id, self._now(), encoded),
                )
                if cursor.rowcount == 0:
                    existing = conn.execute(
                        "SELECT body FROM documents WHERE layer = ? AND doc_id = ?",
                        (layer, doc_id),
                    ).fetchone()
                    if existing is None or existing[0] != encoded:
                        raise ImmutableConflict(
                            f"{layer} document ID {doc_id!r} has different content"
                        )
                return InsertOutcome(doc_id, cursor.rowcount == 1)

    def append_documents_batch(
        self, records: list[DocumentInput] | tuple[DocumentInput, ...], *, max_records: int,
    ) -> tuple[InsertOutcome, ...]:
        """Atomically append a bounded report and its versioned L3 labels."""
        if isinstance(max_records, bool) or not isinstance(max_records, int) or max_records < 1:
            raise ValueError("max_records must be a positive integer")
        if not isinstance(records, (list, tuple)) or len(records) > max_records:
            raise ValueError("records must be a bounded list or tuple")
        prepared: list[tuple[str, str, str]] = []
        for record in records:
            if not isinstance(record, DocumentInput):
                raise ValueError("every batch record must be DocumentInput")
            if record.layer not in DOCUMENT_LAYERS:
                raise ValueError(f"Unknown document layer: {record.layer!r}")
            if not isinstance(record.doc_id, str) or not record.doc_id.strip():
                raise ValueError("doc_id must not be empty")
            encoded = json.dumps(record.body, ensure_ascii=False, sort_keys=True, allow_nan=False)
            prepared.append((record.layer, record.doc_id, encoded))
        outcomes: list[InsertOutcome] = []
        with closing(self._connect()) as conn:
            with conn:
                for layer, doc_id, encoded in prepared:
                    cursor = conn.execute(
                        "INSERT OR IGNORE INTO documents(layer, doc_id, created_at, body) "
                        "VALUES (?, ?, ?, ?)",
                        (layer, doc_id, self._now(), encoded),
                    )
                    if cursor.rowcount == 0:
                        existing = conn.execute(
                            "SELECT body FROM documents WHERE layer = ? AND doc_id = ?",
                            (layer, doc_id),
                        ).fetchone()
                        if existing is None or existing[0] != encoded:
                            raise ImmutableConflict(
                                f"{layer} document ID {doc_id!r} has different content"
                            )
                    outcomes.append(InsertOutcome(doc_id, cursor.rowcount == 1))
        return tuple(outcomes)

    def get_document(self, layer: str, doc_id: str) -> dict[str, Any] | None:
        if layer not in DOCUMENT_LAYERS:
            raise ValueError(f"Unknown document layer: {layer!r}")
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT body FROM documents WHERE layer = ? AND doc_id = ?",
                (layer, doc_id),
            ).fetchone()
        return json.loads(row[0]) if row is not None else None

    def get_document_record(self, layer: str, doc_id: str) -> DocumentRecord | None:
        """Look up one immutable document together with its storage time."""
        if layer not in DOCUMENT_LAYERS:
            raise ValueError(f"Unknown document layer: {layer!r}")
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT created_at, body FROM documents WHERE layer = ? AND doc_id = ?",
                (layer, doc_id),
            ).fetchone()
        if row is None:
            return None
        return DocumentRecord(layer, doc_id, datetime.fromisoformat(row[0]), json.loads(row[1]))

    def enqueue_delivery(
        self, delivery_id: str, report_id: str, projection_version: str,
        body: Mapping[str, Any],
    ) -> InsertOutcome:
        """Persist one immutable internal envelope; repeats must match exactly."""
        for name, value in (("delivery_id", delivery_id), ("report_id", report_id),
                            ("projection_version", projection_version)):
            if not isinstance(value, str) or not value or value.strip() != value:
                raise ValueError(f"{name} must be a nonempty, trimmed string")
        encoded = json.dumps(body, ensure_ascii=False, sort_keys=True,
                             separators=(",", ":"), allow_nan=False)
        with closing(self._connect()) as conn:
            with conn:
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO delivery_outbox "
                    "(delivery_id, report_id, projection_version, created_at, body) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (delivery_id, report_id, projection_version, self._now(), encoded),
                )
                if cursor.rowcount == 0:
                    existing = conn.execute(
                        "SELECT report_id, projection_version, body FROM delivery_outbox "
                        "WHERE delivery_id = ?", (delivery_id,),
                    ).fetchone()
                    if existing != (report_id, projection_version, encoded):
                        raise ImmutableConflict(f"Delivery ID {delivery_id!r} has different content")
                return InsertOutcome(delivery_id, cursor.rowcount == 1)

    def pending_deliveries(
        self, *, max_records: int, max_total_body_bytes: int,
    ) -> tuple[DeliveryEnvelope, ...]:
        """Read one bounded oldest-first batch; no delivery state is changed."""
        for name, value in (("max_records", max_records),
                            ("max_total_body_bytes", max_total_body_bytes)):
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT delivery_id, report_id, projection_version, created_at, body, "
                "LENGTH(CAST(body AS BLOB)) FROM delivery_outbox "
                "WHERE acknowledged_at IS NULL ORDER BY created_at, rowid LIMIT ?",
                (max_records,),
            ).fetchall()
        total_bytes = sum(row[5] for row in rows)
        if total_bytes > max_total_body_bytes:
            raise ValueError("pending delivery batch exceeds max_total_body_bytes")
        return tuple(
            DeliveryEnvelope(row[0], row[1], row[2], datetime.fromisoformat(row[3]), json.loads(row[4]))
            for row in rows
        )

    def pending_delivery_count(self) -> int:
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT COUNT(*) FROM delivery_outbox WHERE acknowledged_at IS NULL"
            ).fetchone()
        assert row is not None
        return int(row[0])

    def acknowledge_delivery(self, delivery_id: str, external_receipt: str) -> bool:
        """Record an external ACK once; caller must verify it before invoking."""
        for name, value in (("delivery_id", delivery_id), ("external_receipt", external_receipt)):
            if not isinstance(value, str) or not value or value.strip() != value:
                raise ValueError(f"{name} must be a nonempty, trimmed string")
        with closing(self._connect()) as conn:
            with conn:
                cursor = conn.execute(
                    "UPDATE delivery_outbox SET acknowledged_at = ?, external_receipt = ? "
                    "WHERE delivery_id = ? AND acknowledged_at IS NULL",
                    (self._now(), external_receipt, delivery_id),
                )
                if cursor.rowcount == 1:
                    return True
                row = conn.execute(
                    "SELECT external_receipt FROM delivery_outbox WHERE delivery_id = ?",
                    (delivery_id,),
                ).fetchone()
                if row is None:
                    raise ValueError(f"delivery {delivery_id!r} does not exist")
                if row[0] != external_receipt:
                    raise ImmutableConflict("delivery already acknowledged with a different receipt")
                return False

    def iter_documents(self, layer: str, batch_size: int = 256) -> Iterator[tuple[str, dict[str, Any]]]:
        if layer not in DOCUMENT_LAYERS:
            raise ValueError(f"Unknown document layer: {layer!r}")
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        with closing(self._connect()) as conn:
            maximum = conn.execute(
                "SELECT COALESCE(MAX(rowid), 0) FROM documents WHERE layer = ?", (layer,)
            ).fetchone()[0]
        last_rowid = 0
        while last_rowid < maximum:
            with closing(self._connect()) as conn:
                rows = conn.execute(
                    "SELECT rowid, doc_id, body FROM documents "
                    "WHERE layer = ? AND rowid > ? AND rowid <= ? ORDER BY rowid LIMIT ?",
                    (layer, last_rowid, maximum, batch_size),
                ).fetchall()
            if not rows:
                break
            for rowid, doc_id, body in rows:
                yield doc_id, json.loads(body)
                last_rowid = rowid

    def iter_document_records(self, layer: str, batch_size: int = 256) -> Iterator[DocumentRecord]:
        """Read append-only documents with their stored creation timestamp."""
        if layer not in DOCUMENT_LAYERS:
            raise ValueError(f"Unknown document layer: {layer!r}")
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        with closing(self._connect()) as conn:
            maximum = conn.execute(
                "SELECT COALESCE(MAX(rowid), 0) FROM documents WHERE layer = ?", (layer,)
            ).fetchone()[0]
        last_rowid = 0
        while last_rowid < maximum:
            with closing(self._connect()) as conn:
                rows = conn.execute(
                    "SELECT rowid, doc_id, created_at, body FROM documents "
                    "WHERE layer = ? AND rowid > ? AND rowid <= ? ORDER BY rowid LIMIT ?",
                    (layer, last_rowid, maximum, batch_size),
                ).fetchall()
            if not rows:
                break
            for rowid, doc_id, created_at, body in rows:
                yield DocumentRecord(layer, doc_id, datetime.fromisoformat(created_at), json.loads(body))
                last_rowid = rowid

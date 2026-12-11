"""APSW-backed durable ledger, outbox, and storage manifest."""

from __future__ import annotations

import hashlib
import os
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

import apsw
from pydantic import TypeAdapter

from .contracts import NanosecondTimestamp
from .sqlite_guard import require_safe_sqlite
from .storage_contracts import (
    LedgerCommit,
    LedgerKind,
    LedgerRecord,
    OutboxDelivery,
    OutboxMessage,
    SegmentManifestEntry,
    StorageRecord,
)
from .storage_io import fsync_directory, fsync_file

LEDGER_TABLES: dict[LedgerKind, str] = {
    "manual-fill": "manual_fills",
    "position": "positions",
    "journal": "journal_entries",
    "scheduler-job": "scheduler_jobs",
    "audit": "audit_ledger",
}
NANOSECOND_ADAPTER = TypeAdapter(NanosecondTimestamp)


class StorageTransactionError(RuntimeError):
    """Raised when durable storage cannot complete a required operation."""


class SqliteStorage:
    """Single-writer WAL database for ledger, outbox, and segment manifest."""

    def __init__(
        self,
        path: Path,
        *,
        owner_override: bool = False,
        initialize: bool = True,
        clock_ns: Callable[[], int] = time.time_ns,
    ) -> None:
        require_safe_sqlite(owner_override=owner_override)
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = apsw.Connection(str(self.path))
        self.clock_ns = clock_ns
        self.connection.set_busy_timeout(5000)
        journal_mode = next(self.connection.execute("PRAGMA journal_mode=WAL"))[0]
        self.connection.execute("PRAGMA synchronous=FULL")
        effective_synchronous = next(self.connection.execute("PRAGMA synchronous"))[0]
        if str(journal_mode).lower() != "wal":
            raise StorageTransactionError(f"could not enable WAL mode: {journal_mode}")
        if effective_synchronous != 2:
            raise StorageTransactionError(
                "could not enforce synchronous=FULL for SQLite"
            )
        self.connection.execute("PRAGMA foreign_keys=ON")
        if initialize:
            self._initialize_schema()

    def close(self) -> None:
        self.connection.close()

    def __enter__(self) -> SqliteStorage:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def _initialize_schema(self) -> None:
        for table in LEDGER_TABLES.values():
            self.connection.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {table} (
                    record_id TEXT PRIMARY KEY,
                    ledger_kind TEXT NOT NULL,
                    correlation_id TEXT NOT NULL,
                    created_time_utc INTEGER NOT NULL,
                    payload_json TEXT NOT NULL
                ) WITHOUT ROWID
                """
            )
        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS transactional_outbox (
                message_id TEXT PRIMARY KEY,
                ledger_kind TEXT NOT NULL,
                record_id TEXT NOT NULL,
                correlation_id TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                created_time_utc INTEGER NOT NULL,
                delivery_attempts INTEGER NOT NULL DEFAULT 0
            ) WITHOUT ROWID
            """
        )
        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox_deliveries (
                message_id TEXT NOT NULL,
                consumer_id TEXT NOT NULL,
                delivered_time_utc INTEGER NOT NULL,
                PRIMARY KEY (message_id, consumer_id),
                FOREIGN KEY (message_id) REFERENCES transactional_outbox(message_id)
            ) WITHOUT ROWID
            """
        )
        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS segment_manifest (
                segment_id TEXT PRIMARY KEY,
                registration_number INTEGER NOT NULL UNIQUE,
                relative_path TEXT NOT NULL UNIQUE,
                entry_json TEXT NOT NULL
            ) WITHOUT ROWID
            """
        )
        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS segment_records (
                record_id TEXT NOT NULL,
                revision INTEGER NOT NULL,
                segment_id TEXT NOT NULL,
                sequence_number INTEGER NOT NULL,
                PRIMARY KEY (record_id, revision),
                FOREIGN KEY (segment_id) REFERENCES segment_manifest(segment_id)
            ) WITHOUT ROWID
            """
        )

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            yield
        except Exception:
            self.connection.execute("ROLLBACK")
            raise
        else:
            self.connection.execute("COMMIT")

    def commit_ledger_entry(self, record: LedgerRecord) -> LedgerCommit:
        """Atomically commit one ledger row and its outbox message."""
        if not isinstance(record, LedgerRecord):
            raise TypeError("record must be a validated LedgerRecord")
        record = LedgerRecord.model_validate(record.model_dump())
        table = LEDGER_TABLES[record.ledger_kind]
        digest = hashlib.sha256(
            f"{record.ledger_kind}\0{record.record_id}".encode()
        ).hexdigest()
        message_id = f"outbox:{digest}"
        with self.transaction():
            self.connection.execute(
                f"""
                INSERT INTO {table}
                    (record_id, ledger_kind, correlation_id,
                     created_time_utc, payload_json)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    record.record_id,
                    record.ledger_kind,
                    record.correlation_id,
                    record.created_time_utc,
                    record.payload_json,
                ),
            )
            self.connection.execute(
                """
                INSERT INTO transactional_outbox
                    (message_id, ledger_kind, record_id, correlation_id,
                     payload_json, created_time_utc)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    message_id,
                    record.ledger_kind,
                    record.record_id,
                    record.correlation_id,
                    record.payload_json,
                    record.created_time_utc,
                ),
            )
        committed_time_utc = NANOSECOND_ADAPTER.validate_python(self.clock_ns())
        if committed_time_utc < record.created_time_utc:
            raise StorageTransactionError(
                "storage clock precedes the ledger record timestamp"
            )
        return LedgerCommit(
            schema_version="1.0.0",
            record_id=record.record_id,
            ledger_kind=record.ledger_kind,
            outbox_message_id=message_id,
            correlation_id=record.correlation_id,
            committed_time_utc=committed_time_utc,
            acknowledged=True,
        )

    def commit_manual_fill(self, record: LedgerRecord) -> LedgerCommit:
        """Acknowledge a manual fill only after its durable atomic commit."""
        if record.ledger_kind != "manual-fill":
            raise ValueError("manual fill commit requires ledger_kind=manual-fill")
        return self.commit_ledger_entry(record)

    def pending_outbox(
        self,
        consumer_id: str,
        *,
        limit: int = 100,
    ) -> tuple[OutboxMessage, ...]:
        if not consumer_id.strip():
            raise ValueError("consumer_id cannot be blank")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("limit must be a positive integer")
        rows = list(
            self.connection.execute(
                """
                SELECT message_id, ledger_kind, record_id, correlation_id,
                       payload_json, created_time_utc, delivery_attempts
                FROM transactional_outbox AS outbox
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM outbox_deliveries AS delivery
                    WHERE delivery.message_id = outbox.message_id
                      AND delivery.consumer_id = ?
                )
                ORDER BY created_time_utc, message_id
                LIMIT ?
                """,
                (consumer_id, limit),
            )
        )
        messages = tuple(
            OutboxMessage(
                schema_version="1.0.0",
                message_id=row[0],
                ledger_kind=row[1],
                record_id=row[2],
                correlation_id=row[3],
                payload_json=row[4],
                created_time_utc=row[5],
                delivery_attempts=row[6],
            )
            for row in rows
        )
        if messages:
            with self.transaction():
                self.connection.executemany(
                    """
                    UPDATE transactional_outbox
                    SET delivery_attempts = delivery_attempts + 1
                    WHERE message_id = ?
                    """,
                    [(message.message_id,) for message in messages],
                )
        return messages

    def record_outbox_delivery(
        self,
        message_id: str,
        consumer_id: str,
        delivered_time_utc: NanosecondTimestamp,
    ) -> OutboxDelivery:
        delivered_time_utc = NANOSECOND_ADAPTER.validate_python(delivered_time_utc)
        if not consumer_id.strip():
            raise ValueError("consumer_id cannot be blank")
        with self.transaction():
            self.connection.execute(
                """
                INSERT OR IGNORE INTO outbox_deliveries
                    (message_id, consumer_id, delivered_time_utc)
                VALUES (?, ?, ?)
                """,
                (message_id, consumer_id, delivered_time_utc),
            )
            duplicate = self.connection.changes() == 0
        return OutboxDelivery(
            schema_version="1.0.0",
            message_id=message_id,
            consumer_id=consumer_id,
            delivered_time_utc=delivered_time_utc,
            duplicate=duplicate,
        )

    def register_segment(
        self,
        entry: SegmentManifestEntry,
        records: tuple[StorageRecord, ...],
    ) -> None:
        if not isinstance(entry, SegmentManifestEntry):
            raise TypeError("entry must be a validated SegmentManifestEntry")
        entry = SegmentManifestEntry.model_validate(entry.model_dump())
        validated_records = tuple(
            StorageRecord.model_validate(record.model_dump()) for record in records
        )
        with self.transaction():
            registration_number = next(
                self.connection.execute(
                    """
                    SELECT COALESCE(MAX(registration_number), 0) + 1
                    FROM segment_manifest
                    """
                )
            )[0]
            self.connection.execute(
                """
                INSERT INTO segment_manifest
                    (segment_id, registration_number, relative_path, entry_json)
                VALUES (?, ?, ?, ?)
                """,
                (
                    entry.segment_id,
                    registration_number,
                    entry.relative_path,
                    entry.model_dump_json(),
                ),
            )
            self.connection.executemany(
                """
                INSERT INTO segment_records
                    (record_id, revision, segment_id, sequence_number)
                VALUES (?, ?, ?, ?)
                """,
                [
                    (
                        record.record_id,
                        record.revision,
                        entry.segment_id,
                        record.sequence_number,
                    )
                    for record in validated_records
                ],
            )

    def segment_manifest(self) -> tuple[SegmentManifestEntry, ...]:
        rows = self.connection.execute(
            """
            SELECT entry_json
            FROM segment_manifest
            ORDER BY registration_number
            """
        )
        return tuple(
            SegmentManifestEntry.model_validate_json(row[0]).model_copy()
            for row in rows
        )

    def segment_records(
        self,
        segment_id: str,
    ) -> tuple[tuple[str, int, int], ...]:
        return tuple(
            (str(row[0]), int(row[1]), int(row[2]))
            for row in self.connection.execute(
                """
                SELECT record_id, revision, sequence_number
                FROM segment_records
                WHERE segment_id = ?
                ORDER BY sequence_number, record_id, revision
                """,
                (segment_id,),
            )
        )

    def integrity_check(self) -> tuple[str, ...]:
        return tuple(
            str(row[0]) for row in self.connection.execute("PRAGMA integrity_check")
        )

    def backup_to(self, destination: Path) -> Path:
        destination = Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)
        temp_path = destination.with_name(f"{destination.name}.tmp")
        if temp_path.exists():
            raise FileExistsError(f"backup temp path already exists: {temp_path}")
        target = apsw.Connection(str(temp_path))
        try:
            target.execute("PRAGMA synchronous=FULL")
            backup = target.backup("main", self.connection, "main")
            while not backup.done:
                backup.step(128)
            backup.finish()
            result = tuple(
                str(row[0]) for row in target.execute("PRAGMA integrity_check")
            )
            if result != ("ok",):
                raise StorageTransactionError(
                    f"backup integrity check failed: {result}"
                )
        finally:
            target.close()
        fsync_file(temp_path)
        os.replace(temp_path, destination)
        fsync_directory(destination.parent)
        return destination

    @staticmethod
    def restore_backup(
        source: Path,
        destination: Path,
        *,
        owner_override: bool = False,
    ) -> Path:
        require_safe_sqlite(owner_override=owner_override)
        source = Path(source)
        destination = Path(destination)
        if not source.is_file():
            raise FileNotFoundError(source)
        destination.parent.mkdir(parents=True, exist_ok=True)
        temp_path = destination.with_name(f"{destination.name}.tmp")
        if temp_path.exists():
            raise FileExistsError(f"restore temp path already exists: {temp_path}")
        source_connection = apsw.Connection(
            str(source),
            flags=apsw.SQLITE_OPEN_READONLY,
        )
        destination_connection = apsw.Connection(str(temp_path))
        try:
            source_integrity = tuple(
                str(row[0])
                for row in source_connection.execute("PRAGMA integrity_check")
            )
            if source_integrity != ("ok",):
                raise StorageTransactionError(
                    f"backup integrity check failed: {source_integrity}"
                )
            backup = destination_connection.backup("main", source_connection, "main")
            while not backup.done:
                backup.step(128)
            backup.finish()
        finally:
            destination_connection.close()
            source_connection.close()
        fsync_file(temp_path)
        os.replace(temp_path, destination)
        fsync_directory(destination.parent)
        return destination

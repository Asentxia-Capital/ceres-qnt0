"""APSW-backed durable ledger, outbox, and storage manifest."""

from __future__ import annotations

import hashlib
import logging
import os
import shutil
import tempfile
import time
import uuid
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
    storage_record_canonical_json,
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
STORAGE_SCHEMA_VERSION = 3
_READ_BUSY_TIMEOUT_MS = 20
SegmentIndexRow = tuple[str, int, int, str | None]
LOGGER = logging.getLogger(__name__)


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
        read_only: bool = False,
    ) -> None:
        require_safe_sqlite(owner_override=owner_override)
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.read_only = read_only
        self._writer_lock_path: Path | None = None
        self._writer_lock_token: str | None = None
        self._closed = False
        if not read_only:
            self._acquire_writer_lock()
        flags = apsw.SQLITE_OPEN_READONLY if read_only else apsw.SQLITE_OPEN_READWRITE
        if not read_only:
            flags |= apsw.SQLITE_OPEN_CREATE
        try:
            self.connection = apsw.Connection(str(self.path), flags=flags)
            if read_only:
                # Brief contention must not turn a valid read into an immediate
                # provenance refusal; persistent locks still fail closed.
                self.connection.set_busy_timeout(_READ_BUSY_TIMEOUT_MS)
                self._reject_newer_read_only_schema()
            if not read_only:
                self._configure_connection()
                if initialize:
                    self._initialize_schema()
        except Exception:
            if hasattr(self, "connection"):
                self.connection.close()
            self._release_writer_lock()
            raise
        self.clock_ns = clock_ns

    def _reject_newer_read_only_schema(self) -> None:
        schema_version = int(next(self.connection.execute("PRAGMA user_version"))[0])
        if schema_version > STORAGE_SCHEMA_VERSION:
            from .storage_segments import StorageReadError

            raise StorageReadError(
                f"unsupported storage schema version: {schema_version}"
            )

    def _configure_connection(self) -> None:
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

    def close(self) -> None:
        if self._closed:
            return
        try:
            self.connection.close()
        finally:
            self._closed = True
            self._release_writer_lock()

    def _acquire_writer_lock(self) -> None:
        lock_path = self.path.with_name(f"{self.path.name}.writer.lock")
        token = self._acquire_lock(lock_path, "SQLite writer")
        self._writer_lock_path = lock_path
        self._writer_lock_token = token

    def _release_writer_lock(self) -> None:
        if self._writer_lock_path is None:
            return
        self._release_lock(
            self._writer_lock_path,
            self._writer_lock_token,
        )
        self._writer_lock_path = None
        self._writer_lock_token = None

    @staticmethod
    def _acquire_lock(lock_path: Path, label: str) -> str:
        token = f"{os.getpid()}:{uuid.uuid4().hex}"
        for _ in range(2):
            try:
                descriptor = os.open(
                    lock_path,
                    os.O_CREAT | os.O_EXCL | os.O_WRONLY,
                )
            except FileExistsError as error:
                try:
                    observed = lock_path.stat()
                    existing = lock_path.read_text(encoding="utf-8").strip()
                    pid = int(existing.split(":", 1)[0])
                except (FileNotFoundError, ValueError):
                    raise StorageTransactionError(
                        f"{label} lock is malformed or held: {lock_path}"
                    ) from error
                if SqliteStorage._pid_is_alive(pid):
                    raise StorageTransactionError(
                        f"{label} lock is already held: {lock_path}"
                    ) from error
                current = lock_path.stat()
                if (observed.st_dev, observed.st_ino) == (
                    current.st_dev,
                    current.st_ino,
                ):
                    lock_path.unlink()
                    fsync_directory(lock_path.parent)
                    continue
                raise StorageTransactionError(
                    f"{label} lock changed while recovering: {lock_path}"
                ) from error
            try:
                os.write(descriptor, token.encode("utf-8"))
                os.fsync(descriptor)
            except BaseException:
                os.close(descriptor)
                lock_path.unlink()
                raise
            else:
                os.close(descriptor)
                return token
        raise StorageTransactionError(f"could not acquire {label} lock: {lock_path}")

    @staticmethod
    def _release_lock(lock_path: Path, token: str) -> None:
        try:
            existing = lock_path.read_text(encoding="utf-8")
            if existing == token:
                lock_path.unlink()
                fsync_directory(lock_path.parent)
        except FileNotFoundError:
            pass

    @staticmethod
    def _pid_is_alive(pid: int) -> bool:
        if pid <= 0:
            return False
        if os.name == "nt":
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            open_process = kernel32.OpenProcess
            open_process.argtypes = [
                wintypes.DWORD,
                wintypes.BOOL,
                wintypes.DWORD,
            ]
            open_process.restype = wintypes.HANDLE
            close_handle = kernel32.CloseHandle
            close_handle.argtypes = [wintypes.HANDLE]
            close_handle.restype = wintypes.BOOL
            process_query_limited_information = 0x1000
            handle = open_process(
                process_query_limited_information,
                False,
                pid,
            )
            if handle:
                close_handle(handle)
                return True
            return ctypes.get_last_error() == 5
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True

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
                    committed_time_utc INTEGER NOT NULL,
                    commit_time_origin TEXT NOT NULL,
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
                committed_time_utc INTEGER NOT NULL,
                commit_time_origin TEXT NOT NULL,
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
                storage_layer TEXT NOT NULL,
                record_id TEXT NOT NULL,
                revision INTEGER NOT NULL,
                segment_id TEXT NOT NULL,
                sequence_number INTEGER NOT NULL,
                value_body_sha256 TEXT,
                PRIMARY KEY (storage_layer, record_id, revision),
                FOREIGN KEY (segment_id) REFERENCES segment_manifest(segment_id)
            ) WITHOUT ROWID
            """
        )
        self._migrate_storage_schema()

    def _migrate_storage_schema(self) -> None:
        schema_version = next(self.connection.execute("PRAGMA user_version"))[0]
        if schema_version > STORAGE_SCHEMA_VERSION:
            raise StorageTransactionError(
                f"unsupported storage schema version: {schema_version}"
            )
        self._migrate_segment_records()
        self._migrate_value_body_index()
        self._migrate_commit_timestamps()
        self.connection.execute(f"PRAGMA user_version={STORAGE_SCHEMA_VERSION}")

    def _migrate_segment_records(self) -> None:
        primary_key = tuple(
            str(row[1])
            for row in sorted(
                self.connection.execute("PRAGMA table_info(segment_records)"),
                key=lambda row: int(row[5]),
            )
            if int(row[5]) > 0
        )
        if primary_key == ("storage_layer", "record_id", "revision"):
            return
        with self.transaction():
            self.connection.execute(
                "ALTER TABLE segment_records RENAME TO segment_records_v0"
            )
            self.connection.execute(
                """
                CREATE TABLE segment_records (
                    storage_layer TEXT NOT NULL,
                    record_id TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    segment_id TEXT NOT NULL,
                    sequence_number INTEGER NOT NULL,
                    value_body_sha256 TEXT,
                    PRIMARY KEY (storage_layer, record_id, revision),
                    FOREIGN KEY (segment_id) REFERENCES segment_manifest(segment_id)
                ) WITHOUT ROWID
                """
            )
            rows = list(
                self.connection.execute(
                    """
                    SELECT old.record_id, old.revision, old.segment_id,
                           old.sequence_number, manifest.entry_json
                    FROM segment_records_v0 AS old
                    JOIN segment_manifest AS manifest
                      ON manifest.segment_id = old.segment_id
                    """
                )
            )
            old_count = next(
                self.connection.execute("SELECT COUNT(*) FROM segment_records_v0")
            )[0]
            if len(rows) != old_count:
                raise StorageTransactionError(
                    "segment index migration found orphaned manifest rows"
                )
            self.connection.executemany(
                """
                INSERT INTO segment_records
                    (storage_layer, record_id, revision, segment_id,
                     sequence_number)
                VALUES (?, ?, ?, ?, ?)
                """,
                [
                    (
                        SegmentManifestEntry.model_validate_json(row[4]).storage_layer,
                        row[0],
                        row[1],
                        row[2],
                        row[3],
                    )
                    for row in rows
                ],
            )
            self.connection.execute("DROP TABLE segment_records_v0")

    def _migrate_value_body_index(self) -> None:
        columns = {
            str(row[1])
            for row in self.connection.execute("PRAGMA table_info(segment_records)")
        }
        if "value_body_sha256" in columns:
            return
        with self.transaction():
            self.connection.execute(
                "ALTER TABLE segment_records ADD COLUMN value_body_sha256 TEXT"
            )

    def _migrate_commit_timestamps(self) -> None:
        for table in LEDGER_TABLES.values():
            columns = {
                str(row[1])
                for row in self.connection.execute(f"PRAGMA table_info({table})")
            }
            if "commit_time_origin" in columns:
                continue
            with self.transaction():
                has_committed = "committed_time_utc" in columns
                committed_column = (
                    "committed_time_utc" if has_committed else "created_time_utc"
                )
                self.connection.execute(f"ALTER TABLE {table} RENAME TO {table}_v1")
                self.connection.execute(
                    f"""
                    CREATE TABLE {table} (
                        record_id TEXT PRIMARY KEY,
                        ledger_kind TEXT NOT NULL,
                        correlation_id TEXT NOT NULL,
                        created_time_utc INTEGER NOT NULL,
                        committed_time_utc INTEGER NOT NULL,
                        commit_time_origin TEXT NOT NULL,
                        payload_json TEXT NOT NULL
                    ) WITHOUT ROWID
                    """
                )
                self.connection.execute(
                    f"""
                    INSERT INTO {table}
                        (record_id, ledger_kind, correlation_id,
                         created_time_utc, committed_time_utc,
                         commit_time_origin, payload_json)
                    SELECT record_id, ledger_kind, correlation_id,
                           created_time_utc,
                           {committed_column},
                           'legacy-unknown', payload_json
                    FROM {table}_v1
                    """
                )
                self.connection.execute(f"DROP TABLE {table}_v1")
        outbox_columns = {
            str(row[1])
            for row in self.connection.execute(
                "PRAGMA table_info(transactional_outbox)"
            )
        }
        if "commit_time_origin" in outbox_columns:
            return
        with self.transaction():
            has_committed = "committed_time_utc" in outbox_columns
            committed_column = (
                "committed_time_utc" if has_committed else "created_time_utc"
            )
            self.connection.execute(
                """
                ALTER TABLE outbox_deliveries RENAME TO outbox_deliveries_v1
                """
            )
            self.connection.execute(
                """
                ALTER TABLE transactional_outbox RENAME TO transactional_outbox_v1
                """
            )
            self.connection.execute(
                """
                CREATE TABLE transactional_outbox (
                    message_id TEXT PRIMARY KEY,
                    ledger_kind TEXT NOT NULL,
                    record_id TEXT NOT NULL,
                    correlation_id TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_time_utc INTEGER NOT NULL,
                    committed_time_utc INTEGER NOT NULL,
                    commit_time_origin TEXT NOT NULL,
                    delivery_attempts INTEGER NOT NULL DEFAULT 0
                ) WITHOUT ROWID
                """
            )
            self.connection.execute(
                """
                CREATE TABLE outbox_deliveries (
                    message_id TEXT NOT NULL,
                    consumer_id TEXT NOT NULL,
                    delivered_time_utc INTEGER NOT NULL,
                    PRIMARY KEY (message_id, consumer_id),
                    FOREIGN KEY (message_id)
                        REFERENCES transactional_outbox(message_id)
                ) WITHOUT ROWID
                """
            )
            self.connection.execute(
                f"""
                INSERT INTO transactional_outbox
                    (message_id, ledger_kind, record_id, correlation_id,
                     payload_json, created_time_utc, committed_time_utc,
                     commit_time_origin, delivery_attempts)
                SELECT message_id, ledger_kind, record_id, correlation_id,
                       payload_json, created_time_utc,
                       {committed_column},
                       'legacy-unknown', delivery_attempts
                FROM transactional_outbox_v1
                """
            )
            self.connection.execute(
                """
                INSERT INTO outbox_deliveries
                    (message_id, consumer_id, delivered_time_utc)
                SELECT message_id, consumer_id, delivered_time_utc
                FROM outbox_deliveries_v1
                """
            )
            self.connection.execute("DROP TABLE outbox_deliveries_v1")
            self.connection.execute("DROP TABLE transactional_outbox_v1")
            violations = list(self.connection.execute("PRAGMA foreign_key_check"))
            if violations:
                raise StorageTransactionError(
                    f"outbox migration foreign-key violations: {violations}"
                )

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            if not self.connection.getautocommit():
                self.connection.execute("ROLLBACK")
            raise
        else:
            try:
                self.connection.execute("COMMIT")
            except BaseException:
                if not self.connection.getautocommit():
                    self.connection.execute("ROLLBACK")
                raise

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
            existing = list(
                self.connection.execute(
                    f"""
                    SELECT ledger_kind, correlation_id, created_time_utc,
                           committed_time_utc, commit_time_origin, payload_json
                    FROM {table}
                    WHERE record_id = ?
                    """,
                    (record.record_id,),
                )
            )
            durable_content = (
                record.ledger_kind,
                record.correlation_id,
                record.created_time_utc,
                record.payload_json,
            )
            if existing:
                if (
                    existing[0][0],
                    existing[0][1],
                    existing[0][2],
                    existing[0][5],
                ) != durable_content:
                    raise StorageTransactionError(
                        "ledger record ID already has different durable content"
                    )
                committed_time_utc = int(existing[0][3])
                commit_time_origin = str(existing[0][4])
            else:
                committed_time_utc = NANOSECOND_ADAPTER.validate_python(self.clock_ns())
                if committed_time_utc < record.created_time_utc:
                    raise StorageTransactionError(
                        "storage clock precedes the ledger record timestamp"
                    )
                commit_time_origin = "observed"
                self.connection.execute(
                    f"""
                    INSERT INTO {table}
                        (record_id, ledger_kind, correlation_id,
                         created_time_utc, committed_time_utc,
                         commit_time_origin, payload_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record.record_id,
                        record.ledger_kind,
                        record.correlation_id,
                        record.created_time_utc,
                        committed_time_utc,
                        commit_time_origin,
                        record.payload_json,
                    ),
                )
            existing_message = list(
                self.connection.execute(
                    """
                    SELECT ledger_kind, record_id, correlation_id, payload_json,
                           created_time_utc, committed_time_utc,
                           commit_time_origin
                    FROM transactional_outbox
                    WHERE message_id = ?
                    """,
                    (message_id,),
                )
            )
            expected_message = (
                record.ledger_kind,
                record.record_id,
                record.correlation_id,
                record.payload_json,
                record.created_time_utc,
                committed_time_utc,
                commit_time_origin,
            )
            if existing_message and existing_message != [expected_message]:
                raise StorageTransactionError(
                    "transactional outbox ID has different durable content"
                )
            if not existing_message:
                self.connection.execute(
                    """
                    INSERT INTO transactional_outbox
                        (message_id, ledger_kind, record_id, correlation_id,
                         payload_json, created_time_utc, committed_time_utc,
                         commit_time_origin)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        message_id,
                        record.ledger_kind,
                        record.record_id,
                        record.correlation_id,
                        record.payload_json,
                        record.created_time_utc,
                        committed_time_utc,
                        commit_time_origin,
                    ),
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

    def ledger_record(
        self,
        ledger_kind: LedgerKind,
        record_id: str,
    ) -> LedgerRecord | None:
        """Read one strict ledger envelope without bypassing durable storage."""
        table = LEDGER_TABLES.get(ledger_kind)
        if table is None:
            raise ValueError(f"unsupported ledger kind: {ledger_kind}")
        if not isinstance(record_id, str) or not record_id:
            raise ValueError("record_id cannot be blank")
        rows = tuple(
            self.connection.execute(
                f"""
                SELECT ledger_kind, record_id, correlation_id,
                       created_time_utc, payload_json
                FROM {table}
                WHERE record_id = ?
                """,
                (record_id,),
            )
        )
        if not rows:
            return None
        if len(rows) != 1 or rows[0][0] != ledger_kind:
            raise StorageTransactionError(
                "ledger row identity is inconsistent with its durable key"
            )
        row = rows[0]
        return LedgerRecord(
            schema_version="1.0.0",
            ledger_kind=str(row[0]),
            record_id=str(row[1]),
            correlation_id=str(row[2]),
            created_time_utc=int(row[3]),
            payload_json=str(row[4]),
        )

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
            if duplicate:
                row = next(
                    self.connection.execute(
                        """
                        SELECT delivered_time_utc
                        FROM outbox_deliveries
                        WHERE message_id = ? AND consumer_id = ?
                        """,
                        (message_id, consumer_id),
                    )
                )
                delivered_time_utc = int(row[0])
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
        self._validate_entry_records(entry, validated_records)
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
                    (storage_layer, record_id, revision, segment_id,
                     sequence_number, value_body_sha256)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        entry.storage_layer,
                        record.record_id,
                        record.revision,
                        entry.segment_id,
                        record.sequence_number,
                        record.value_body_sha256,
                    )
                    for record in validated_records
                ],
            )

    @staticmethod
    def _validate_entry_records(
        entry: SegmentManifestEntry,
        records: tuple[StorageRecord, ...],
    ) -> None:
        if not records:
            raise StorageTransactionError(
                "manifest registration requires at least one storage record"
            )
        if len(records) != entry.row_count:
            raise StorageTransactionError(
                "manifest entry row count does not match records"
            )
        expected_identity = (
            entry.storage_layer,
            entry.source,
            entry.record_type,
            entry.entitlement_policy,
        )
        if any(
            (
                record.storage_layer,
                record.source,
                record.record_type,
                record.entitlement_policy,
            )
            != expected_identity
            for record in records
        ):
            raise StorageTransactionError(
                "manifest entry identity does not match records"
            )
        sequences = [record.sequence_number for record in records]
        if sequences != list(range(sequences[0], sequences[0] + len(records))):
            raise StorageTransactionError(
                "manifest records must have contiguous ordered sequences"
            )
        if [record.event_time_utc for record in records] != sorted(
            record.event_time_utc for record in records
        ):
            raise StorageTransactionError("manifest event times must be ordered")
        if [record.available_time_utc for record in records] != sorted(
            record.available_time_utc for record in records
        ):
            raise StorageTransactionError("manifest available times must be ordered")
        canonical_rows = "\n".join(
            storage_record_canonical_json(record) for record in records
        ).encode("utf-8")
        payload_digest = hashlib.sha256(canonical_rows).hexdigest()
        expected_path = f"{entry.storage_layer}/{entry.source}/{payload_digest}.parquet"
        if entry.relative_path != expected_path:
            raise StorageTransactionError(
                "manifest path does not match canonical record payload"
            )
        if entry.segment_id != f"segment:{payload_digest}":
            raise StorageTransactionError(
                "manifest segment ID does not match canonical record payload"
            )
        if (
            min(record.sequence_number for record in records) != entry.sequence_start
            or max(record.sequence_number for record in records) != entry.sequence_end
            or min(record.event_time_utc for record in records)
            != entry.event_time_start_utc
            or max(record.event_time_utc for record in records)
            != entry.event_time_end_utc
            or min(record.available_time_utc for record in records)
            != entry.available_time_start_utc
            or max(record.available_time_utc for record in records)
            != entry.available_time_end_utc
        ):
            raise StorageTransactionError("manifest entry ranges do not match records")

    def validate_entry_records(
        self,
        entry: SegmentManifestEntry,
        records: tuple[StorageRecord, ...],
    ) -> None:
        self._validate_entry_records(
            SegmentManifestEntry.model_validate(entry.model_dump()),
            tuple(
                StorageRecord.model_validate(record.model_dump()) for record in records
            ),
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
    ) -> tuple[SegmentIndexRow, ...]:
        columns = {
            str(row[1])
            for row in self.connection.execute("PRAGMA table_info(segment_records)")
        }
        if "value_body_sha256" in columns:
            query = """
                SELECT record_id, revision, sequence_number, value_body_sha256
                FROM segment_records
                WHERE segment_id = ?
                ORDER BY sequence_number, record_id, revision
                """
            return tuple(
                (
                    str(row[0]),
                    int(row[1]),
                    int(row[2]),
                    None if row[3] is None else str(row[3]),
                )
                for row in self.connection.execute(query, (segment_id,))
            )
        query = """
            SELECT record_id, revision, sequence_number
            FROM segment_records
            WHERE segment_id = ?
            ORDER BY sequence_number, record_id, revision
            """
        return tuple(
            (str(row[0]), int(row[1]), int(row[2]), None)
            for row in self.connection.execute(query, (segment_id,))
        )

    @contextmanager
    def read_snapshot(self) -> Iterator[SqliteStorage]:
        """Pin one consistent WAL read transaction across multiple queries."""
        if not self.read_only:
            raise StorageTransactionError(
                "read_snapshot requires a read-only SQLite connection"
            )
        self.connection.execute("BEGIN")
        try:
            yield self
        finally:
            try:
                self.connection.execute("ROLLBACK")
            except apsw.Error:
                pass

    def record_revisions(
        self,
        storage_layer: str,
        record_id: str,
    ) -> tuple[tuple[int, int, str | None, SegmentManifestEntry], ...]:
        """Return indexed revisions and manifest entries for one record key."""
        columns = {
            str(row[1])
            for row in self.connection.execute("PRAGMA table_info(segment_records)")
        }
        if "value_body_sha256" in columns:
            query = """
                SELECT sr.revision, sr.sequence_number, sr.value_body_sha256,
                       sm.entry_json
                FROM segment_records AS sr
                JOIN segment_manifest AS sm
                  ON sm.segment_id = sr.segment_id
                WHERE sr.storage_layer = ?
                  AND sr.record_id = ?
                ORDER BY sr.revision
                """
            return tuple(
                (
                    int(row[0]),
                    int(row[1]),
                    None if row[2] is None else str(row[2]),
                    SegmentManifestEntry.model_validate_json(str(row[3])),
                )
                for row in self.connection.execute(query, (storage_layer, record_id))
            )
        query = """
            SELECT sr.revision, sr.sequence_number, sm.entry_json
            FROM segment_records AS sr
            JOIN segment_manifest AS sm
              ON sm.segment_id = sr.segment_id
            WHERE sr.storage_layer = ?
              AND sr.record_id = ?
            ORDER BY sr.revision
            """
        return tuple(
            (
                int(row[0]),
                int(row[1]),
                None,
                SegmentManifestEntry.model_validate_json(str(row[2])),
            )
            for row in self.connection.execute(query, (storage_layer, record_id))
        )

    def integrity_check(self) -> tuple[str, ...]:
        return tuple(
            str(row[0]) for row in self.connection.execute("PRAGMA integrity_check")
        )

    def backup_to(self, destination: Path) -> Path:
        destination = Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)
        protected_paths = (
            self.path,
            Path(f"{self.path}-wal"),
            Path(f"{self.path}-shm"),
        )
        destination_resolved = destination.resolve(strict=False)
        if any(
            destination_resolved == protected.resolve(strict=False)
            for protected in protected_paths
        ):
            raise StorageTransactionError(
                "backup destination cannot alias the active SQLite database"
            )
        if destination.exists():
            for protected in protected_paths:
                if protected.exists() and os.path.samefile(destination, protected):
                    raise StorageTransactionError(
                        "backup destination cannot be the active SQLite database"
                    )
        backup_lock_path = destination.with_name(f"{destination.name}.backup.lock")
        backup_lock_token = self._acquire_lock(
            backup_lock_path,
            "backup destination",
        )
        staging_directory = Path(
            tempfile.mkdtemp(
                prefix=f".{destination.name}.backup-",
                dir=destination.parent,
            )
        )
        temp_path = staging_directory / "database.sqlite3"
        target: apsw.Connection | None = None
        parked_sidecars: list[tuple[Path, Path]] = []
        rollback_path: Path | None = None
        new_backup_published = False
        backup_committed = False
        published_inode: tuple[int, int] | None = None
        try:
            target = apsw.Connection(str(temp_path))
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
            target.close()
            target = None
            fsync_file(temp_path)
            # Fold any published WAL into the current main file before its
            # sidecar names are removed. A crash after that checkpoint can
            # still read the previous backup without those sidecars.
            SqliteStorage._checkpoint_published_backup(destination)
            SqliteStorage._park_sqlite_sidecars(destination, parked_sidecars)
            rollback_path: Path | None = None
            if destination.exists():
                rollback_path = destination.with_name(
                    f".{destination.name}.previous-{uuid.uuid4().hex}"
                )
                if rollback_path.exists():
                    raise FileExistsError(
                        f"backup preservation path exists: {rollback_path}"
                    )
                # Keep the published name in place until atomic replacement.
                os.link(destination, rollback_path)
                fsync_directory(destination.parent)
                os.replace(temp_path, destination)
            else:
                os.link(temp_path, destination)
            published_stat = destination.stat()
            published_inode = (published_stat.st_dev, published_stat.st_ino)
            new_backup_published = True
            if temp_path.exists():
                temp_path.unlink()
            fsync_directory(destination.parent)
            backup_committed = True
            if rollback_path is not None or parked_sidecars:
                try:
                    if rollback_path is not None:
                        rollback_path.unlink()
                    for _, parked in parked_sidecars:
                        parked.unlink()
                    fsync_directory(destination.parent)
                except OSError as cleanup_error:
                    LOGGER.warning(
                        "Backup committed but old backup cleanup failed: %s",
                        cleanup_error,
                    )
        except BaseException:
            if target is not None:
                target.close()
                target = None
            self._remove_paths(
                temp_path,
                Path(f"{temp_path}-wal"),
                Path(f"{temp_path}-shm"),
            )
            if not backup_committed:
                if new_backup_published and destination.exists():
                    SqliteStorage._unlink_if_owned(destination, published_inode)
                if rollback_path is not None and rollback_path.exists():
                    if destination.exists():
                        SqliteStorage._preserve_unrestored(
                            rollback_path,
                            destination,
                            "backup",
                        )
                    else:
                        os.link(rollback_path, destination)
                        rollback_path.unlink()
                for original, parked in parked_sidecars:
                    if parked.exists() and not original.exists():
                        os.replace(parked, original)
                    elif parked.exists():
                        SqliteStorage._preserve_unrestored(
                            parked,
                            original,
                            "backup",
                        )
                fsync_directory(destination.parent)
            raise
        finally:
            if target is not None:
                target.close()
            shutil.rmtree(staging_directory, ignore_errors=True)
            self._release_lock(backup_lock_path, backup_lock_token)
        return destination

    @staticmethod
    def restore_backup(
        source: Path,
        destination: Path,
        *,
        owner_override: bool = False,
        replace: bool = False,
    ) -> Path:
        require_safe_sqlite(owner_override=owner_override)
        source = Path(source)
        destination = Path(destination)
        if not source.is_file():
            raise FileNotFoundError(source)
        if not isinstance(replace, bool):
            raise TypeError("replace must be boolean")
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination_sidecars = (
            Path(f"{destination}-wal"),
            Path(f"{destination}-shm"),
        )
        source_artifacts = (
            source,
            Path(f"{source}-wal"),
            Path(f"{source}-shm"),
        )
        restore_lock_path = destination.with_name(f"{destination.name}.writer.lock")
        restore_lock_token = SqliteStorage._acquire_lock(
            restore_lock_path,
            "SQLite restore writer",
        )
        source_connection: apsw.Connection | None = None
        destination_connection: apsw.Connection | None = None
        staging_directory = Path(
            tempfile.mkdtemp(
                prefix=f".{destination.name}.restore-",
                dir=destination.parent,
            )
        )
        temp_path = staging_directory / "database.sqlite3"
        preserved_files: list[tuple[Path, Path]] = []
        new_main_published = False
        destination_committed = False
        published_inode: tuple[int, int] | None = None
        try:
            destination_artifacts = (destination, *destination_sidecars)
            if any(
                SqliteStorage._paths_alias(source_path, destination_path)
                for source_path in source_artifacts
                for destination_path in destination_artifacts
            ):
                raise StorageTransactionError(
                    "restore source and destination cannot alias"
                )
            if any(path.exists() for path in destination_artifacts) and not replace:
                raise FileExistsError(f"restore destination exists: {destination}")
            source_connection = apsw.Connection(
                str(source),
                flags=apsw.SQLITE_OPEN_READONLY,
            )
            destination_connection = apsw.Connection(str(temp_path))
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
            destination_connection.close()
            destination_connection = None
            source_connection.close()
            source_connection = None
            fsync_file(temp_path)
            if replace:
                for original in destination_artifacts:
                    if original.exists():
                        parked = staging_directory / (f"previous-{Path(original).name}")
                        if parked.exists():
                            raise FileExistsError(
                                f"restore preservation path exists: {parked}"
                            )
                        os.replace(original, parked)
                        preserved_files.append((original, parked))
                fsync_directory(destination.parent)
            if replace:
                os.replace(temp_path, destination)
            else:
                os.link(temp_path, destination)
            published_stat = destination.stat()
            published_inode = (published_stat.st_dev, published_stat.st_ino)
            new_main_published = True
            if temp_path.exists():
                temp_path.unlink()
            fsync_directory(destination.parent)
            destination_committed = True
            for _, parked in preserved_files:
                parked.unlink()
            fsync_directory(destination.parent)
        except BaseException:
            if destination_connection is not None:
                destination_connection.close()
                destination_connection = None
            if source_connection is not None:
                source_connection.close()
                source_connection = None
            if not destination_committed:
                if new_main_published:
                    SqliteStorage._unlink_if_owned(destination, published_inode)
                for original, parked in preserved_files:
                    if parked.exists() and not original.exists():
                        os.link(parked, original)
                        parked.unlink()
                    elif parked.exists():
                        SqliteStorage._preserve_unrestored(
                            parked,
                            original,
                            "restore",
                        )
                fsync_directory(destination.parent)
            raise
        finally:
            if destination_connection is not None:
                destination_connection.close()
            if source_connection is not None:
                source_connection.close()
            shutil.rmtree(staging_directory, ignore_errors=True)
            SqliteStorage._release_lock(
                restore_lock_path,
                restore_lock_token,
            )
        return destination

    @staticmethod
    def _checkpoint_published_backup(destination: Path) -> None:
        """Make a published backup readable without its current WAL sidecars."""
        sidecars = (Path(f"{destination}-wal"), Path(f"{destination}-shm"))
        if not destination.is_file() or not any(path.exists() for path in sidecars):
            return
        connection = apsw.Connection(str(destination))
        try:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            connection.close()

    @staticmethod
    def _park_sqlite_sidecars(
        destination: Path,
        parked: list[tuple[Path, Path]],
    ) -> None:
        """Move leftover destination WAL sidecars off the published names.

        A replacement main file must not be opened beside the previous
        destination's ``-wal``/``-shm`` files. Each successful move is recorded
        before the next one. Those sidecars are parked beside the destination,
        not inside the staging directory, so an in-process failure can restore
        them without hiding the published backup.
        """
        for sidecar in (Path(f"{destination}-wal"), Path(f"{destination}-shm")):
            if not sidecar.exists():
                continue
            parked_path = destination.with_name(
                f".{sidecar.name}.parked-{uuid.uuid4().hex}"
            )
            if parked_path.exists():
                raise FileExistsError(f"backup sidecar park path exists: {parked_path}")
            os.replace(sidecar, parked_path)
            parked.append((sidecar, parked_path))

    @staticmethod
    def _remove_paths(*paths: Path) -> None:
        for path in paths:
            try:
                path.unlink()
            except FileNotFoundError:
                pass

    @staticmethod
    def _unlink_if_owned(
        path: Path,
        inode: tuple[int, int] | None,
    ) -> bool:
        if inode is None:
            return False
        try:
            current = path.stat()
        except FileNotFoundError:
            return False
        if (current.st_dev, current.st_ino) != inode:
            return False
        path.unlink()
        return True

    @staticmethod
    def _preserve_unrestored(
        path: Path,
        intended_destination: Path,
        operation: str,
    ) -> Path:
        recovery_path = intended_destination.with_name(
            f".{intended_destination.name}.{operation}-rollback-{uuid.uuid4().hex}"
        )
        os.link(path, recovery_path)
        path.unlink()
        fsync_directory(recovery_path.parent)
        LOGGER.warning(
            "Preserved unverified %s artifact at %s",
            operation,
            recovery_path,
        )
        return recovery_path

    @staticmethod
    def _paths_alias(left: Path, right: Path) -> bool:
        if left.resolve(strict=False) == right.resolve(strict=False):
            return True
        if not left.exists() or not right.exists():
            return False
        return os.path.samefile(left, right)

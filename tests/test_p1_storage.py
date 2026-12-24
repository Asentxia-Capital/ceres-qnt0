from __future__ import annotations

import json
import os
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import apsw
import jsonschema
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from ceres_contracts import (
    DuckDBHistoryReader,
    EntitlementRegistry,
    LedgerRecord,
    ParquetSegmentStorage,
    ProviderEntitlement,
    ProviderTimestampContract,
    SegmentManifestEntry,
    SqliteStorage,
    StorageEntitlementError,
    StorageLayout,
    StorageReadError,
    StorageRecord,
    StorageTransactionError,
)
from ceres_contracts.schema import SCHEMA_PATH
from ceres_contracts.storage_segments import storage_arrow_schema

FIXTURE_DIR = Path(__file__).parent / "fixtures"
P1_STORAGE_01 = pytest.mark.__getattr__("P1-STORAGE-01")
P1_STORAGE_02 = pytest.mark.__getattr__("P1-STORAGE-02")
P1_STORAGE_03 = pytest.mark.__getattr__("P1-STORAGE-03")
P1_STORAGE_04 = pytest.mark.__getattr__("P1-STORAGE-04")
P1_STORAGE_05 = pytest.mark.__getattr__("P1-STORAGE-05")
AS_OF = 1_704_067_200_000_000_000
STORE_TIME = AS_OF + 10
SCHEMA = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


def test_read_only_connection_waits_for_short_sqlite_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Allow CI scheduling slack here; the persistent-lock test below exercises
    # the unmodified production timeout and refusal behavior.
    monkeypatch.setattr("ceres_contracts.storage_sqlite._READ_BUSY_TIMEOUT_MS", 1000)
    path = tmp_path / "contended.sqlite3"
    writer = apsw.Connection(str(path))
    writer.execute("PRAGMA journal_mode=DELETE")
    writer.execute("CREATE TABLE marker (value INTEGER)")
    writer.execute("BEGIN EXCLUSIVE")
    started = Event()

    def read_schema() -> int:
        started.set()
        with SqliteStorage(path, read_only=True) as reader:
            return int(next(reader.connection.execute("PRAGMA user_version"))[0])

    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(read_schema)
            assert started.wait(timeout=1)
            time.sleep(0.005)
            assert not result.done(), "read must still be waiting on the lock"
            writer.execute("ROLLBACK")
            assert result.result(timeout=2) == 0
    finally:
        writer.close()


def test_read_only_connection_refuses_persistent_sqlite_lock(tmp_path: Path) -> None:
    path = tmp_path / "locked.sqlite3"
    writer = apsw.Connection(str(path))
    writer.execute("PRAGMA journal_mode=DELETE")
    writer.execute("CREATE TABLE marker (value INTEGER)")
    writer.execute("BEGIN EXCLUSIVE")
    started = time.monotonic()
    try:
        with pytest.raises(apsw.BusyError):
            SqliteStorage(path, read_only=True)
        elapsed = time.monotonic() - started
        assert 0.01 <= elapsed < 2
    finally:
        writer.execute("ROLLBACK")
        writer.close()


def load_fixture(name: str) -> dict[str, object]:
    return json.loads(
        (FIXTURE_DIR / name).read_text(encoding="utf-8"),
    )


def entitlement_fixture(**updates: object) -> EntitlementRegistry:
    payload = load_fixture("provider_entitlement.json")
    payload.update(updates)
    entitlement = ProviderEntitlement.model_validate(payload)
    return EntitlementRegistry(
        schema_version="1.0.0",
        records=(entitlement,),
    )


def storage_record_fixture(**updates: object) -> StorageRecord:
    payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "storage_layer": "silver",
        "data_classification": "normalized",
        "source": "synthetic-provider",
        "record_type": "synthetic-option-quote",
        "record_id": "storage-record:synthetic-001",
        "correlation_id": "correlation-storage-001",
        "source_symbol": "SPXW-SYNTHETIC-001",
        "canonical_symbol": "SPXW",
        "sequence_number": 1,
        "revision": 0,
        "event_time_utc": AS_OF,
        "provider_time_utc": AS_OF + 1,
        "received_time_utc": AS_OF + 2,
        "available_time_utc": AS_OF + 3,
        "entitlement_policy": "entitlement:synthetic-options",
        "payload_json": '{"price":"1.25","quantity":"2","synthetic":true}',
    }
    payload.update(updates)
    return StorageRecord.model_validate(payload)


def ledger_record_fixture(**updates: object) -> LedgerRecord:
    payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "ledger_kind": "manual-fill",
        "record_id": "manual-fill:synthetic-001",
        "correlation_id": "correlation-fill-001",
        "created_time_utc": AS_OF,
        "payload_json": (
            '{"instrument":"SPXW-SYNTHETIC-001","quantity":"1","price":"1.25"}'
        ),
    }
    payload.update(updates)
    return LedgerRecord.model_validate(payload)


@P1_STORAGE_01
def test_storage_rejects_non_object_or_non_exact_json_payload() -> None:
    invalid_payloads = (
        "[]",
        '{"price":1.25}',
        '{"price":NaN}',
        '{"a":1,"a":2}',
    )
    for payload_json in invalid_payloads:
        with pytest.raises(ValidationError):
            storage_record_fixture(payload_json=payload_json)


@P1_STORAGE_01
@pytest.mark.parametrize(
    ("layer", "classification"),
    [
        ("bronze", "normalized"),
        ("silver", "raw-provider"),
        ("gold", "normalized"),
    ],
)
def test_storage_layer_requires_matching_payload_classification(
    layer: str,
    classification: str,
) -> None:
    with pytest.raises(ValidationError):
        storage_record_fixture(
            storage_layer=layer,
            data_classification=classification,
        )


@P1_STORAGE_01
def test_storage_record_has_json_schema_parity() -> None:
    record = storage_record_fixture()
    definition = {
        "$ref": "#/$defs/StorageRecord",
        "$defs": SCHEMA["$defs"],
    }

    jsonschema.validate(record.model_dump(mode="json"), definition)
    invalid = record.model_dump(mode="json")
    invalid["unexpected"] = True
    with pytest.raises(ValidationError):
        StorageRecord.model_validate(invalid)
    with pytest.raises(jsonschema.exceptions.ValidationError):
        jsonschema.validate(invalid, definition)


@P1_STORAGE_01
@pytest.mark.parametrize("value", [True, 1.5, -1, "1704067200000000000", float("nan")])
def test_storage_rejects_invalid_timestamp_wire_values(value: object) -> None:
    with pytest.raises(ValidationError):
        storage_record_fixture(event_time_utc=value)


@P1_STORAGE_01
@pytest.mark.parametrize("right", ["denied", "unknown"])
def test_silver_storage_entitlement_fails_closed(
    tmp_path: Path,
    right: str,
) -> None:
    entitlement = entitlement_fixture(
        storage_right=right,
        retention_right="denied",
        retention_days=None,
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        with pytest.raises(StorageEntitlementError):
            storage.write_segment(
                (storage_record_fixture(),),
                entitlement,
                STORE_TIME,
            )


@P1_STORAGE_01
def test_bronze_requires_raw_provider_payload_permission(tmp_path: Path) -> None:
    entitlement = entitlement_fixture(
        data_classification="raw-provider",
        provider_payload_right="denied",
    )
    record = storage_record_fixture(
        storage_layer="bronze",
        data_classification="raw-provider",
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        with pytest.raises(StorageEntitlementError, match="raw-provider"):
            storage.write_segment((record,), entitlement, STORE_TIME)


@P1_STORAGE_01
def test_bronze_requires_exact_entitlement_classification(tmp_path: Path) -> None:
    entitlement = entitlement_fixture(
        data_classification="raw-provider",
        provider_payload_right="allowed",
    )
    record = storage_record_fixture(
        storage_layer="bronze",
        data_classification="raw-opra",
    )

    with ParquetSegmentStorage(tmp_path) as storage:
        with pytest.raises(StorageEntitlementError, match="classification"):
            storage.write_segment((record,), entitlement, STORE_TIME)


@P1_STORAGE_01
@pytest.mark.parametrize(
    ("layer", "record_classification", "entitlement_classification"),
    [
        ("silver", "normalized", "derived"),
        ("gold", "derived", "normalized"),
    ],
)
def test_non_bronze_layer_requires_exact_entitlement_classification(
    tmp_path: Path,
    layer: str,
    record_classification: str,
    entitlement_classification: str,
) -> None:
    entitlement = entitlement_fixture(
        data_classification=entitlement_classification,
    )
    record = storage_record_fixture(
        storage_layer=layer,
        data_classification=record_classification,
    )

    with ParquetSegmentStorage(tmp_path) as storage:
        with pytest.raises(StorageEntitlementError, match="classification"):
            storage.write_segment((record,), entitlement, STORE_TIME)


@P1_STORAGE_01
def test_bronze_silver_gold_paths_are_separate_and_entitlement_gated(
    tmp_path: Path,
) -> None:
    silver_entitlement = entitlement_fixture()
    gold_entitlement = entitlement_fixture(
        data_classification="derived",
    )
    raw_entitlement = entitlement_fixture(
        data_classification="raw-provider",
        provider_payload_right="allowed",
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        bronze = storage.write_segment(
            (
                storage_record_fixture(
                    storage_layer="bronze",
                    data_classification="raw-provider",
                ),
            ),
            raw_entitlement,
            STORE_TIME,
        )
        silver = storage.write_segment(
            (
                storage_record_fixture(
                    record_id="storage-record:synthetic-002",
                    storage_layer="silver",
                    sequence_number=2,
                ),
            ),
            silver_entitlement,
            STORE_TIME,
        )
        gold = storage.write_segment(
            (
                storage_record_fixture(
                    record_id="storage-record:synthetic-003",
                    storage_layer="gold",
                    data_classification="derived",
                    sequence_number=3,
                    record_type="synthetic-summary",
                ),
            ),
            gold_entitlement,
            STORE_TIME,
        )

    assert bronze.relative_path.startswith("bronze/")
    assert silver.relative_path.startswith("silver/")
    assert gold.relative_path.startswith("gold/")
    assert (tmp_path / bronze.relative_path).is_file()
    assert (tmp_path / silver.relative_path).is_file()
    assert (tmp_path / gold.relative_path).is_file()
    assert not any((tmp_path / "gold").rglob("*.tmp"))


@P1_STORAGE_01
def test_silver_index_is_duplicate_and_revision_aware(tmp_path: Path) -> None:
    entitlement = entitlement_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        storage.write_segment((storage_record_fixture(),), entitlement, STORE_TIME)
        duplicate_payload = storage_record_fixture(
            payload_json='{"price":"2.00","quantity":"2","synthetic":true}'
        )
        with pytest.raises(StorageTransactionError, match="manifest registration"):
            storage.write_segment((duplicate_payload,), entitlement, STORE_TIME)
        crash_report = storage.recover(STORE_TIME, quarantine=False)
        assert "unlisted-segment" not in {
            issue.issue_kind for issue in crash_report.issues
        }
        assert len(list((tmp_path / "silver").rglob("*.parquet"))) == 1
        revision = storage_record_fixture(
            revision=1,
            payload_json='{"price":"2.00","quantity":"2","synthetic":true}',
        )
        entry = storage.write_segment((revision,), entitlement, STORE_TIME)

    assert entry.relative_path.startswith("silver/")


@P1_STORAGE_01
def test_storage_rejects_unbounded_or_denied_retention(tmp_path: Path) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        denied = entitlement_fixture(
            retention_right="denied",
            retention_days=None,
        )
        with pytest.raises(StorageEntitlementError, match="retention"):
            storage.write_segment(
                (storage_record_fixture(),),
                denied,
                STORE_TIME,
            )


@P1_STORAGE_01
def test_storage_rejects_record_outside_retention_window(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture(retention_days=1)
    record = storage_record_fixture(
        event_time_utc=AS_OF - 86_400_000_000_001,
        provider_time_utc=AS_OF - 86_400_000_000_000,
        received_time_utc=AS_OF - 86_399_999_999_999,
        available_time_utc=AS_OF - 86_399_999_999_998,
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        with pytest.raises(StorageEntitlementError, match="retention"):
            storage.write_segment((record,), entitlement, STORE_TIME)


@P1_STORAGE_01
def test_exact_segment_retry_returns_committed_entry(tmp_path: Path) -> None:
    entitlement = entitlement_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        first = storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        second = storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )

    assert second == first


@P1_STORAGE_01
def test_segment_rejects_internal_sequence_gaps(tmp_path: Path) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        with pytest.raises(ValueError, match="unique and contiguous"):
            storage.write_segment(
                (
                    storage_record_fixture(),
                    storage_record_fixture(
                        record_id="storage-record:synthetic-003",
                        sequence_number=3,
                    ),
                ),
                entitlement_fixture(),
                STORE_TIME,
            )


@P1_STORAGE_01
def test_storage_rejects_unreviewed_and_expired_entitlements(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture()
    cases = (
        (entitlement, AS_OF - 1),
        (entitlement, entitlement.records[0].expires_at_utc),
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        for candidate, as_of_utc in cases:
            with pytest.raises(StorageEntitlementError):
                storage.write_segment(
                    (storage_record_fixture(),),
                    candidate,
                    as_of_utc,
                )


@P1_STORAGE_02
def test_sqlite_uses_bundled_safe_wal_full_and_separate_ledgers(
    tmp_path: Path,
) -> None:
    with SqliteStorage(tmp_path / "ledger.sqlite3") as storage:
        assert tuple(int(part) for part in apsw.sqlitelibversion().split(".")) >= (
            3,
            51,
            3,
        )
        journal_mode = next(storage.connection.execute("PRAGMA journal_mode"))[0]
        synchronous = next(storage.connection.execute("PRAGMA synchronous"))[0]
        tables = {
            row[0]
            for row in storage.connection.execute(
                "SELECT name FROM sqlite_schema WHERE type='table'"
            )
        }

    assert journal_mode == "wal"
    assert synchronous == 2
    assert {
        "manual_fills",
        "positions",
        "journal_entries",
        "scheduler_jobs",
        "audit_ledger",
        "transactional_outbox",
    } <= tables


@P1_STORAGE_02
def test_ledger_and_outbox_commit_atomically(tmp_path: Path) -> None:
    record = ledger_record_fixture()
    with SqliteStorage(tmp_path / "ledger.sqlite3") as storage:
        receipt = storage.commit_manual_fill(record)
        pending = storage.pending_outbox("synthetic-consumer")

        assert receipt.acknowledged is True
        assert receipt.outbox_message_id == pending[0].message_id
        assert pending[0].record_id == record.record_id
        assert pending[0].payload_json == record.payload_json


@P1_STORAGE_02
def test_manual_fill_is_not_acknowledged_when_commit_clock_is_invalid(
    tmp_path: Path,
) -> None:
    record = ledger_record_fixture()
    with SqliteStorage(
        tmp_path / "ledger.sqlite3",
        clock_ns=lambda: AS_OF - 1,
    ) as storage:
        with pytest.raises(StorageTransactionError, match="clock precedes"):
            storage.commit_manual_fill(record)
        committed = next(
            storage.connection.execute("SELECT COUNT(*) FROM manual_fills")
        )[0]

    assert committed == 0


@P1_STORAGE_02
def test_identical_ledger_recommit_is_idempotent(tmp_path: Path) -> None:
    with SqliteStorage(tmp_path / "ledger.sqlite3") as storage:
        record = ledger_record_fixture()
        first = storage.commit_manual_fill(record)
        second = storage.commit_manual_fill(record)
        fill_count = next(
            storage.connection.execute("SELECT COUNT(*) FROM manual_fills")
        )[0]
        outbox_count = next(
            storage.connection.execute("SELECT COUNT(*) FROM transactional_outbox")
        )[0]

    assert first.outbox_message_id == second.outbox_message_id
    assert fill_count == 1
    assert outbox_count == 1


@P1_STORAGE_02
def test_identical_ledger_retry_reuses_commit_time_after_clock_rollback(
    tmp_path: Path,
) -> None:
    now = AS_OF + 10

    def clock() -> int:
        return now

    with SqliteStorage(tmp_path / "ledger.sqlite3", clock_ns=clock) as storage:
        record = ledger_record_fixture()
        first = storage.commit_manual_fill(record)
        now = AS_OF - 1
        second = storage.commit_manual_fill(record)

    assert second.committed_time_utc == first.committed_time_utc


@P1_STORAGE_02
def test_outbox_redelivery_is_idempotent_and_at_least_once(tmp_path: Path) -> None:
    with SqliteStorage(tmp_path / "ledger.sqlite3") as storage:
        receipt = storage.commit_ledger_entry(ledger_record_fixture())
        message = storage.pending_outbox("consumer-a")[0]
        first = storage.record_outbox_delivery(
            message.message_id,
            "consumer-a",
            AS_OF + 1,
        )
        second = storage.record_outbox_delivery(
            message.message_id,
            "consumer-a",
            AS_OF + 2,
        )

        assert receipt.outbox_message_id == message.message_id
        assert first.duplicate is False
        assert second.duplicate is True
        assert second.delivered_time_utc == first.delivered_time_utc
        assert storage.pending_outbox("consumer-a") == ()
        assert storage.pending_outbox("consumer-b")[0].message_id == message.message_id


@P1_STORAGE_02
def test_ledger_rolls_back_when_outbox_insert_fails(tmp_path: Path) -> None:
    with SqliteStorage(tmp_path / "ledger.sqlite3") as storage:
        storage.connection.execute(
            """
            CREATE TRIGGER fail_outbox
            BEFORE INSERT ON transactional_outbox
            BEGIN
                SELECT RAISE(ABORT, 'synthetic outbox failure');
            END
            """
        )
        with pytest.raises(apsw.ConstraintError, match="synthetic outbox failure"):
            storage.commit_manual_fill(ledger_record_fixture())
        fill_count = next(
            storage.connection.execute("SELECT COUNT(*) FROM manual_fills")
        )[0]

    assert fill_count == 0


@P1_STORAGE_02
def test_ledger_rolls_back_when_commit_is_denied(tmp_path: Path) -> None:
    with SqliteStorage(tmp_path / "ledger.sqlite3") as storage:

        def deny_commit(
            action: int,
            argument_one: str | None,
            *_args: object,
        ) -> int:
            if action == apsw.SQLITE_TRANSACTION and argument_one == "COMMIT":
                return apsw.SQLITE_DENY
            return apsw.SQLITE_OK

        storage.connection.set_authorizer(deny_commit)
        with pytest.raises(apsw.AuthError):
            storage.commit_manual_fill(ledger_record_fixture())
        storage.connection.set_authorizer(None)
        fill_count = next(
            storage.connection.execute("SELECT COUNT(*) FROM manual_fills")
        )[0]

    assert fill_count == 0


@P1_STORAGE_03
def test_backup_integrity_and_restore_round_trip(tmp_path: Path) -> None:
    source_path = tmp_path / "source.sqlite3"
    backup_path = tmp_path / "backup.sqlite3"
    restore_path = tmp_path / "restored.sqlite3"
    record = ledger_record_fixture()
    with SqliteStorage(source_path) as storage:
        storage.commit_manual_fill(record)
        storage.backup_to(backup_path)
        assert storage.integrity_check() == ("ok",)

    SqliteStorage.restore_backup(backup_path, restore_path)
    with SqliteStorage(restore_path) as restored:
        row = next(
            restored.connection.execute(
                "SELECT payload_json FROM manual_fills WHERE record_id = ?",
                (record.record_id,),
            )
        )
        assert restored.integrity_check() == ("ok",)

    assert row[0] == record.payload_json


@P1_STORAGE_03
def test_restore_refuses_existing_destination_without_replace(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source.sqlite3"
    backup = tmp_path / "backup.sqlite3"
    destination = tmp_path / "destination.sqlite3"
    with SqliteStorage(source) as storage:
        storage.commit_manual_fill(ledger_record_fixture())
        storage.backup_to(backup)
    destination.write_bytes(b"occupied")

    with pytest.raises(FileExistsError, match="restore destination exists"):
        SqliteStorage.restore_backup(backup, destination)


@P1_STORAGE_03
def test_restore_replace_removes_stale_wal_and_restores_exact_rows(
    tmp_path: Path,
) -> None:
    source_path = tmp_path / "source.sqlite3"
    backup_path = tmp_path / "backup.sqlite3"
    destination_path = tmp_path / "destination.sqlite3"
    first = ledger_record_fixture()
    second = ledger_record_fixture(
        record_id="manual-fill:synthetic-002",
        correlation_id="correlation-fill-002",
        payload_json='{"instrument":"SPXW-SYNTHETIC-002","quantity":"1"}',
    )
    with SqliteStorage(source_path) as source:
        source.commit_manual_fill(first)
        source.backup_to(backup_path)
        source.commit_manual_fill(second)
        shutil.copyfile(source_path, destination_path)
        for suffix in ("-wal", "-shm"):
            sidecar = Path(f"{source_path}{suffix}")
            if sidecar.is_file():
                shutil.copyfile(sidecar, f"{destination_path}{suffix}")

    SqliteStorage.restore_backup(backup_path, destination_path, replace=True)
    assert not Path(f"{destination_path}-wal").exists()
    assert not Path(f"{destination_path}-shm").exists()

    with SqliteStorage(destination_path) as restored:
        rows = list(
            restored.connection.execute(
                "SELECT record_id FROM manual_fills ORDER BY record_id"
            )
        )
    assert rows == [(first.record_id,)]
    assert not Path(f"{destination_path}-wal").exists()


@P1_STORAGE_03
def test_single_writer_lock_rejects_second_connection(tmp_path: Path) -> None:
    database = tmp_path / "ledger.sqlite3"
    with SqliteStorage(database) as first:
        with pytest.raises(StorageTransactionError, match="writer lock"):
            SqliteStorage(database)
        assert first.integrity_check() == ("ok",)


@P1_STORAGE_03
def test_single_writer_lock_recovers_after_dead_process(
    tmp_path: Path,
) -> None:
    database = tmp_path / "ledger.sqlite3"
    lock = Path(f"{database}.writer.lock")
    lock.write_text("999999999:stale", encoding="utf-8")

    with SqliteStorage(database) as storage:
        assert storage.integrity_check() == ("ok",)

    assert not lock.exists()


@P1_STORAGE_03
def test_backup_failure_removes_temporary_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_contracts import storage_sqlite

    destination = tmp_path / "backup.sqlite3"
    with SqliteStorage(tmp_path / "source.sqlite3") as storage:

        def fail_sync(path: Path) -> None:
            raise OSError("synthetic fsync failure")

        monkeypatch.setattr(storage_sqlite, "fsync_file", fail_sync)
        with pytest.raises(OSError, match="synthetic fsync failure"):
            storage.backup_to(destination)

    assert not destination.exists()
    assert not Path(f"{destination}.tmp").exists()


@P1_STORAGE_03
@pytest.mark.parametrize(
    "suffix",
    ["", "-wal", "-shm"],
)
def test_backup_rejects_active_database_aliases(
    tmp_path: Path,
    suffix: str,
) -> None:
    with SqliteStorage(tmp_path / "ledger.sqlite3") as storage:
        destination = Path(f"{storage.path}{suffix}")
        with pytest.raises(StorageTransactionError, match="active SQLite"):
            storage.backup_to(destination)


@P1_STORAGE_03
def test_backup_rolls_back_previous_file_if_directory_sync_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_contracts import storage_sqlite

    destination = tmp_path / "backup.sqlite3"
    source_path = tmp_path / "source.sqlite3"
    first = ledger_record_fixture()
    second = ledger_record_fixture(
        record_id="manual-fill:synthetic-002",
        correlation_id="correlation-fill-002",
    )
    with SqliteStorage(source_path) as storage:
        storage.commit_manual_fill(first)
        storage.backup_to(destination)
        storage.commit_manual_fill(second)
        real_sync = storage_sqlite.fsync_directory
        calls = 0
        failed = False

        def fail_after_publish(path: Path) -> None:
            nonlocal calls, failed
            calls += 1
            if calls == 2 and not failed:
                failed = True
                raise OSError("synthetic backup directory fsync failure")
            real_sync(path)

        monkeypatch.setattr(storage_sqlite, "fsync_directory", fail_after_publish)
        with pytest.raises(OSError, match="backup directory fsync"):
            storage.backup_to(destination)

    restored = apsw.Connection(
        str(destination),
        flags=apsw.SQLITE_OPEN_READONLY,
    )
    try:
        rows = list(
            restored.execute("SELECT record_id FROM manual_fills ORDER BY record_id")
        )
    finally:
        restored.close()
    assert rows == [(first.record_id,)]


@P1_STORAGE_03
def test_backup_publication_never_clobbers_destination_race(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_contracts import storage_sqlite

    source = tmp_path / "source.sqlite3"
    destination = tmp_path / "backup.sqlite3"
    with SqliteStorage(source) as storage:
        storage.commit_manual_fill(ledger_record_fixture())
        real_link = storage_sqlite.os.link

        def racing_link(src: Path | str, dst: Path | str) -> None:
            Path(dst).write_bytes(b"racing backup")
            real_link(src, dst)

        monkeypatch.setattr(storage_sqlite.os, "link", racing_link)
        with pytest.raises(FileExistsError):
            storage.backup_to(destination)

    assert destination.read_bytes() == b"racing backup"
    assert not Path(f"{destination}.backup.lock").exists()
    assert not Path(f"{destination}.tmp").exists()


@P1_STORAGE_03
def test_backup_publication_discards_destination_wal_sidecars(tmp_path: Path) -> None:
    source = tmp_path / "source.sqlite3"
    destination = tmp_path / "backup.sqlite3"
    fresh = ledger_record_fixture(record_id="manual-fill:fresh")
    stale = ledger_record_fixture(
        record_id="manual-fill:stale",
        correlation_id="correlation-fill-stale",
    )
    with SqliteStorage(destination) as stale_storage:
        stale_storage.connection.execute("PRAGMA wal_autocheckpoint=0")
        stale_storage.commit_manual_fill(stale)
        wal_bytes = Path(f"{destination}-wal").read_bytes()
        shm_bytes = Path(f"{destination}-shm").read_bytes()
    Path(f"{destination}-wal").write_bytes(wal_bytes)
    Path(f"{destination}-shm").write_bytes(shm_bytes)
    with SqliteStorage(source) as storage:
        storage.commit_manual_fill(fresh)
        storage.backup_to(destination)

    assert not Path(f"{destination}-wal").exists()
    assert not Path(f"{destination}-shm").exists()
    assert not any(destination.parent.glob(f".{destination.name}*-wal.parked-*"))
    restored = apsw.Connection(str(destination), flags=apsw.SQLITE_OPEN_READONLY)
    try:
        rows = list(
            restored.execute("SELECT record_id FROM manual_fills ORDER BY record_id")
        )
    finally:
        restored.close()
    assert rows == [(fresh.record_id,)]


@P1_STORAGE_03
def test_backup_keeps_published_file_until_atomic_replace(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_contracts import storage_sqlite

    source = tmp_path / "source.sqlite3"
    destination = tmp_path / "backup.sqlite3"
    first = ledger_record_fixture()
    second = ledger_record_fixture(
        record_id="manual-fill:synthetic-002",
        correlation_id="correlation-fill-002",
    )
    with SqliteStorage(source) as storage:
        storage.commit_manual_fill(first)
        storage.backup_to(destination)
        storage.commit_manual_fill(second)
        real_replace = storage_sqlite.os.replace
        saw_published_backup = False

        def checking_replace(src: Path | str, dst: Path | str) -> None:
            nonlocal saw_published_backup
            if Path(dst) == destination:
                saw_published_backup = True
                assert destination.is_file()
                reader = apsw.Connection(
                    str(destination),
                    flags=apsw.SQLITE_OPEN_READONLY,
                )
                try:
                    rows = list(
                        reader.execute(
                            "SELECT record_id FROM manual_fills ORDER BY record_id"
                        )
                    )
                finally:
                    reader.close()
                assert rows == [(first.record_id,)]
            real_replace(src, dst)

        monkeypatch.setattr(storage_sqlite.os, "replace", checking_replace)
        storage.backup_to(destination)

    assert saw_published_backup is True
    restored = apsw.Connection(str(destination), flags=apsw.SQLITE_OPEN_READONLY)
    try:
        rows = list(
            restored.execute("SELECT record_id FROM manual_fills ORDER BY record_id")
        )
    finally:
        restored.close()
    assert rows == [(first.record_id,), (second.record_id,)]


@P1_STORAGE_03
def test_backup_restores_published_rows_if_replace_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_contracts import storage_sqlite

    source = tmp_path / "source.sqlite3"
    destination = tmp_path / "backup.sqlite3"
    fresh = ledger_record_fixture(record_id="manual-fill:fresh")
    stale = ledger_record_fixture(
        record_id="manual-fill:stale",
        correlation_id="correlation-fill-stale",
    )
    with SqliteStorage(destination) as stale_storage:
        stale_storage.connection.execute("PRAGMA wal_autocheckpoint=0")
        stale_storage.commit_manual_fill(stale)
        wal_bytes = Path(f"{destination}-wal").read_bytes()
        shm_bytes = Path(f"{destination}-shm").read_bytes()
    Path(f"{destination}-wal").write_bytes(wal_bytes)
    Path(f"{destination}-shm").write_bytes(shm_bytes)
    with SqliteStorage(source) as storage:
        storage.commit_manual_fill(fresh)
        real_replace = storage_sqlite.os.replace

        def fail_main_replace(src: Path | str, dst: Path | str) -> None:
            if Path(dst) == destination:
                raise OSError("synthetic main replace failure")
            real_replace(src, dst)

        monkeypatch.setattr(storage_sqlite.os, "replace", fail_main_replace)
        with pytest.raises(OSError, match="synthetic main replace failure"):
            storage.backup_to(destination)

    assert destination.is_file()
    assert not any(destination.parent.glob(f".{destination.name}*.parked-*"))
    restored = apsw.Connection(str(destination), flags=apsw.SQLITE_OPEN_READONLY)
    try:
        rows = list(
            restored.execute("SELECT record_id FROM manual_fills ORDER BY record_id")
        )
    finally:
        restored.close()
    assert rows == [(stale.record_id,)]


@P1_STORAGE_03
def test_backup_restores_sidecar_when_later_park_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_contracts import storage_sqlite

    source = tmp_path / "source.sqlite3"
    destination = tmp_path / "backup.sqlite3"
    stale = ledger_record_fixture(
        record_id="manual-fill:stale",
        correlation_id="correlation-fill-stale",
    )
    with SqliteStorage(destination) as stale_storage:
        stale_storage.connection.execute("PRAGMA wal_autocheckpoint=0")
        stale_storage.commit_manual_fill(stale)
        wal_bytes = Path(f"{destination}-wal").read_bytes()
        shm_bytes = Path(f"{destination}-shm").read_bytes()
    Path(f"{destination}-wal").write_bytes(wal_bytes)
    Path(f"{destination}-shm").write_bytes(shm_bytes)
    monkeypatch.setattr(
        SqliteStorage,
        "_checkpoint_published_backup",
        staticmethod(lambda path: None),
    )
    with SqliteStorage(source) as storage:
        storage.commit_manual_fill(ledger_record_fixture())
        real_replace = storage_sqlite.os.replace
        replacements = 0

        def fail_second_park(src: Path | str, dst: Path | str) -> None:
            nonlocal replacements
            replacements += 1
            if replacements == 2:
                raise OSError("synthetic sidecar park failure")
            real_replace(src, dst)

        monkeypatch.setattr(storage_sqlite.os, "replace", fail_second_park)
        with pytest.raises(OSError, match="synthetic sidecar park failure"):
            storage.backup_to(destination)

    assert Path(f"{destination}-wal").is_file()
    assert Path(f"{destination}-shm").is_file()
    restored = apsw.Connection(str(destination), flags=apsw.SQLITE_OPEN_READONLY)
    try:
        rows = list(
            restored.execute("SELECT record_id FROM manual_fills ORDER BY record_id")
        )
    finally:
        restored.close()
    assert rows == [(stale.record_id,)]


@P1_STORAGE_03
def test_restore_failure_removes_temporary_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_contracts import storage_sqlite

    source = tmp_path / "source.sqlite3"
    backup = tmp_path / "backup.sqlite3"
    destination = tmp_path / "destination.sqlite3"
    with SqliteStorage(source) as storage:
        storage.commit_manual_fill(ledger_record_fixture())
        storage.backup_to(backup)

    def fail_sync(path: Path) -> None:
        raise OSError("synthetic fsync failure")

    monkeypatch.setattr(storage_sqlite, "fsync_file", fail_sync)
    with pytest.raises(OSError, match="synthetic fsync failure"):
        SqliteStorage.restore_backup(backup, destination)

    assert not destination.exists()
    assert not Path(f"{destination}.tmp").exists()
    assert not Path(f"{destination}.writer.lock").exists()


@P1_STORAGE_03
def test_restore_rechecks_destination_after_writer_lock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_contracts import storage_sqlite

    source = tmp_path / "source.sqlite3"
    backup = tmp_path / "backup.sqlite3"
    destination = tmp_path / "destination.sqlite3"
    with SqliteStorage(source) as storage:
        storage.commit_manual_fill(ledger_record_fixture())
        storage.backup_to(backup)
    real_open = storage_sqlite.os.open
    injected = False

    def racing_open(
        path: Path | str,
        flags: int,
        *args: object,
        **kwargs: object,
    ) -> int:
        nonlocal injected
        descriptor = real_open(path, flags, *args, **kwargs)
        if not injected and Path(path).name == f"{destination.name}.writer.lock":
            destination.write_bytes(b"racing destination")
            injected = True
        return descriptor

    monkeypatch.setattr(storage_sqlite.os, "open", racing_open)
    with pytest.raises(FileExistsError, match="restore destination exists"):
        SqliteStorage.restore_backup(backup, destination)

    assert destination.read_bytes() == b"racing destination"


@P1_STORAGE_03
def test_restore_no_replace_does_not_clobber_at_publication_race(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_contracts import storage_sqlite

    source = tmp_path / "source.sqlite3"
    backup = tmp_path / "backup.sqlite3"
    destination = tmp_path / "destination.sqlite3"
    with SqliteStorage(source) as storage:
        storage.commit_manual_fill(ledger_record_fixture())
        storage.backup_to(backup)
    real_link = storage_sqlite.os.link

    def racing_link(src: Path | str, dst: Path | str) -> None:
        Path(dst).write_bytes(b"racing publication")
        real_link(src, dst)

    monkeypatch.setattr(storage_sqlite.os, "link", racing_link)
    with pytest.raises(FileExistsError):
        SqliteStorage.restore_backup(backup, destination)

    assert destination.read_bytes() == b"racing publication"
    assert not Path(f"{destination}.tmp").exists()


@P1_STORAGE_03
def test_restore_hardlink_cleanup_failure_rolls_back_publication(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.sqlite3"
    backup = tmp_path / "backup.sqlite3"
    destination = tmp_path / "destination.sqlite3"
    with SqliteStorage(source) as storage:
        storage.commit_manual_fill(ledger_record_fixture())
        storage.backup_to(backup)
    real_unlink = Path.unlink
    failed = False

    def fail_temp_unlink(path: Path, *args: object, **kwargs: object) -> None:
        nonlocal failed
        if (
            path.name == "database.sqlite3"
            and ".restore-" in path.parent.name
            and not failed
        ):
            failed = True
            raise OSError("synthetic temp unlink failure")
        real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", fail_temp_unlink)
    with pytest.raises(OSError, match="temp unlink"):
        SqliteStorage.restore_backup(backup, destination)

    assert not destination.exists()
    assert not Path(f"{destination}.writer.lock").exists()


@P1_STORAGE_03
def test_restore_rolls_back_existing_database_if_durable_publish_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_contracts import storage_sqlite

    source_path = tmp_path / "source.sqlite3"
    backup_path = tmp_path / "backup.sqlite3"
    destination_path = tmp_path / "destination.sqlite3"
    first = ledger_record_fixture()
    second = ledger_record_fixture(
        record_id="manual-fill:synthetic-002",
        correlation_id="correlation-fill-002",
    )
    with SqliteStorage(source_path) as source:
        source.commit_manual_fill(first)
        source.backup_to(backup_path)
        source.commit_manual_fill(second)
        shutil.copyfile(source_path, destination_path)
        for suffix in ("-wal", "-shm"):
            source_sidecar = Path(f"{source_path}{suffix}")
            if source_sidecar.is_file():
                shutil.copyfile(source_sidecar, f"{destination_path}{suffix}")

    real_sync = storage_sqlite.fsync_directory
    calls = 0
    failed = False

    def fail_after_publish(path: Path) -> None:
        nonlocal calls, failed
        calls += 1
        if calls == 2 and not failed:
            failed = True
            raise OSError("synthetic post-replace directory fsync failure")
        real_sync(path)

    monkeypatch.setattr(storage_sqlite, "fsync_directory", fail_after_publish)
    with pytest.raises(OSError, match="post-replace directory fsync"):
        SqliteStorage.restore_backup(
            backup_path,
            destination_path,
            replace=True,
        )

    with SqliteStorage(destination_path) as restored:
        rows = list(
            restored.connection.execute(
                "SELECT record_id FROM manual_fills ORDER BY record_id"
            )
        )
    assert rows == [(first.record_id,), (second.record_id,)]


@P1_STORAGE_04
def test_parquet_segment_preserves_exact_decimal_string(tmp_path: Path) -> None:
    entitlement = entitlement_fixture()
    record = storage_record_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment((record,), entitlement, STORE_TIME)

    table = pq.read_table(tmp_path / entry.relative_path)
    assert table.column("payload_json").to_pylist() == [record.payload_json]
    assert json.loads(table.column("payload_json")[0].as_py())["price"] == "1.25"
    assert entry.sha256


@P1_STORAGE_04
def test_segment_registration_failure_removes_renamed_segment(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:

        def fail_registration(*args: object, **kwargs: object) -> None:
            raise apsw.ConstraintError("synthetic manifest failure")

        monkeypatch.setattr(storage.manifest, "register_segment", fail_registration)
        with pytest.raises(StorageTransactionError, match="manifest registration"):
            storage.write_segment(
                (storage_record_fixture(),),
                entitlement_fixture(),
                STORE_TIME,
            )

    assert not any((tmp_path / "silver").rglob("*.parquet"))


@P1_STORAGE_04
def test_segment_publication_never_clobbers_destination_race(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_contracts import storage_segments

    with ParquetSegmentStorage(tmp_path) as storage:
        real_link = storage_segments.os.link

        def racing_link(src: Path | str, dst: Path | str) -> None:
            Path(dst).write_bytes(b"racing segment")
            real_link(src, dst)

        monkeypatch.setattr(storage_segments.os, "link", racing_link)
        with pytest.raises(StorageTransactionError, match="manifest registration"):
            storage.write_segment(
                (storage_record_fixture(),),
                entitlement_fixture(),
                STORE_TIME,
            )
        created = list((tmp_path / "silver").rglob("*.parquet"))

    assert len(created) == 1
    assert created[0].read_bytes() == b"racing segment"


@P1_STORAGE_04
def test_recovery_hashes_and_parses_same_exact_buffer(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment(
            (storage_record_fixture(),),
            entitlement_fixture(),
            STORE_TIME,
        )
        path = tmp_path / entry.relative_path
        original_read_bytes = Path.read_bytes
        reads = 0

        def guarded_read_bytes(target: Path) -> bytes:
            nonlocal reads
            reads += 1
            content = original_read_bytes(target)
            if target == path and reads == 1:
                path.write_bytes(b"switched after one read")
            return content

        monkeypatch.setattr(Path, "read_bytes", guarded_read_bytes)
        report = storage.recover(STORE_TIME, quarantine=False)

    assert not any(
        issue.issue_kind in {"checksum-mismatch", "segment-row-mismatch"}
        for issue in report.issues
    )
    assert reads == 1


@P1_STORAGE_04
def test_direct_manifest_registration_validates_entry_record_identity(
    tmp_path: Path,
) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        record = storage_record_fixture()
        entry = storage.write_segment(
            (record,),
            entitlement_fixture(),
            STORE_TIME,
        )
        mismatched = entry.model_copy(update={"record_type": "other-record"})
        with pytest.raises(StorageTransactionError, match="entry identity"):
            storage.manifest.register_segment(mismatched, (record,))


@P1_STORAGE_04
def test_existing_storage_schema_is_migrated_to_layer_scoped_index(
    tmp_path: Path,
) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        storage.write_segment(
            (storage_record_fixture(),),
            entitlement_fixture(),
            STORE_TIME,
        )
    database = tmp_path / "state" / "storage.sqlite3"
    old = apsw.Connection(str(database))
    old.execute(
        """
        ALTER TABLE segment_records RENAME TO segment_records_current
        """
    )
    old.execute(
        """
        CREATE TABLE segment_records (
            record_id TEXT NOT NULL,
            revision INTEGER NOT NULL,
            segment_id TEXT NOT NULL,
            sequence_number INTEGER NOT NULL,
            PRIMARY KEY (record_id, revision),
            FOREIGN KEY (segment_id) REFERENCES segment_manifest(segment_id)
        ) WITHOUT ROWID
        """
    )
    old.execute(
        """
        INSERT INTO segment_records
            (record_id, revision, segment_id, sequence_number)
        SELECT record_id, revision, segment_id, sequence_number
        FROM segment_records_current
        """
    )
    old.execute("DROP TABLE segment_records_current")
    old.execute("PRAGMA user_version=0")
    old.close()

    with SqliteStorage(database) as migrated:
        columns = {
            str(row[1])
            for row in migrated.connection.execute("PRAGMA table_info(segment_records)")
        }
        migrated.connection.execute(
            """
            INSERT INTO segment_records
                (storage_layer, record_id, revision, segment_id,
                 sequence_number)
            SELECT 'gold', record_id, revision, segment_id, sequence_number
            FROM segment_records
            LIMIT 1
            """
        )
        assert next(migrated.connection.execute("PRAGMA user_version"))[0] == 3

    assert "storage_layer" in columns


@P1_STORAGE_04
def test_storage_schema_migration_rejects_orphaned_index_rows(
    tmp_path: Path,
) -> None:
    database = tmp_path / "legacy.sqlite3"
    old = apsw.Connection(str(database))
    old.execute(
        """
        CREATE TABLE segment_manifest (
            segment_id TEXT PRIMARY KEY,
            registration_number INTEGER NOT NULL UNIQUE,
            relative_path TEXT NOT NULL UNIQUE,
            entry_json TEXT NOT NULL
        ) WITHOUT ROWID
        """
    )
    old.execute(
        """
        CREATE TABLE segment_records (
            record_id TEXT NOT NULL,
            revision INTEGER NOT NULL,
            segment_id TEXT NOT NULL,
            sequence_number INTEGER NOT NULL,
            PRIMARY KEY (record_id, revision)
        ) WITHOUT ROWID
        """
    )
    old.execute(
        """
        INSERT INTO segment_records VALUES (?, ?, ?, ?)
        """,
        (
            "storage-record:orphan",
            0,
            "segment:missing",
            1,
        ),
    )
    old.execute("PRAGMA user_version=0")
    old.close()

    with pytest.raises(StorageTransactionError, match="orphaned"):
        SqliteStorage(database)


@P1_STORAGE_04
def test_storage_schema_migration_preserves_outbox_deliveries(
    tmp_path: Path,
) -> None:
    database = tmp_path / "legacy.sqlite3"
    with SqliteStorage(database) as storage:
        storage.commit_manual_fill(ledger_record_fixture())
        message = storage.pending_outbox("consumer-a")[0]
        storage.record_outbox_delivery(message.message_id, "consumer-a", AS_OF + 1)
    old = apsw.Connection(str(database))
    old.execute("PRAGMA foreign_keys=OFF")
    old.execute("ALTER TABLE outbox_deliveries RENAME TO outbox_deliveries_current")
    old.execute(
        "ALTER TABLE transactional_outbox RENAME TO transactional_outbox_current"
    )
    old.execute(
        """
        CREATE TABLE transactional_outbox (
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
    old.execute(
        """
        CREATE TABLE outbox_deliveries (
            message_id TEXT NOT NULL,
            consumer_id TEXT NOT NULL,
            delivered_time_utc INTEGER NOT NULL,
            PRIMARY KEY (message_id, consumer_id),
            FOREIGN KEY (message_id) REFERENCES transactional_outbox(message_id)
        ) WITHOUT ROWID
        """
    )
    old.execute(
        """
        INSERT INTO transactional_outbox
            (message_id, ledger_kind, record_id, correlation_id, payload_json,
             created_time_utc, delivery_attempts)
        SELECT message_id, ledger_kind, record_id, correlation_id, payload_json,
               created_time_utc, delivery_attempts
        FROM transactional_outbox_current
        """
    )
    old.execute(
        """
        INSERT INTO outbox_deliveries
            (message_id, consumer_id, delivered_time_utc)
        SELECT message_id, consumer_id, delivered_time_utc
        FROM outbox_deliveries_current
        """
    )
    old.execute("DROP TABLE outbox_deliveries_current")
    old.execute("DROP TABLE transactional_outbox_current")
    old.execute("PRAGMA user_version=1")
    old.close()

    with SqliteStorage(database) as migrated:
        delivery = next(
            migrated.connection.execute(
                """
                SELECT message_id, consumer_id, delivered_time_utc
                FROM outbox_deliveries
                """
            )
        )
        assert list(migrated.connection.execute("PRAGMA foreign_key_check")) == []

    assert delivery == (message.message_id, "consumer-a", AS_OF + 1)


@P1_STORAGE_04
@pytest.mark.parametrize(
    "relative_path",
    [
        "../silver/synthetic-provider/" + "0" * 64 + ".parquet",
        "silver/Synthetic-Provider/" + "0" * 64 + ".parquet",
        "silver/synthetic_provider/" + "0" * 64 + ".parquet",
        "silver/synthetic-provider/not-a-checksum.parquet",
        "ui/synthetic-provider/" + "0" * 64 + ".parquet",
    ],
)
def test_manifest_restricts_canonical_relative_paths(
    tmp_path: Path,
    relative_path: str,
) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment(
            (storage_record_fixture(),),
            entitlement_fixture(),
            STORE_TIME,
        )
    payload = entry.model_dump(mode="json")
    payload["relative_path"] = relative_path
    with pytest.raises(ValidationError):
        SegmentManifestEntry.model_validate(payload)


@P1_STORAGE_04
def test_record_revision_index_is_scoped_by_storage_layer(
    tmp_path: Path,
) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        silver = storage.write_segment(
            (storage_record_fixture(),),
            entitlement_fixture(),
            STORE_TIME,
        )
        gold = storage.write_segment(
            (
                storage_record_fixture(
                    storage_layer="gold",
                    data_classification="derived",
                ),
            ),
            entitlement_fixture(data_classification="derived"),
            STORE_TIME,
        )

    assert silver.segment_id != gold.segment_id


@P1_STORAGE_04
def test_recovery_quarantines_temp_unlisted_and_checksum_mismatch(
    tmp_path: Path,
) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        entitlement = entitlement_fixture()
        entry = storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        listed = tmp_path / entry.relative_path
        corrupt = listed.with_name("corrupt.parquet")
        shutil.copyfile(listed, corrupt)
        with listed.open("ab") as corrupt_file:
            corrupt_file.write(b"corrupt")
            corrupt_file.flush()
            os.fsync(corrupt_file.fileno())
        orphan_temp = listed.with_name("orphan.parquet.tmp")
        orphan_temp.write_bytes(b"partial")
        report = storage.recover(AS_OF + 10_000_000_000)

    issue_kinds = {issue.issue_kind for issue in report.issues}
    assert {"orphan-temp", "unlisted-segment", "checksum-mismatch"} <= issue_kinds
    assert all(
        issue.quarantined_path
        for issue in report.issues
        if issue.issue_kind in {"orphan-temp", "unlisted-segment", "checksum-mismatch"}
    )


@P1_STORAGE_04
def test_recovery_reports_missing_files_and_sequence_time_ranges(
    tmp_path: Path,
) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        entitlement = entitlement_fixture()
        first = storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        storage.write_segment(
            (
                storage_record_fixture(
                    record_id="storage-record:synthetic-003",
                    sequence_number=3,
                    event_time_utc=AS_OF + 5_000_000_000,
                    provider_time_utc=AS_OF + 5_000_000_001,
                    received_time_utc=AS_OF + 5_000_000_002,
                    available_time_utc=AS_OF + 5_000_000_003,
                ),
            ),
            entitlement,
            AS_OF + 5_000_000_003,
        )
        (tmp_path / first.relative_path).unlink()
        report = storage.recover(
            AS_OF + 10_000_000_000,
            expected_time_step_ns=1_000_000_000,
            quarantine=False,
        )

    assert {"missing-segment", "missing-sequence-range", "missing-time-range"} <= {
        issue.issue_kind for issue in report.issues
    }


@P1_STORAGE_04
def test_recovery_allows_same_sequence_revision(tmp_path: Path) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        entitlement = entitlement_fixture()
        storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        storage.write_segment(
            (
                storage_record_fixture(
                    revision=1,
                    payload_json='{"price":"1.30","quantity":"2","synthetic":true}',
                ),
            ),
            entitlement,
            STORE_TIME,
        )
        report = storage.recover(STORE_TIME, quarantine=False)

    assert "overlapping-sequence-range" not in {
        issue.issue_kind for issue in report.issues
    }


@P1_STORAGE_04
def test_recovery_tracks_union_across_nested_revision(tmp_path: Path) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        entitlement = entitlement_fixture()
        base_records = tuple(
            storage_record_fixture(
                record_id=f"storage-record:synthetic-{sequence:03d}",
                sequence_number=sequence,
                event_time_utc=AS_OF + sequence,
                provider_time_utc=AS_OF + sequence,
                received_time_utc=AS_OF + sequence,
                available_time_utc=AS_OF + sequence,
            )
            for sequence in range(1, 4)
        )
        storage.write_segment(base_records, entitlement, STORE_TIME)
        storage.write_segment(
            (
                storage_record_fixture(
                    record_id="storage-record:synthetic-002",
                    sequence_number=2,
                    revision=1,
                    event_time_utc=AS_OF + 2,
                    provider_time_utc=AS_OF + 2,
                    received_time_utc=AS_OF + 2,
                    available_time_utc=AS_OF + 2,
                    payload_json='{"price":"1.30","quantity":"2","synthetic":true}',
                ),
            ),
            entitlement,
            STORE_TIME,
        )
        storage.write_segment(
            (
                storage_record_fixture(
                    record_id="storage-record:synthetic-004",
                    sequence_number=4,
                    event_time_utc=AS_OF + 4,
                    provider_time_utc=AS_OF + 4,
                    received_time_utc=AS_OF + 4,
                    available_time_utc=AS_OF + 4,
                ),
            ),
            entitlement,
            STORE_TIME,
        )
        report = storage.recover(
            STORE_TIME,
            expected_time_step_ns=1,
            quarantine=False,
        )

    issues = {issue.issue_kind for issue in report.issues}
    assert "overlapping-sequence-range" not in issues
    assert "missing-sequence-range" not in issues
    assert "missing-time-range" not in issues


@P1_STORAGE_04
def test_recovery_does_not_hide_invalid_overlap_behind_revision(
    tmp_path: Path,
) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        entitlement = entitlement_fixture()
        base_records = tuple(
            storage_record_fixture(
                record_id=f"storage-record:synthetic-{sequence:03d}",
                sequence_number=sequence,
                event_time_utc=AS_OF + sequence,
                provider_time_utc=AS_OF + sequence,
                received_time_utc=AS_OF + sequence,
                available_time_utc=AS_OF + sequence,
            )
            for sequence in range(1, 4)
        )
        storage.write_segment(base_records, entitlement, STORE_TIME)
        storage.write_segment(
            (
                storage_record_fixture(
                    record_id="storage-record:synthetic-002",
                    sequence_number=2,
                    revision=1,
                    event_time_utc=AS_OF + 2,
                    provider_time_utc=AS_OF + 2,
                    received_time_utc=AS_OF + 2,
                    available_time_utc=AS_OF + 2,
                ),
            ),
            entitlement,
            STORE_TIME,
        )
        storage.write_segment(
            (
                storage_record_fixture(
                    record_id="storage-record:synthetic-999",
                    sequence_number=2,
                    event_time_utc=AS_OF + 2,
                    provider_time_utc=AS_OF + 2,
                    received_time_utc=AS_OF + 2,
                    available_time_utc=AS_OF + 2,
                ),
            ),
            entitlement,
            STORE_TIME,
        )
        report = storage.recover(STORE_TIME, quarantine=False)

    assert "overlapping-sequence-range" in {issue.issue_kind for issue in report.issues}


@P1_STORAGE_04
def test_recovery_rejects_lower_revision_after_higher_revision(
    tmp_path: Path,
) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        entitlement = entitlement_fixture()
        storage.write_segment(
            (
                storage_record_fixture(
                    revision=2,
                    payload_json='{"price":"1.40","quantity":"2","synthetic":true}',
                ),
            ),
            entitlement,
            STORE_TIME,
        )
        storage.write_segment(
            (
                storage_record_fixture(
                    revision=1,
                    payload_json='{"price":"1.30","quantity":"2","synthetic":true}',
                ),
            ),
            entitlement,
            STORE_TIME,
        )
        report = storage.recover(STORE_TIME, quarantine=False)

    assert "overlapping-sequence-range" in {issue.issue_kind for issue in report.issues}


@P1_STORAGE_04
def test_recovery_detects_internal_segment_sequence_gap(tmp_path: Path) -> None:
    with ParquetSegmentStorage(tmp_path) as storage:
        entitlement = entitlement_fixture()
        entry = storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        third = storage_record_fixture(
            record_id="storage-record:synthetic-003",
            sequence_number=3,
            event_time_utc=AS_OF + 2,
            provider_time_utc=AS_OF + 3,
            received_time_utc=AS_OF + 4,
            available_time_utc=AS_OF + 5,
        )
        rows = [
            storage_record_fixture().model_dump(mode="json"),
            third.model_dump(mode="json"),
        ]
        table = pa.Table.from_pylist(rows, schema=storage_arrow_schema())
        path = tmp_path / entry.relative_path
        pq.write_table(table, path)
        tampered_entry = entry.model_copy(
            update={
                "sequence_end": 3,
                "row_count": 2,
                "byte_size": path.stat().st_size,
                "sha256": storage._sha256(path),
                "event_time_end_utc": third.event_time_utc,
                "available_time_end_utc": third.available_time_utc,
            }
        )
        storage.manifest.connection.execute(
            "UPDATE segment_manifest SET entry_json = ? WHERE segment_id = ?",
            (tampered_entry.model_dump_json(), entry.segment_id),
        )
        storage.manifest.connection.execute(
            """
            INSERT INTO segment_records
                (storage_layer, record_id, revision, segment_id,
                 sequence_number)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                entry.storage_layer,
                third.record_id,
                third.revision,
                entry.segment_id,
                third.sequence_number,
            ),
        )
        report = storage.recover(STORE_TIME, quarantine=False)

    assert "internal-sequence-gap" in {issue.issue_kind for issue in report.issues}


@P1_STORAGE_05
def test_duckdb_arrow_reads_synthetic_history_without_mutation(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        reader = DuckDBHistoryReader(StorageLayout(tmp_path), memory_limit="64MB")
        table = reader.read(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=AS_OF + 10,
            entitlement=entitlement,
            as_of_utc=STORE_TIME,
        )

    assert table.num_rows == 1
    assert table.column("record_id").to_pylist() == ["storage-record:synthetic-001"]
    assert json.loads(table.column("payload_json")[0].as_py())["price"] == "1.25"


@P1_STORAGE_05
@pytest.mark.parametrize(
    ("root_marker", "forged_root"),
    [
        ("[x]", "rootx"),
        ("[ab]", "roota"),
        ("[a-c]", "rootb"),
    ],
)
def test_duckdb_reads_exact_manifest_paths_without_glob_expansion(
    tmp_path: Path,
    root_marker: str,
    forged_root: str,
) -> None:
    entitlement = entitlement_fixture()
    root = tmp_path / f"root{root_marker}"
    with ParquetSegmentStorage(root) as storage:
        entry = storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        forged_root_path = tmp_path / forged_root
        forged_segment = forged_root_path / entry.relative_path
        forged_segment.parent.mkdir(parents=True, exist_ok=True)
        forged_record = storage_record_fixture(
            record_id="storage-record:forged",
            payload_json='{"price":"999.00","synthetic":true}',
        )
        pq.write_table(
            pa.Table.from_pylist(
                [forged_record.model_dump(mode="json")],
                schema=storage_arrow_schema(),
            ),
            forged_segment,
        )
        table = DuckDBHistoryReader(StorageLayout(root)).read(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=AS_OF + 10,
            entitlement=entitlement,
            as_of_utc=STORE_TIME,
        )

    assert table.column("record_id").to_pylist() == ["storage-record:synthetic-001"]


@P1_STORAGE_05
def test_duckdb_can_select_latest_silver_revision(tmp_path: Path) -> None:
    entitlement = entitlement_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        storage.write_segment(
            (
                storage_record_fixture(
                    revision=1,
                    payload_json='{"price":"1.30","quantity":"2","synthetic":true}',
                ),
            ),
            entitlement,
            STORE_TIME,
        )
        table = DuckDBHistoryReader(StorageLayout(tmp_path)).read(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=AS_OF + 10,
            entitlement=entitlement,
            as_of_utc=STORE_TIME,
            latest_revisions_only=True,
        )

    assert table.num_rows == 1
    assert table.column("revision").to_pylist() == [1]


@P1_STORAGE_05
def test_duckdb_ignores_unlisted_segments_and_rejects_corrupt_manifest_entries(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        listed = tmp_path / entry.relative_path
        unlisted = listed.with_name("unlisted.parquet")
        shutil.copyfile(listed, unlisted)
        reader = DuckDBHistoryReader(StorageLayout(tmp_path), memory_limit="64MB")
        assert (
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=entitlement,
                as_of_utc=STORE_TIME,
            ).num_rows
            == 1
        )
        with listed.open("ab") as corrupt_file:
            corrupt_file.write(b"corrupt")
        with pytest.raises(StorageReadError, match="checksum mismatch"):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=entitlement,
                as_of_utc=STORE_TIME,
            )


@P1_STORAGE_05
def test_duckdb_revalidates_segment_classification_and_identity(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        path = tmp_path / entry.relative_path
        forged = storage_record_fixture(
            storage_layer="bronze",
            data_classification="raw-provider",
        )
        table = pa.Table.from_pylist(
            [forged.model_dump(mode="json")],
            schema=storage_arrow_schema(),
        )
        pq.write_table(table, path)
        changed = entry.model_copy(
            update={
                "byte_size": path.stat().st_size,
                "sha256": storage._sha256(path),
            }
        )
        storage.manifest.connection.execute(
            "UPDATE segment_manifest SET entry_json = ? WHERE segment_id = ?",
            (changed.model_dump_json(), entry.segment_id),
        )
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))

        with pytest.raises(StorageReadError, match="identity"):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=entitlement,
                as_of_utc=STORE_TIME,
            )


@P1_STORAGE_05
def test_duckdb_rejects_manifest_without_entitlement_evidence(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        legacy = entry.model_copy(
            update={
                "entitlement_snapshot_json": None,
                "entitlement_fingerprint": None,
                "authorization_time_utc": None,
            }
        )
        storage.manifest.connection.execute(
            "UPDATE segment_manifest SET entry_json = ? WHERE segment_id = ?",
            (legacy.model_dump_json(), entry.segment_id),
        )
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))
        with pytest.raises(StorageReadError, match="entitlement evidence"):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=entitlement,
                as_of_utc=STORE_TIME,
            )


@P1_STORAGE_05
def test_duckdb_rejects_record_outside_retention_window(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture(retention_days=1)
    with ParquetSegmentStorage(tmp_path) as storage:
        storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))
        with pytest.raises(StorageReadError, match="retention window"):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=entitlement,
                as_of_utc=AS_OF + 86_400_000_000_100,
            )


@P1_STORAGE_05
def test_duckdb_rejects_checksum_valid_internal_sequence_gap(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        path = tmp_path / entry.relative_path
        first = storage_record_fixture()
        third = storage_record_fixture(
            record_id="storage-record:synthetic-003",
            sequence_number=3,
            event_time_utc=AS_OF + 2,
            provider_time_utc=AS_OF + 3,
            received_time_utc=AS_OF + 4,
            available_time_utc=AS_OF + 5,
        )
        table = pa.Table.from_pylist(
            [
                first.model_dump(mode="json"),
                third.model_dump(mode="json"),
            ],
            schema=storage_arrow_schema(),
        )
        pq.write_table(table, path)
        changed = entry.model_copy(
            update={
                "sequence_end": 3,
                "row_count": 2,
                "byte_size": path.stat().st_size,
                "sha256": storage._sha256(path),
                "event_time_end_utc": third.event_time_utc,
                "available_time_end_utc": third.available_time_utc,
            }
        )
        storage.manifest.connection.execute(
            "UPDATE segment_manifest SET entry_json = ? WHERE segment_id = ?",
            (changed.model_dump_json(), entry.segment_id),
        )
        storage.manifest.connection.execute(
            """
            INSERT INTO segment_records
                (storage_layer, record_id, revision, segment_id,
                 sequence_number)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                entry.storage_layer,
                third.record_id,
                third.revision,
                entry.segment_id,
                third.sequence_number,
            ),
        )
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))

        with pytest.raises(StorageReadError, match="manifest ranges"):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=entitlement,
                as_of_utc=STORE_TIME,
            )


@P1_STORAGE_05
def test_duckdb_rejects_unsafe_memory_limit_syntax(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="memory_limit"):
        DuckDBHistoryReader(StorageLayout(tmp_path), memory_limit="64MB; PRAGMA")


@P1_STORAGE_05
def test_duckdb_rejects_unknown_read_purpose(tmp_path: Path) -> None:
    reader = DuckDBHistoryReader(StorageLayout(tmp_path))
    with pytest.raises(ValueError, match="purpose"):
        reader.read(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=AS_OF + 10,
            entitlement=entitlement_fixture(),
            as_of_utc=STORE_TIME,
            purpose="unknown",
        )


@P1_STORAGE_05
@pytest.mark.parametrize("display_right", ["denied", "unknown"])
def test_duckdb_read_fails_closed_without_display_right(
    tmp_path: Path,
    display_right: str,
) -> None:
    entitlement = entitlement_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))
        read_entitlement = entitlement_fixture(display_right=display_right)
        with pytest.raises(StorageEntitlementError, match="display"):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=read_entitlement,
                as_of_utc=STORE_TIME,
            )


@P1_STORAGE_05
def test_duckdb_read_rejects_mismatched_and_expired_entitlement(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))
        mismatched = entitlement_fixture(
            entitlement_policy="entitlement:synthetic-other"
        )
        with pytest.raises(StorageEntitlementError, match="read policy"):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=mismatched,
                as_of_utc=STORE_TIME,
            )
        with pytest.raises(StorageEntitlementError, match="storage"):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=entitlement,
                as_of_utc=entitlement.records[0].expires_at_utc,
            )


@P1_STORAGE_05
def test_duckdb_replay_requires_strict_timestamp_contract(tmp_path: Path) -> None:
    entitlement = entitlement_fixture()
    contract_payload = load_fixture("provider_timestamp_contract.json")
    contract_payload["strict_replay_eligible"] = False
    timestamp_contract = ProviderTimestampContract.model_validate(contract_payload)
    with ParquetSegmentStorage(tmp_path) as storage:
        storage.write_segment(
            (storage_record_fixture(),),
            entitlement,
            STORE_TIME,
        )
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))
        with pytest.raises(StorageEntitlementError, match="strict-replay"):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=entitlement,
                as_of_utc=STORE_TIME,
                purpose="replay",
                timestamp_contract=timestamp_contract,
            )


@P1_STORAGE_05
def test_duckdb_replay_rejects_future_availability_window(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture()
    contract_payload = load_fixture("provider_timestamp_contract.json")
    contract_payload["record_type"] = "synthetic-option-quote"
    timestamp_contract = ProviderTimestampContract.model_validate(contract_payload)
    reader = DuckDBHistoryReader(StorageLayout(tmp_path))

    with pytest.raises(StorageEntitlementError, match="beyond as_of_utc"):
        reader.read(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=STORE_TIME + 1,
            entitlement=entitlement,
            as_of_utc=STORE_TIME,
            purpose="replay",
            timestamp_contract=timestamp_contract,
        )


def test_storage_schema_models_reject_model_construct_bypass(tmp_path: Path) -> None:
    record = storage_record_fixture()
    invalid = StorageRecord.model_construct(
        **{
            **record.model_dump(),
            "event_time_utc": True,
        }
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        with pytest.raises(ValidationError):
            storage.write_segment(
                (invalid,),
                entitlement_fixture(),
                STORE_TIME,
            )


@P1_STORAGE_05
def test_duckdb_filters_by_record_type_and_reports_manifest_policies(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture()
    quote = storage_record_fixture(
        record_id="event:q1",
        record_type="synthetic-option-quote",
        sequence_number=1,
    )
    other = storage_record_fixture(
        record_id="event:i1",
        record_type="synthetic-index-level",
        sequence_number=1,
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        storage.write_segment((quote,), entitlement, STORE_TIME)
        storage.write_segment((other,), entitlement, STORE_TIME)
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))

        contract_payload = load_fixture("provider_timestamp_contract.json")
        contract_payload["record_type"] = "synthetic-option-quote"
        contract = ProviderTimestampContract.model_validate(contract_payload)

        filtered = reader.read(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=STORE_TIME,
            entitlement=entitlement,
            as_of_utc=STORE_TIME,
            purpose="replay",
            timestamp_contract=contract,
            record_type="synthetic-option-quote",
        )
        assert filtered.num_rows == 1
        assert filtered.to_pylist()[0]["record_id"] == "event:q1"

        fp_quote = reader.manifest_fingerprint(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=STORE_TIME,
            record_type="synthetic-option-quote",
        )
        fp_other = reader.manifest_fingerprint(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=STORE_TIME,
            record_type="synthetic-index-level",
        )
        assert fp_quote != fp_other

        policies = reader.manifest_policies(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=STORE_TIME,
            record_type="synthetic-option-quote",
        )
        assert policies == (entitlement.records[0].entitlement_policy,)

        with pytest.raises(StorageEntitlementError, match="record type"):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=STORE_TIME,
                entitlement=entitlement,
                as_of_utc=STORE_TIME,
                purpose="replay",
                timestamp_contract=contract,
                record_type="synthetic-index-level",
            )

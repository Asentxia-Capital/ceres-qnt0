from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

import apsw
import jsonschema
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from ceres_contracts import (
    DuckDBHistoryReader,
    LedgerRecord,
    ParquetSegmentStorage,
    ProviderEntitlement,
    ProviderTimestampContract,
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


def load_fixture(name: str) -> dict[str, object]:
    return json.loads(
        (FIXTURE_DIR / name).read_text(encoding="utf-8"),
    )


def entitlement_fixture(**updates: object) -> ProviderEntitlement:
    payload = load_fixture("provider_entitlement.json")
    payload.update(updates)
    return ProviderEntitlement.model_validate(payload)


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
    entitlement = entitlement_fixture()
    record = storage_record_fixture(
        storage_layer="bronze",
        data_classification="raw-provider",
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        with pytest.raises(StorageEntitlementError, match="raw-provider"):
            storage.write_segment((record,), entitlement, STORE_TIME)


@P1_STORAGE_01
def test_bronze_silver_gold_paths_are_separate_and_entitlement_gated(
    tmp_path: Path,
) -> None:
    silver_entitlement = entitlement_fixture()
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
            silver_entitlement,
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
        with pytest.raises(apsw.ConstraintError):
            storage.write_segment((duplicate_payload,), entitlement, STORE_TIME)
        crash_report = storage.recover(STORE_TIME, quarantine=False)
        assert "unlisted-segment" in {issue.issue_kind for issue in crash_report.issues}
        revision = storage_record_fixture(
            revision=1,
            payload_json='{"price":"2.00","quantity":"2","synthetic":true}',
        )
        entry = storage.write_segment((revision,), entitlement, STORE_TIME)

    assert entry.relative_path.startswith("silver/")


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
        (entitlement, entitlement.expires_at_utc),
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

    assert committed == 1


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
                (record_id, revision, segment_id, sequence_number)
            VALUES (?, ?, ?, ?)
            """,
            (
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
                as_of_utc=entitlement.expires_at_utc,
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

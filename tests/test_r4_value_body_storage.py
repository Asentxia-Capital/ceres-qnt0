"""Value bodies share the StorageRecord row and the manifest transaction."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from pathlib import Path

import apsw
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from ceres_contracts import (
    DuckDBHistoryReader,
    EntitlementRegistry,
    ParquetSegmentStorage,
    ProviderEntitlement,
    SegmentManifestEntry,
    StorageEntitlementError,
    StorageLayout,
    StorageReadError,
    StorageRecord,
    StorageTransactionError,
)
from ceres_contracts.storage_contracts import (
    storage_record_canonical_json,
    storage_record_canonical_payload,
    value_body_digest,
)
from ceres_contracts.storage_segments import (
    align_storage_table,
    record_index_row,
    storage_arrow_schema,
)
from ceres_contracts.storage_sqlite import SqliteStorage
from ceres_replay import ReplayCheckpointAuthenticator, ReplayCheckpointStore
from ceres_replay.models import (
    ReplayCheckpoint,
    ReplayEventDisposition,
    ReplayState,
    build_checkpoint,
    canonical_payload_bytes,
)

FIXTURE_DIR = Path(__file__).parent / "fixtures"
P1_STORAGE_01 = pytest.mark.__getattr__("P1-STORAGE-01")
P1_STORAGE_04 = pytest.mark.__getattr__("P1-STORAGE-04")
AS_OF = 1_704_067_200_000_000_000
STORE_TIME = AS_OF + 10
BODY_A = '{"marker":"synthetic-body","quantity":"2"}'
BODY_B = '{"marker":"synthetic-body","quantity":"3"}'
# Pinned from main 84f89d892a75f4863e954558137d30c98692edd8 for the bodyless
# synthetic storage fixture written at STORE_TIME.
MAIN_CANONICAL_JSON = (
    '{"schema_version":"1.0.0","storage_layer":"silver",'
    '"data_classification":"normalized","source":"synthetic-provider",'
    '"record_type":"synthetic-option-quote",'
    '"record_id":"storage-record:synthetic-001",'
    '"correlation_id":"correlation-storage-001",'
    '"source_symbol":"SPXW-SYNTHETIC-001","canonical_symbol":"SPXW",'
    '"sequence_number":1,"revision":0,"event_time_utc":1704067200000000000,'
    '"provider_time_utc":1704067200000000001,'
    '"received_time_utc":1704067200000000002,'
    '"available_time_utc":1704067200000000003,'
    '"entitlement_policy":"entitlement:synthetic-options",'
    '"payload_json":"{\\"price\\":\\"1.25\\",\\"quantity\\":\\"2\\",'
    '\\"synthetic\\":true}"}'
)
MAIN_SEGMENT_ID = (
    "segment:be97e6e26dd79ea6c5093e83315aa8c652ca23773665679b94f2268c101c1828"
)
MAIN_FINGERPRINT = "6813c80a93874b5c9efb1c54bb03ca1958a62d686102d6e52c71a7d1fbc4166d"
# Pre-R4 canonical hashes of the bodyless disposition and checkpoint state
# built by bodyless_checkpoint_state(). Computed with the value-body keys
# absent, which is the wire main saved.
PRE_R4_DISPOSITION_SHA256 = (
    "00b469a47a220cdf9d812377ad643cd446aa7921626039160b8dff9316e773ba"
)
PRE_R4_STATE_SHA256 = "2dafa712f3517bc47a486ae5bd33c4e24595afe1335465fda8ea0d084a1df0d2"
CHECKPOINT_CODE_VERSION = "1" * 40


def entitlement_fixture(**updates: object) -> EntitlementRegistry:
    payload = json.loads(
        (FIXTURE_DIR / "provider_entitlement.json").read_text(encoding="utf-8")
    )
    payload.update(updates)
    return EntitlementRegistry(
        schema_version="1.0.0",
        records=(ProviderEntitlement.model_validate(payload),),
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


def record_with_body(
    body: str,
    *,
    record_id: str = "storage-record:synthetic-001",
    sequence_number: int = 1,
) -> StorageRecord:
    return storage_record_fixture(
        record_id=record_id,
        sequence_number=sequence_number,
        value_body_json=body,
        value_body_sha256=value_body_digest(body),
    )


def admitted_pairs(
    root: Path,
    storage: ParquetSegmentStorage,
) -> tuple[tuple[str, int, str | None, str | None], ...]:
    """Records whose file, checksum, row, and index body hash all agree."""

    pairs: list[tuple[str, int, str | None, str | None]] = []
    for entry in storage.manifest.segment_manifest():
        path = root / entry.relative_path
        if not path.is_file():
            continue
        content = path.read_bytes()
        if (
            hashlib.sha256(content).hexdigest() != entry.sha256
            or len(content) != entry.byte_size
        ):
            continue
        try:
            records = tuple(
                StorageRecord.model_validate(row)
                for row in align_storage_table(
                    pq.read_table(pa.BufferReader(content))
                ).to_pylist()
            )
        except (pa.ArrowException, ValidationError):
            continue
        indexed = storage.manifest.segment_records(entry.segment_id)
        if indexed != tuple(record_index_row(record) for record in records):
            continue
        pairs.extend(
            (
                record.record_id,
                record.revision,
                record.value_body_json,
                record.value_body_sha256,
            )
            for record in records
        )
    return tuple(pairs)


def rewrite_segment(
    root: Path,
    storage: ParquetSegmentStorage,
    relative_path: str,
    rows: list[dict[str, object]],
    *,
    schema: pa.Schema | None = None,
) -> None:
    path = root / relative_path
    table = pa.Table.from_pylist(rows, schema=schema or storage_arrow_schema())
    path.write_bytes(b"")
    pq.write_table(table, path)
    content = path.read_bytes()
    entry = next(
        item
        for item in storage.manifest.segment_manifest()
        if item.relative_path == relative_path
    )
    changed = entry.model_copy(
        update={
            "byte_size": len(content),
            "sha256": hashlib.sha256(content).hexdigest(),
        }
    )
    storage.manifest.connection.execute(
        "UPDATE segment_manifest SET entry_json = ? WHERE segment_id = ?",
        (changed.model_dump_json(), entry.segment_id),
    )


@P1_STORAGE_01
@pytest.mark.parametrize(
    "updates",
    [
        {"value_body_json": BODY_A},
        {"value_body_sha256": "a" * 64},
        {"value_body_json": BODY_A, "value_body_sha256": "b" * 64},
        {"value_body_json": "[]", "value_body_sha256": "c" * 64},
        {"value_body_json": '{"price":1.25}', "value_body_sha256": "d" * 64},
    ],
)
def test_value_body_pair_is_complete_and_checksummed(updates: dict[str, str]) -> None:
    with pytest.raises(ValidationError):
        storage_record_fixture(**updates)


@P1_STORAGE_01
def test_value_body_write_is_one_row_and_one_index_hash(tmp_path: Path) -> None:
    entitlement = entitlement_fixture()
    first = record_with_body(BODY_A)
    second = record_with_body(
        BODY_B,
        record_id="storage-record:synthetic-002",
        sequence_number=2,
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment((first, second), entitlement, STORE_TIME)
        again = storage.write_segment((first, second), entitlement, STORE_TIME)
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))
        table = reader.read(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=AS_OF + 10,
            entitlement=entitlement,
            as_of_utc=STORE_TIME,
        )

    assert again.segment_id == entry.segment_id
    assert table.column("value_body_json").to_pylist() == [BODY_A, BODY_B]
    assert table.column("value_body_sha256").to_pylist() == [
        value_body_digest(BODY_A),
        value_body_digest(BODY_B),
    ]
    with ParquetSegmentStorage(tmp_path) as storage:
        indexed = storage.manifest.segment_records(entry.segment_id)
    assert [row[3] for row in indexed] == [
        value_body_digest(BODY_A),
        value_body_digest(BODY_B),
    ]
    assert list(tmp_path.rglob("*.body")) == []
    assert len(list((tmp_path / "silver").rglob("*.parquet"))) == 1


@P1_STORAGE_01
def test_denied_entitlement_publishes_no_value_body(tmp_path: Path) -> None:
    denied = entitlement_fixture(
        storage_right="denied",
        retention_right="denied",
        retention_days=None,
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        with pytest.raises(StorageEntitlementError, match="allow storage"):
            storage.write_segment(
                (record_with_body(BODY_A),),
                denied,
                STORE_TIME,
            )
        assert storage.manifest.segment_manifest() == ()
    assert list(tmp_path.rglob("*.parquet")) == []
    assert list(tmp_path.rglob("*.body")) == []


@P1_STORAGE_04
def test_rejected_registration_keeps_no_unpaired_body(tmp_path: Path) -> None:
    entitlement = entitlement_fixture()
    first = record_with_body(BODY_A)
    displaced = record_with_body(BODY_B)
    with ParquetSegmentStorage(tmp_path) as storage:
        storage.write_segment((first,), entitlement, STORE_TIME)
        with pytest.raises(StorageTransactionError, match="manifest registration"):
            storage.write_segment((displaced,), entitlement, STORE_TIME)
        report = storage.recover(STORE_TIME, quarantine=False)
        pairs = admitted_pairs(tmp_path, storage)

    assert report.issues == ()
    assert pairs == (
        (
            first.record_id,
            first.revision,
            BODY_A,
            value_body_digest(BODY_A),
        ),
    )
    assert BODY_B.encode("utf-8") not in b"".join(
        path.read_bytes() for path in tmp_path.rglob("*.parquet")
    )


@P1_STORAGE_04
def test_crash_leaves_no_body_without_record_and_no_record_without_body(
    tmp_path: Path,
) -> None:
    entitlement = entitlement_fixture()
    first = record_with_body(BODY_A)
    second = record_with_body(
        BODY_B,
        record_id="storage-record:synthetic-002",
        sequence_number=2,
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment((first, second), entitlement, STORE_TIME)
        published = tmp_path / entry.relative_path
        orphan = published.with_name(f"{'ab' * 32}.parquet")
        orphan.write_bytes(published.read_bytes())
        unlisted = storage.recover(STORE_TIME)
        assert any(issue.issue_kind == "unlisted-segment" for issue in unlisted.issues)
        assert not orphan.exists()
        assert admitted_pairs(tmp_path, storage) == (
            (first.record_id, 0, BODY_A, value_body_digest(BODY_A)),
            (second.record_id, 0, BODY_B, value_body_digest(BODY_B)),
        )

        published.unlink()
        missing = storage.recover(STORE_TIME, quarantine=False)
        assert any(issue.issue_kind == "missing-segment" for issue in missing.issues)
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))
        with pytest.raises(StorageReadError, match="missing"):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=entitlement,
                as_of_utc=STORE_TIME,
            )
        assert admitted_pairs(tmp_path, storage) == ()
        assert storage.manifest.segment_records(entry.segment_id)


@P1_STORAGE_04
def test_body_checksum_split_is_not_admitted(tmp_path: Path) -> None:
    entitlement = entitlement_fixture()
    first = record_with_body(BODY_A)
    second = record_with_body(
        BODY_B,
        record_id="storage-record:synthetic-002",
        sequence_number=2,
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment((first, second), entitlement, STORE_TIME)
        swapped = [
            second.model_dump(mode="json"),
            first.model_dump(mode="json"),
        ]
        swapped[0]["sequence_number"] = 1
        swapped[1]["sequence_number"] = 2
        swapped[0]["record_id"] = first.record_id
        swapped[1]["record_id"] = second.record_id
        rewrite_segment(tmp_path, storage, entry.relative_path, swapped)
        report = storage.recover(STORE_TIME)
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))
        with pytest.raises(StorageReadError):
            reader.read(
                "silver",
                "synthetic-provider",
                available_from_utc=AS_OF,
                available_to_utc=AS_OF + 10,
                entitlement=entitlement,
                as_of_utc=STORE_TIME,
            )
        pairs = admitted_pairs(tmp_path, storage)

    assert any(
        issue.issue_kind == "segment-revision-mismatch" for issue in report.issues
    )
    assert pairs == ()


@P1_STORAGE_04
def test_pre_value_body_segment_still_reads(tmp_path: Path) -> None:
    entitlement = entitlement_fixture()
    legacy_record = storage_record_fixture()
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment((legacy_record,), entitlement, STORE_TIME)
        legacy_schema = pa.schema(
            [
                field
                for field in storage_arrow_schema()
                if field.name not in {"value_body_json", "value_body_sha256"}
            ]
        )
        row = legacy_record.model_dump(mode="json")
        row.pop("value_body_json", None)
        row.pop("value_body_sha256", None)
        rewrite_segment(
            tmp_path,
            storage,
            entry.relative_path,
            [row],
            schema=legacy_schema,
        )
        reader = DuckDBHistoryReader(StorageLayout(tmp_path))
        table = reader.read(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=AS_OF + 10,
            entitlement=entitlement,
            as_of_utc=STORE_TIME,
        )
        report = storage.recover(STORE_TIME, quarantine=False)

    assert table.column("value_body_json").to_pylist() == [None]
    assert table.column("value_body_sha256").to_pylist() == [None]
    assert report.issues == ()


@P1_STORAGE_04
def test_sqlite_v2_index_gains_nullable_body_checksum(tmp_path: Path) -> None:
    database = tmp_path / "storage.sqlite3"
    with SqliteStorage(database):
        pass
    old = apsw.Connection(str(database))
    old.execute("PRAGMA foreign_keys=OFF")
    old.execute("ALTER TABLE segment_records RENAME TO segment_records_v2")
    old.execute(
        """
        CREATE TABLE segment_records (
            storage_layer TEXT NOT NULL,
            record_id TEXT NOT NULL,
            revision INTEGER NOT NULL,
            segment_id TEXT NOT NULL,
            sequence_number INTEGER NOT NULL,
            PRIMARY KEY (storage_layer, record_id, revision),
            FOREIGN KEY (segment_id) REFERENCES segment_manifest(segment_id)
        ) WITHOUT ROWID
        """
    )
    old.execute(
        """
        INSERT INTO segment_records
            (storage_layer, record_id, revision, segment_id, sequence_number)
        SELECT storage_layer, record_id, revision, segment_id, sequence_number
        FROM segment_records_v2
        """
    )
    old.execute("DROP TABLE segment_records_v2")
    old.execute("PRAGMA user_version=2")
    old.close()

    with SqliteStorage(database) as migrated:
        columns = {
            str(row[1])
            for row in migrated.connection.execute("PRAGMA table_info(segment_records)")
        }
        version = next(migrated.connection.execute("PRAGMA user_version"))[0]

    assert "value_body_sha256" in columns
    assert version == 3


def legacy_arrow_schema() -> pa.Schema:
    return pa.schema(
        [
            field
            for field in storage_arrow_schema()
            if field.name not in {"value_body_json", "value_body_sha256"}
        ]
    )


def build_version_two_store(root: Path) -> StorageRecord:
    """Build a pre-R4 manifest without opening it through the new writer."""

    record = storage_record_fixture()
    entitlement = entitlement_fixture().records[0]
    snapshot = entitlement.model_dump_json()
    canonical = storage_record_canonical_json(record)
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    relative_path = f"silver/synthetic-provider/{digest}.parquet"
    destination = root / relative_path
    destination.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_pylist(
            [storage_record_canonical_payload(record)],
            schema=legacy_arrow_schema(),
        ),
        destination,
    )
    content = destination.read_bytes()
    entry = SegmentManifestEntry(
        schema_version="1.0.0",
        segment_id=f"segment:{digest}",
        storage_layer="silver",
        relative_path=relative_path,
        source=record.source,
        record_type=record.record_type,
        entitlement_policy=record.entitlement_policy,
        entitlement_snapshot_json=snapshot,
        entitlement_fingerprint=hashlib.sha256(snapshot.encode("utf-8")).hexdigest(),
        authorization_time_utc=STORE_TIME,
        sequence_start=record.sequence_number,
        sequence_end=record.sequence_number,
        event_time_start_utc=record.event_time_utc,
        event_time_end_utc=record.event_time_utc,
        available_time_start_utc=record.available_time_utc,
        available_time_end_utc=record.available_time_utc,
        row_count=1,
        byte_size=len(content),
        sha256=hashlib.sha256(content).hexdigest(),
        created_time_utc=STORE_TIME,
    )
    database = root / "state" / "storage.sqlite3"
    database.parent.mkdir(parents=True, exist_ok=True)
    connection = apsw.Connection(str(database))
    connection.execute(
        """
        CREATE TABLE segment_manifest (
            segment_id TEXT PRIMARY KEY,
            registration_number INTEGER NOT NULL UNIQUE,
            relative_path TEXT NOT NULL UNIQUE,
            entry_json TEXT NOT NULL
        ) WITHOUT ROWID
        """
    )
    connection.execute(
        """
        CREATE TABLE segment_records (
            storage_layer TEXT NOT NULL,
            record_id TEXT NOT NULL,
            revision INTEGER NOT NULL,
            segment_id TEXT NOT NULL,
            sequence_number INTEGER NOT NULL,
            PRIMARY KEY (storage_layer, record_id, revision),
            FOREIGN KEY (segment_id) REFERENCES segment_manifest(segment_id)
        ) WITHOUT ROWID
        """
    )
    connection.execute(
        """
        INSERT INTO segment_manifest
            (segment_id, registration_number, relative_path, entry_json)
        VALUES (?, ?, ?, ?)
        """,
        (entry.segment_id, 1, entry.relative_path, entry.model_dump_json()),
    )
    connection.execute(
        """
        INSERT INTO segment_records
            (storage_layer, record_id, revision, segment_id, sequence_number)
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            record.storage_layer,
            record.record_id,
            record.revision,
            entry.segment_id,
            record.sequence_number,
        ),
    )
    connection.execute("PRAGMA user_version=2")
    connection.close()
    return record


@P1_STORAGE_01
def test_bodyless_canonical_json_matches_main() -> None:
    record = storage_record_fixture()
    rendered = storage_record_canonical_json(record)
    assert rendered == MAIN_CANONICAL_JSON
    assert "value_body_json" not in rendered
    assert '"source_symbol":"SPXW-SYNTHETIC-001"' in rendered
    bodied = record_with_body(BODY_A)
    bodied_json = storage_record_canonical_json(bodied)
    assert '"value_body_json":' in bodied_json
    assert '"value_body_sha256":' in bodied_json
    payload = storage_record_canonical_payload(record)
    assert "value_body_json" not in payload
    assert payload["source_symbol"] == "SPXW-SYNTHETIC-001"


@P1_STORAGE_04
def test_version_two_store_reads_before_any_writer_open(tmp_path: Path) -> None:
    record = build_version_two_store(tmp_path)
    database = tmp_path / "state" / "storage.sqlite3"
    reader = DuckDBHistoryReader(StorageLayout(tmp_path))
    fingerprint = reader.manifest_fingerprint(
        "silver",
        "synthetic-provider",
        available_from_utc=AS_OF,
        available_to_utc=AS_OF + 10,
    )
    table = reader.read(
        "silver",
        "synthetic-provider",
        available_from_utc=AS_OF,
        available_to_utc=AS_OF + 10,
        entitlement=entitlement_fixture(),
        as_of_utc=STORE_TIME,
    )
    version = next(apsw.Connection(str(database)).execute("PRAGMA user_version"))[0]

    assert fingerprint == MAIN_FINGERPRINT
    assert table.column("record_id").to_pylist() == [record.record_id]
    assert table.column("value_body_json").to_pylist() == [None]
    assert version == 2


@P1_STORAGE_04
def test_retry_of_main_written_segment_returns_the_same_entry(tmp_path: Path) -> None:
    record = build_version_two_store(tmp_path)
    with ParquetSegmentStorage(tmp_path) as storage:
        entry = storage.write_segment(
            (record,),
            entitlement_fixture(),
            STORE_TIME,
        )
        again = storage.write_segment(
            (record,),
            entitlement_fixture(),
            STORE_TIME,
        )
        fingerprint = DuckDBHistoryReader(StorageLayout(tmp_path)).manifest_fingerprint(
            "silver",
            "synthetic-provider",
            available_from_utc=AS_OF,
            available_to_utc=AS_OF + 10,
        )

    assert entry.segment_id == MAIN_SEGMENT_ID
    assert again.segment_id == entry.segment_id
    assert fingerprint == MAIN_FINGERPRINT
    assert len(list((tmp_path / "silver").rglob("*.parquet"))) == 1


@P1_STORAGE_04
def test_read_only_refuses_schema_newer_than_supported(tmp_path: Path) -> None:
    database = tmp_path / "storage.sqlite3"
    connection = apsw.Connection(str(database))
    connection.execute("PRAGMA user_version=4")
    connection.close()

    with pytest.raises(StorageReadError, match="unsupported storage schema version"):
        SqliteStorage(database, initialize=False, read_only=True)


@P1_STORAGE_04
def test_align_rejects_unknown_columns_and_type_changes() -> None:
    legacy = pa.Table.from_pylist(
        [storage_record_canonical_payload(storage_record_fixture())],
        schema=legacy_arrow_schema(),
    )
    aligned = align_storage_table(legacy)
    assert aligned.column("value_body_json").to_pylist() == [None]
    assert aligned.column("value_body_sha256").to_pylist() == [None]

    extra = legacy.append_column("smuggled", pa.array(["nope"]))
    with pytest.raises(StorageReadError, match="unsupported columns"):
        align_storage_table(extra)

    half = aligned.drop("value_body_sha256")
    with pytest.raises(StorageReadError, match="missing columns"):
        align_storage_table(half)

    mismatched = legacy.set_column(
        legacy.schema.get_field_index("sequence_number"),
        "sequence_number",
        pa.array(["1"]),
    )
    with pytest.raises(StorageReadError, match="has type"):
        align_storage_table(mismatched)


def bodyless_checkpoint_state() -> tuple[ReplayEventDisposition, ReplayState]:
    record = storage_record_fixture()
    disposition = ReplayEventDisposition(
        schema_version="1.0.0",
        arrival_index=0,
        order_index=0,
        storage_record=record,
        event=None,
        classifications=("invalid",),
        source_watermark=0,
        analysis_permitted=False,
        certainty_multiplier=Decimal("0"),
        reason_codes=("replay-invalid",),
        evidence_refs=("record-sha256:" + "ab" * 32,),
    )
    state = ReplayState(
        schema_version="1.0.0",
        replay_id="replay:synthetic-bodyless",
        run_input_sha256="11" * 32,
        segment_manifest_sha256="22" * 32,
        source=record.source,
        record_type=record.record_type,
        as_of_utc=STORE_TIME,
        seed=0,
        checkpoint_epoch=1,
        event_time_gap_limit_ns=100,
        processed_count=1,
        source_watermarks={record.source: 0},
        last_sequence_by_source={},
        last_event_time_by_source={},
        record_revisions={},
        seen_record_sha256=(),
        active_event_by_record={},
        active_event_ids=(),
        dispositions=(disposition,),
        latest_dependency_health={},
        latest_dependency_requirements={},
    )
    return disposition, state


def canonical_sha256(payload: object) -> str:
    return hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()


@P1_STORAGE_04
def test_pre_r4_bodyless_checkpoint_loads_and_verifies(tmp_path: Path) -> None:
    disposition, state = bodyless_checkpoint_state()
    disposition_dump = disposition.model_dump(mode="json")
    state_dump = state.model_dump(mode="json")
    assert "value_body_json" not in disposition_dump["storage_record"]
    assert "value_body_sha256" not in disposition_dump["storage_record"]
    assert disposition_dump["storage_record"]["source_symbol"] == "SPXW-SYNTHETIC-001"
    assert canonical_sha256(disposition_dump) == PRE_R4_DISPOSITION_SHA256
    assert canonical_sha256(state_dump) == PRE_R4_STATE_SHA256

    authenticator = ReplayCheckpointAuthenticator(
        hashlib.sha256(b"ceres-synthetic-checkpoint-test-vector").digest()
    )
    checkpoint = build_checkpoint(
        replay_id=state.replay_id,
        code_version=CHECKPOINT_CODE_VERSION,
        checkpoint_epoch=state.checkpoint_epoch,
        source=state.source,
        record_type=state.record_type,
        as_of_utc=state.as_of_utc,
        segment_manifest_sha256=state.segment_manifest_sha256,
        state=state,
        authenticate=authenticator.authenticate,
    )
    document = checkpoint.model_dump_json()
    assert "value_body_json" not in document
    assert "value_body_sha256" not in document
    loaded = ReplayCheckpoint.model_validate_json(document)
    assert loaded.model_dump_json() == document
    assert loaded.state_sha256 == PRE_R4_STATE_SHA256

    with SqliteStorage(tmp_path / "replay.sqlite3") as storage:
        store = ReplayCheckpointStore(storage, authenticator)
        store.save(checkpoint)
        restored = store.load(
            checkpoint.checkpoint_id,
            replay_id=state.replay_id,
            code_version=CHECKPOINT_CODE_VERSION,
            checkpoint_epoch=state.checkpoint_epoch,
            source=state.source,
            record_type=state.record_type,
            as_of_utc=state.as_of_utc,
            run_input_sha256=state.run_input_sha256,
            segment_manifest_sha256=state.segment_manifest_sha256,
        )
        stored = storage.ledger_record("scheduler-job", checkpoint.checkpoint_id)

    assert restored.checkpoint_sha256 == checkpoint.checkpoint_sha256
    assert stored is not None
    assert stored.payload_json == document


@P1_STORAGE_04
def test_checkpoint_dump_keeps_a_present_value_body() -> None:
    body = BODY_A
    record = record_with_body(body)
    disposition = ReplayEventDisposition(
        schema_version="1.0.0",
        arrival_index=0,
        order_index=0,
        storage_record=record,
        event=None,
        classifications=("invalid",),
        source_watermark=0,
        analysis_permitted=False,
        certainty_multiplier=Decimal("0"),
    )
    dumped = disposition.model_dump(mode="json")["storage_record"]
    rendered = disposition.model_dump_json()

    assert dumped["value_body_json"] == body
    assert dumped["value_body_sha256"] == value_body_digest(body)
    assert '"value_body_json":' in rendered
    assert '"value_body_sha256":' in rendered
    null_symbol = storage_record_fixture(source_symbol=None)
    assert '"source_symbol":null' in null_symbol.model_dump_json()
    assert "value_body_json" not in null_symbol.model_dump_json()

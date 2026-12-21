"""Entitlement-gated Bronze/Silver/Gold segment storage and recovery."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat
import tempfile
from collections import defaultdict
from collections.abc import Sequence
from pathlib import Path
from typing import Final, Literal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import TypeAdapter, ValidationError

from .contracts import NanosecondTimestamp
from .provider_governance import (
    EntitlementRegistry,
    ProviderEntitlement,
    ProviderTimestampContract,
)
from .storage_contracts import (
    ManifestRelativePath,
    RecoveryIssue,
    RecoveryReport,
    SegmentManifestEntry,
    StorageLayer,
    StorageRecord,
    storage_record_canonical_json,
    storage_record_canonical_payload,
)
from .storage_io import fsync_directory
from .storage_sqlite import SegmentIndexRow, SqliteStorage, StorageTransactionError

NANOSECOND_ADAPTER = TypeAdapter(NanosecondTimestamp)
MANIFEST_PATH_ADAPTER = TypeAdapter(ManifestRelativePath)
MEMORY_LIMIT_PATTERN = re.compile(r"^[1-9][0-9]*(?:KB|MB|GB)$")
STORAGE_LAYERS: Final[tuple[StorageLayer, ...]] = ("bronze", "silver", "gold")


class StorageEntitlementError(RuntimeError):
    """Raised when an entitlement does not authorize a storage write."""


class StorageReadError(RuntimeError):
    """Raised when a historical read cannot trust its manifest."""


def storage_arrow_schema() -> pa.Schema:
    return pa.schema(
        [
            ("schema_version", pa.string()),
            ("storage_layer", pa.string()),
            ("data_classification", pa.string()),
            ("source", pa.string()),
            ("record_type", pa.string()),
            ("record_id", pa.string()),
            ("correlation_id", pa.string()),
            ("source_symbol", pa.string()),
            ("canonical_symbol", pa.string()),
            ("sequence_number", pa.int64()),
            ("revision", pa.int64()),
            ("event_time_utc", pa.int64()),
            ("provider_time_utc", pa.int64()),
            ("received_time_utc", pa.int64()),
            ("available_time_utc", pa.int64()),
            ("entitlement_policy", pa.string()),
            ("payload_json", pa.string()),
            ("value_body_json", pa.string()),
            ("value_body_sha256", pa.string()),
        ]
    )


_LEGACY_VALUE_BODY_COLUMNS = frozenset({"value_body_json", "value_body_sha256"})


def align_storage_table(table: pa.Table) -> pa.Table:
    """Project a segment onto the current Arrow schema.

    Segments written before the value-body columns stay readable: a missing
    pair becomes nulls. Any other missing column, extra column, or type
    mismatch is refused.
    """

    schema = storage_arrow_schema()
    if table.schema.equals(schema):
        return table
    incoming = set(table.column_names)
    if len(incoming) != len(table.column_names):
        raise StorageReadError("segment has duplicate columns")
    expected = {field.name for field in schema}
    extra = incoming - expected
    if extra:
        raise StorageReadError(
            "segment has unsupported columns: " + ", ".join(sorted(extra))
        )
    missing = expected - incoming
    if missing not in (set(), _LEGACY_VALUE_BODY_COLUMNS):
        raise StorageReadError(
            "segment is missing columns: " + ", ".join(sorted(missing))
        )
    columns: list[pa.Array] = []
    for field in schema:
        if field.name not in incoming:
            columns.append(pa.nulls(table.num_rows, type=field.type))
            continue
        column = table.column(field.name)
        if not column.type.equals(field.type):
            raise StorageReadError(
                f"segment column {field.name} has type {column.type}, "
                f"expected {field.type}"
            )
        columns.append(column)
    return pa.Table.from_arrays(columns, schema=schema)


def record_index_row(record: StorageRecord) -> SegmentIndexRow:
    return (
        record.record_id,
        record.revision,
        record.sequence_number,
        record.value_body_sha256,
    )


class StorageLayout:
    """Resolved storage paths kept separate by durability layer."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)
        self.bronze = self.root / "bronze"
        self.silver = self.root / "silver"
        self.gold = self.root / "gold"
        self.state = self.root / "state"
        self.quarantine = self.root / "quarantine"
        for path in (
            self.bronze,
            self.silver,
            self.gold,
            self.state,
            self.quarantine,
        ):
            path.mkdir(parents=True, exist_ok=True)

    def for_layer(self, layer: StorageLayer) -> Path:
        if layer not in STORAGE_LAYERS:
            raise ValueError(f"unsupported storage layer: {layer}")
        return getattr(self, layer)


class ParquetSegmentStorage:
    """Append-only Parquet segments with an APSW transactional manifest."""

    def __init__(
        self,
        root: Path,
        *,
        owner_override: bool = False,
    ) -> None:
        self.layout = StorageLayout(root)
        self.manifest = SqliteStorage(
            self.layout.state / "storage.sqlite3",
            owner_override=owner_override,
        )

    def close(self) -> None:
        self.manifest.close()

    def __enter__(self) -> ParquetSegmentStorage:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def write_segment(
        self,
        records: tuple[StorageRecord, ...],
        entitlement: EntitlementRegistry,
        as_of_utc: NanosecondTimestamp,
    ) -> SegmentManifestEntry:
        """Write an immutable segment and then register it transactionally."""
        as_of_utc = NANOSECOND_ADAPTER.validate_python(as_of_utc)
        if not records:
            raise ValueError("a segment requires at least one record")
        prevalidated = tuple(
            record
            if isinstance(record, StorageRecord)
            else StorageRecord.model_validate(record)
            for record in records
        )
        validated_without_entitlement = tuple(
            StorageRecord.model_validate(record.model_dump()) for record in prevalidated
        )
        self._validate_segment_consistency(validated_without_entitlement)
        entitlement = ParquetSegmentStorage._resolve_entitlement(
            entitlement,
            source=validated_without_entitlement[0].source,
            policy=validated_without_entitlement[0].entitlement_policy,
        )
        validated = tuple(
            self._validate_record(
                record,
                entitlement,
                as_of_utc,
            )
            for record in validated_without_entitlement
        )
        record_payloads = [
            storage_record_canonical_payload(record) for record in validated
        ]
        canonical_rows = "\n".join(
            storage_record_canonical_json(record) for record in validated
        ).encode("utf-8")
        digest = hashlib.sha256(canonical_rows).hexdigest()
        segment_id = f"segment:{digest}"
        first = validated[0]
        relative_path = (
            self.layout.for_layer(first.storage_layer)
            .joinpath(first.source, f"{digest}.parquet")
            .relative_to(self.layout.root)
            .as_posix()
        )
        relative_path = MANIFEST_PATH_ADAPTER.validate_python(relative_path)
        destination = self.layout.root / relative_path
        destination.parent.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pylist(
            record_payloads,
            schema=storage_arrow_schema(),
        )
        if destination.exists():
            existing_entries = [
                entry
                for entry in self.manifest.segment_manifest()
                if entry.relative_path == relative_path
            ]
            if len(existing_entries) != 1:
                raise FileExistsError(
                    f"immutable segment has no unique manifest entry: {destination}"
                )
            existing_entry = existing_entries[0]
            content = destination.read_bytes()
            if (
                existing_entry.segment_id != segment_id
                or hashlib.sha256(content).hexdigest() != existing_entry.sha256
                or len(content) != existing_entry.byte_size
            ):
                raise StorageTransactionError(
                    "existing immutable segment does not match the requested records"
                )
            self.manifest.validate_entry_records(existing_entry, validated)
            existing_table = align_storage_table(
                pq.read_table(pa.BufferReader(content))
            )
            DuckDBHistoryReader._validate_read_table(
                existing_table,
                existing_entry,
                entitlement,
                self.manifest.segment_records(existing_entry.segment_id),
                as_of_utc,
            )
            return existing_entry
        staging_directory = Path(
            tempfile.mkdtemp(
                prefix=f".{destination.name}.",
                dir=destination.parent,
            )
        )
        temporary = staging_directory / "segment.parquet"
        published_inode: tuple[int, int] | None = None
        try:
            no_follow = getattr(os, "O_NOFOLLOW", 0)
            descriptor = os.open(
                temporary,
                os.O_CREAT
                | os.O_EXCL
                | os.O_RDWR
                | getattr(os, "O_BINARY", 0)
                | no_follow,
            )
            temporary_stat = os.fstat(descriptor)
            if not stat.S_ISREG(temporary_stat.st_mode):
                os.close(descriptor)
                raise StorageTransactionError(
                    "segment staging path is not a regular file"
                )
            with os.fdopen(os.dup(descriptor), "wb") as parquet_file:
                pq.write_table(table, parquet_file)
                parquet_file.flush()
                os.fsync(parquet_file.fileno())
            os.lseek(descriptor, 0, os.SEEK_SET)
            chunks: list[bytes] = []
            while True:
                chunk = os.read(descriptor, 1024 * 1024)
                if not chunk:
                    break
                chunks.append(chunk)
            content = b"".join(chunks)
            checksum = hashlib.sha256(content).hexdigest()
            owned_stat = os.fstat(descriptor)
            if (
                temporary.stat().st_dev,
                temporary.stat().st_ino,
            ) != (owned_stat.st_dev, owned_stat.st_ino):
                raise StorageTransactionError(
                    "segment staging path changed before publication"
                )
            os.link(temporary, destination)
            destination_stat = destination.stat()
            published_inode = (destination_stat.st_dev, destination_stat.st_ino)
            os.close(descriptor)
            descriptor = -1
            self._unlink_if_owned(
                temporary,
                (owned_stat.st_dev, owned_stat.st_ino),
            )
            fsync_directory(destination.parent)
            entry = SegmentManifestEntry(
                schema_version="1.0.0",
                segment_id=segment_id,
                storage_layer=first.storage_layer,
                relative_path=relative_path,
                source=first.source,
                record_type=first.record_type,
                entitlement_policy=first.entitlement_policy,
                entitlement_snapshot_json=entitlement.model_dump_json(),
                entitlement_fingerprint=hashlib.sha256(
                    entitlement.model_dump_json().encode("utf-8")
                ).hexdigest(),
                authorization_time_utc=as_of_utc,
                sequence_start=min(record.sequence_number for record in validated),
                sequence_end=max(record.sequence_number for record in validated),
                event_time_start_utc=min(record.event_time_utc for record in validated),
                event_time_end_utc=max(record.event_time_utc for record in validated),
                available_time_start_utc=min(
                    record.available_time_utc for record in validated
                ),
                available_time_end_utc=max(
                    record.available_time_utc for record in validated
                ),
                row_count=len(validated),
                byte_size=len(content),
                sha256=checksum,
                created_time_utc=as_of_utc,
            )
            self.manifest.register_segment(entry, validated)
        except BaseException as error:
            if "descriptor" in locals() and descriptor >= 0:
                os.close(descriptor)
                descriptor = -1
            shutil.rmtree(staging_directory, ignore_errors=True)
            if published_inode is not None:
                try:
                    destination_stat = destination.stat()
                    if (
                        destination_stat.st_dev,
                        destination_stat.st_ino,
                    ) == published_inode:
                        destination.unlink()
                        fsync_directory(destination.parent)
                except FileNotFoundError:
                    pass
            raise StorageTransactionError(
                "segment manifest registration failed; immutable file removed"
            ) from error
        shutil.rmtree(staging_directory, ignore_errors=True)
        return entry

    @staticmethod
    def _unlink_if_owned(path: Path, inode: tuple[int, int]) -> bool:
        try:
            current = path.stat()
        except FileNotFoundError:
            return False
        if (current.st_dev, current.st_ino) != inode:
            return False
        path.unlink()
        return True

    def recover(
        self,
        recovered_time_utc: NanosecondTimestamp,
        *,
        expected_time_step_ns: int | None = None,
        quarantine: bool = True,
    ) -> RecoveryReport:
        """Detect and optionally quarantine segment-level crash damage."""
        recovered_time_utc = NANOSECOND_ADAPTER.validate_python(recovered_time_utc)
        if expected_time_step_ns is not None and (
            isinstance(expected_time_step_ns, bool)
            or not isinstance(expected_time_step_ns, int)
            or expected_time_step_ns <= 0
        ):
            raise ValueError("expected_time_step_ns must be a positive integer")
        manifest = self.manifest.segment_manifest()
        issues: list[RecoveryIssue] = []
        listed_paths = {entry.relative_path: entry for entry in manifest}
        found_final: set[str] = set()

        for layer in STORAGE_LAYERS:
            layer_path = self.layout.for_layer(layer)
            for path in sorted(layer_path.rglob("*.tmp")):
                relative_path = path.relative_to(self.layout.root).as_posix()
                quarantined = self._quarantine(path) if quarantine else None
                issues.append(
                    RecoveryIssue(
                        schema_version="1.0.0",
                        issue_kind="orphan-temp",
                        relative_path=relative_path,
                        detail="temporary segment has no committed manifest entry",
                        quarantined_path=quarantined,
                    )
                )
            for path in sorted(layer_path.rglob("*.parquet")):
                relative_path = path.relative_to(self.layout.root).as_posix()
                found_final.add(relative_path)
                entry = listed_paths.get(relative_path)
                if entry is None:
                    quarantined = self._quarantine(path) if quarantine else None
                    issues.append(
                        RecoveryIssue(
                            schema_version="1.0.0",
                            issue_kind="unlisted-segment",
                            relative_path=relative_path,
                            detail="segment exists but is absent from the manifest",
                            quarantined_path=quarantined,
                        )
                    )
                    continue
                content = path.read_bytes()
                if hashlib.sha256(content).hexdigest() != entry.sha256:
                    quarantined = self._quarantine(path) if quarantine else None
                    issues.append(
                        RecoveryIssue(
                            schema_version="1.0.0",
                            issue_kind="checksum-mismatch",
                            relative_path=relative_path,
                            detail="segment SHA-256 does not match the manifest",
                            quarantined_path=quarantined,
                        )
                    )
                    continue
                segment_issues = self._inspect_manifest_segment(
                    path,
                    entry,
                    content,
                    recovered_time_utc,
                )
                if segment_issues and quarantine:
                    quarantined = self._quarantine(path)
                    segment_issues = [
                        issue.model_copy(update={"quarantined_path": quarantined})
                        for issue in segment_issues
                    ]
                issues.extend(segment_issues)

        for relative_path in sorted(listed_paths):
            if relative_path not in found_final:
                issues.append(
                    RecoveryIssue(
                        schema_version="1.0.0",
                        issue_kind="missing-segment",
                        relative_path=relative_path,
                        detail="manifest segment is missing from storage",
                    )
                )

        groups: dict[
            tuple[StorageLayer, str, str],
            list[SegmentManifestEntry],
        ] = defaultdict(list)
        for entry in manifest:
            groups[(entry.storage_layer, entry.source, entry.record_type)].append(entry)
        for (layer, source, record_type), entries in sorted(groups.items()):
            prior_entries: list[SegmentManifestEntry] = []
            for entry in entries:
                overlapping = [
                    prior
                    for prior in prior_entries
                    if prior.sequence_end >= entry.sequence_start
                    and prior.sequence_start <= entry.sequence_end
                ]
                if overlapping and any(
                    not self._overlap_is_revision(prior, entry) for prior in overlapping
                ):
                    issues.append(
                        RecoveryIssue(
                            schema_version="1.0.0",
                            issue_kind="overlapping-sequence-range",
                            relative_path=entry.relative_path,
                            detail=(
                                f"{layer}/{source}/{record_type} sequence "
                                f"{entry.sequence_start} overlaps a prior "
                                "non-revision or stale-revision range"
                            ),
                        )
                    )
                prior_entries.append(entry)

            ordered = sorted(
                entries,
                key=lambda entry: (entry.sequence_start, entry.sequence_end),
            )
            covered_sequence_end: int | None = None
            covered_event_end: int | None = None
            for entry in ordered:
                overlaps_union = (
                    covered_sequence_end is not None
                    and entry.sequence_start <= covered_sequence_end
                )
                if (
                    not overlaps_union
                    and covered_sequence_end is not None
                    and entry.sequence_start > covered_sequence_end + 1
                ):
                    issues.append(
                        RecoveryIssue(
                            schema_version="1.0.0",
                            issue_kind="missing-sequence-range",
                            relative_path=entry.relative_path,
                            detail=(
                                f"{layer}/{source}/{record_type} missing sequence "
                                f"{covered_sequence_end + 1}-"
                                f"{entry.sequence_start - 1}"
                            ),
                        )
                    )
                if (
                    expected_time_step_ns is not None
                    and covered_event_end is not None
                    and not overlaps_union
                    and entry.event_time_start_utc
                    > covered_event_end + expected_time_step_ns
                ):
                    issues.append(
                        RecoveryIssue(
                            schema_version="1.0.0",
                            issue_kind="missing-time-range",
                            relative_path=entry.relative_path,
                            detail=(
                                f"{layer}/{source}/{record_type} time range "
                                f"{covered_event_end}-"
                                f"{entry.event_time_start_utc} exceeds "
                                f"{expected_time_step_ns}"
                            ),
                        )
                    )
                covered_sequence_end = (
                    entry.sequence_end
                    if covered_sequence_end is None
                    else max(covered_sequence_end, entry.sequence_end)
                )
                covered_event_end = (
                    entry.event_time_end_utc
                    if covered_event_end is None
                    else max(covered_event_end, entry.event_time_end_utc)
                )

        return RecoveryReport(
            schema_version="1.0.0",
            recovered_time_utc=recovered_time_utc,
            issues=tuple(issues),
        )

    def _overlap_is_revision(
        self,
        previous: SegmentManifestEntry,
        current: SegmentManifestEntry,
    ) -> bool:
        previous_by_sequence = {
            sequence: (record_id, revision)
            for record_id, revision, sequence, _body_sha256 in (
                self.manifest.segment_records(previous.segment_id)
            )
        }
        current_by_sequence = {
            sequence: (record_id, revision)
            for record_id, revision, sequence, _body_sha256 in (
                self.manifest.segment_records(current.segment_id)
            )
        }
        overlapping = previous_by_sequence.keys() & current_by_sequence.keys()
        if not overlapping:
            return False
        return all(
            previous_by_sequence[sequence][0] == current_by_sequence[sequence][0]
            and previous_by_sequence[sequence][1] < current_by_sequence[sequence][1]
            for sequence in overlapping
        )

    def _validate_record(
        self,
        record: StorageRecord,
        entitlement: ProviderEntitlement,
        as_of_utc: int,
    ) -> StorageRecord:
        if not isinstance(record, StorageRecord):
            raise TypeError("record must be a validated StorageRecord")
        record = StorageRecord.model_validate(record.model_dump())
        if entitlement.entitlement_policy != record.entitlement_policy:
            raise StorageEntitlementError(
                "storage record entitlement policy does not match provider policy"
            )
        if entitlement.source != record.source:
            raise StorageEntitlementError(
                "storage record source does not match provider entitlement"
            )
        if not entitlement.allows_storage(as_of_utc):
            raise StorageEntitlementError(
                "provider entitlement does not currently allow storage"
            )
        if record.available_time_utc > as_of_utc:
            raise StorageEntitlementError("record is not available at storage time")
        if (
            entitlement.retention_right != "allowed"
            or entitlement.retention_days is None
        ):
            raise StorageEntitlementError(
                "durable segments require explicitly bounded retention"
            )
        retention_ns = entitlement.retention_days * 86_400_000_000_000
        if as_of_utc - record.available_time_utc > retention_ns:
            raise StorageEntitlementError(
                "record is outside the authorized retention window"
            )
        if record.data_classification != entitlement.data_classification:
            raise StorageEntitlementError(
                "storage record classification does not match entitlement"
            )
        allowed_layer_classification = {
            "bronze": {"raw-provider", "raw-opra"},
            "silver": {"normalized"},
            "gold": {"derived"},
        }
        if (
            record.data_classification
            not in allowed_layer_classification[record.storage_layer]
        ):
            raise StorageEntitlementError(
                f"{record.storage_layer} classification is not permitted"
            )
        if record.storage_layer == "bronze" and (
            entitlement.provider_payload_right != "allowed"
        ):
            raise StorageEntitlementError(
                "Bronze requires raw-provider storage payload permission"
            )
        return record

    @staticmethod
    def _resolve_entitlement(
        entitlement: EntitlementRegistry,
        *,
        source: str,
        policy: str | None,
    ) -> ProviderEntitlement:
        if not isinstance(entitlement, EntitlementRegistry):
            raise TypeError(
                "storage authorization requires a validated EntitlementRegistry"
            )
        registry = EntitlementRegistry.model_validate(entitlement.model_dump())
        matches = [
            record
            for record in registry.records
            if record.source == source
            and (policy is None or record.entitlement_policy == policy)
        ]
        if len(matches) != 1:
            raise StorageEntitlementError(
                "entitlement registry does not contain one exact source/policy row"
            )
        return matches[0]

    @staticmethod
    def _validate_segment_consistency(records: tuple[StorageRecord, ...]) -> None:
        identities = {
            (
                record.storage_layer,
                record.source,
                record.record_type,
                record.entitlement_policy,
            )
            for record in records
        }
        if len(identities) != 1:
            raise ValueError("segment records must share layer, source, and policy")
        sequences = [record.sequence_number for record in records]
        if sequences != list(range(sequences[0], sequences[0] + len(records))):
            raise ValueError("segment sequences must be unique and contiguous")
        event_times = [record.event_time_utc for record in records]
        available_times = [record.available_time_utc for record in records]
        if event_times != sorted(event_times):
            raise ValueError("segment event times must be ordered")
        if available_times != sorted(available_times):
            raise ValueError("segment availability times must be ordered")

    def _inspect_manifest_segment(
        self,
        path: Path,
        entry: SegmentManifestEntry,
        content: bytes,
        recovered_time_utc: int,
    ) -> list[RecoveryIssue]:
        try:
            rows = align_storage_table(
                pq.read_table(pa.BufferReader(content))
            ).to_pylist()
            records = tuple(StorageRecord.model_validate(row) for row in rows)
        except (pa.ArrowException, OSError, ValidationError) as error:
            return [
                RecoveryIssue(
                    schema_version="1.0.0",
                    issue_kind="segment-row-mismatch",
                    relative_path=entry.relative_path,
                    detail=f"segment rows cannot be validated: {error}",
                )
            ]
        issues: list[RecoveryIssue] = []
        if (
            entry.entitlement_snapshot_json is None
            or entry.entitlement_fingerprint is None
            or entry.authorization_time_utc is None
        ):
            issues.append(
                RecoveryIssue(
                    schema_version="1.0.0",
                    issue_kind="segment-row-mismatch",
                    relative_path=entry.relative_path,
                    detail="manifest is missing write-time entitlement evidence",
                )
            )
        else:
            snapshot_fingerprint = hashlib.sha256(
                entry.entitlement_snapshot_json.encode("utf-8")
            ).hexdigest()
            try:
                snapshot = ProviderEntitlement.model_validate_json(
                    entry.entitlement_snapshot_json
                )
            except ValidationError:
                snapshot = None
            retention_expired = False
            if (
                snapshot is not None
                and snapshot.retention_right == "allowed"
                and snapshot.retention_days is not None
            ):
                retention_ns = snapshot.retention_days * 86_400_000_000_000
                retention_expired = any(
                    recovered_time_utc - record.available_time_utc > retention_ns
                    for record in records
                )
            if (
                snapshot_fingerprint != entry.entitlement_fingerprint
                or snapshot is None
                or snapshot.entitlement_policy != entry.entitlement_policy
                or snapshot.source != entry.source
                or not snapshot.allows_storage(entry.authorization_time_utc)
                or snapshot.retention_right != "allowed"
                or retention_expired
                or any(
                    record.data_classification != snapshot.data_classification
                    for record in records
                )
            ):
                issues.append(
                    RecoveryIssue(
                        schema_version="1.0.0",
                        issue_kind="segment-row-mismatch",
                        relative_path=entry.relative_path,
                        detail=(
                            "manifest entitlement snapshot is invalid, mismatched, "
                            "or expired"
                        ),
                    )
                )
        if len(content) != entry.byte_size:
            issues.append(
                RecoveryIssue(
                    schema_version="1.0.0",
                    issue_kind="segment-row-mismatch",
                    relative_path=entry.relative_path,
                    detail=(
                        f"manifest byte size {entry.byte_size} does not match "
                        f"segment byte size {len(content)}"
                    ),
                )
            )
        identities = {
            (
                record.storage_layer,
                record.source,
                record.record_type,
                record.entitlement_policy,
            )
            for record in records
        }
        expected_identity = {
            (
                entry.storage_layer,
                entry.source,
                entry.record_type,
                entry.entitlement_policy,
            )
        }
        if identities != expected_identity:
            issues.append(
                RecoveryIssue(
                    schema_version="1.0.0",
                    issue_kind="segment-row-mismatch",
                    relative_path=entry.relative_path,
                    detail="segment row identity does not match manifest metadata",
                )
            )
        if len(records) != entry.row_count:
            issues.append(
                RecoveryIssue(
                    schema_version="1.0.0",
                    issue_kind="segment-row-mismatch",
                    relative_path=entry.relative_path,
                    detail=(
                        f"manifest row count {entry.row_count} does not match "
                        f"segment row count {len(records)}"
                    ),
                )
            )
        times_match = bool(records) and (
            min(record.event_time_utc for record in records)
            == entry.event_time_start_utc
            and max(record.event_time_utc for record in records)
            == entry.event_time_end_utc
            and min(record.available_time_utc for record in records)
            == entry.available_time_start_utc
            and max(record.available_time_utc for record in records)
            == entry.available_time_end_utc
        )
        if not times_match:
            issues.append(
                RecoveryIssue(
                    schema_version="1.0.0",
                    issue_kind="segment-row-mismatch",
                    relative_path=entry.relative_path,
                    detail="segment timestamp ranges do not match manifest metadata",
                )
            )
        sequences = [record.sequence_number for record in records]
        expected_sequences = list(range(entry.sequence_start, entry.sequence_end + 1))
        if sequences != expected_sequences:
            issues.append(
                RecoveryIssue(
                    schema_version="1.0.0",
                    issue_kind="internal-sequence-gap",
                    relative_path=entry.relative_path,
                    detail=(
                        f"segment sequences {sequences!r} do not match manifest "
                        f"range {entry.sequence_start}-{entry.sequence_end}"
                    ),
                )
            )
        indexed = self.manifest.segment_records(entry.segment_id)
        actual = tuple(record_index_row(record) for record in records)
        if indexed != actual:
            issues.append(
                RecoveryIssue(
                    schema_version="1.0.0",
                    issue_kind="segment-revision-mismatch",
                    relative_path=entry.relative_path,
                    detail="manifest record/revision index does not match segment rows",
                )
            )
        return issues

    @staticmethod
    def _sha256(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as segment:
            for block in iter(lambda: segment.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()

    def _quarantine(self, path: Path) -> str:
        relative_path = path.relative_to(self.layout.root)
        destination = self.layout.quarantine / relative_path
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            suffix = hashlib.sha256(str(path).encode("utf-8")).hexdigest()[:12]
            destination = destination.with_name(f"{destination.name}.{suffix}")
        os.replace(path, destination)
        fsync_directory(path.parent)
        fsync_directory(destination.parent)
        return destination.relative_to(self.layout.root).as_posix()


class DuckDBHistoryReader:
    """Local synthetic Parquet query path; memory_limit is buffer-manager only."""

    def __init__(
        self,
        layout: StorageLayout,
        *,
        memory_limit: str = "256MB",
    ) -> None:
        if MEMORY_LIMIT_PATTERN.fullmatch(memory_limit) is None:
            raise ValueError("memory_limit must use an explicit KB, MB, or GB value")
        self.layout = layout
        self.memory_limit = memory_limit

    def manifest_policies(
        self,
        layer: StorageLayer,
        source: str,
        *,
        available_from_utc: NanosecondTimestamp,
        available_to_utc: NanosecondTimestamp,
        record_type: str | None = None,
    ) -> tuple[str, ...]:
        """Return sorted entitlement policies for manifest entries in one window."""
        available_from_utc = NANOSECOND_ADAPTER.validate_python(available_from_utc)
        available_to_utc = NANOSECOND_ADAPTER.validate_python(available_to_utc)
        if available_to_utc < available_from_utc:
            raise ValueError("available_to_utc must not precede available_from_utc")
        if not source.strip():
            raise ValueError("source cannot be blank")
        if record_type is not None and (
            not isinstance(record_type, str) or not record_type.strip()
        ):
            raise ValueError("record_type cannot be blank")
        self.layout.for_layer(layer)
        manifest_path = self.layout.state / "storage.sqlite3"
        if not manifest_path.is_file():
            return ()
        with SqliteStorage(
            manifest_path,
            initialize=False,
            read_only=True,
        ) as manifest:
            return tuple(
                sorted(
                    {
                        entry.entitlement_policy
                        for entry in manifest.segment_manifest()
                        if entry.storage_layer == layer
                        and entry.source == source
                        and (record_type is None or entry.record_type == record_type)
                        and entry.available_time_end_utc >= available_from_utc
                        and entry.available_time_start_utc <= available_to_utc
                    }
                )
            )

    def _manifest_fingerprint_in_snapshot(
        self,
        manifest: SqliteStorage,
        layer: StorageLayer,
        source: str,
        *,
        available_from_utc: int,
        available_to_utc: int,
        record_type: str | None = None,
    ) -> str:
        selected = tuple(
            (entry, manifest.segment_records(entry.segment_id))
            for entry in manifest.segment_manifest()
            if entry.storage_layer == layer
            and entry.source == source
            and (record_type is None or entry.record_type == record_type)
            and entry.available_time_end_utc >= available_from_utc
            and entry.available_time_start_utc <= available_to_utc
        )
        evidence: list[dict[str, object]] = []
        for entry, indexed_records in selected:
            path = self.layout.root / entry.relative_path
            if not path.is_file():
                raise StorageReadError(
                    f"manifest segment is missing: {entry.relative_path}"
                )
            content = path.read_bytes()
            if hashlib.sha256(content).hexdigest() != entry.sha256:
                raise StorageReadError(
                    f"manifest checksum mismatch: {entry.relative_path}"
                )
            if len(content) != entry.byte_size:
                raise StorageReadError(
                    f"manifest byte size mismatch: {entry.relative_path}"
                )
            try:
                table = align_storage_table(pq.read_table(pa.BufferReader(content)))
            except pa.ArrowException as error:
                raise StorageReadError(
                    f"manifest segment is invalid Parquet: {entry.relative_path}"
                ) from error
            records = self._records_in_available_window(
                table,
                available_from_utc,
                available_to_utc,
            )
            indexed = set(indexed_records)
            for record in records:
                index = record_index_row(record)
                if index not in indexed:
                    raise StorageReadError(
                        "manifest record/revision index is missing a replay row"
                    )
                published_index: list[object] = [index[0], index[1], index[2]]
                if index[3] is not None:
                    published_index.append(index[3])
                evidence.append(
                    {
                        "authorization_time_utc": entry.authorization_time_utc,
                        "entitlement_fingerprint": entry.entitlement_fingerprint,
                        "entitlement_snapshot_json": entry.entitlement_snapshot_json,
                        "index": published_index,
                        "record": storage_record_canonical_payload(record),
                    }
                )
        evidence.sort(
            key=lambda item: json.dumps(
                item,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
                allow_nan=False,
            )
        )
        content = json.dumps(
            evidence,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
        return hashlib.sha256(content).hexdigest()

    def manifest_fingerprint(
        self,
        layer: StorageLayer,
        source: str,
        *,
        available_from_utc: NanosecondTimestamp,
        available_to_utc: NanosecondTimestamp,
        record_type: str | None = None,
    ) -> str:
        """Hash exact manifest and revision-index evidence for one read window."""
        available_from_utc = NANOSECOND_ADAPTER.validate_python(available_from_utc)
        available_to_utc = NANOSECOND_ADAPTER.validate_python(available_to_utc)
        if available_to_utc < available_from_utc:
            raise ValueError("available_to_utc must not precede available_from_utc")
        if not source.strip():
            raise ValueError("source cannot be blank")
        if record_type is not None and (
            not isinstance(record_type, str) or not record_type.strip()
        ):
            raise ValueError("record_type cannot be blank")
        self.layout.for_layer(layer)
        manifest_path = self.layout.state / "storage.sqlite3"
        if not manifest_path.is_file():
            return hashlib.sha256(b"[]").hexdigest()
        with SqliteStorage(
            manifest_path,
            initialize=False,
            read_only=True,
        ) as manifest:
            with manifest.read_snapshot():
                return self._manifest_fingerprint_in_snapshot(
                    manifest,
                    layer,
                    source,
                    available_from_utc=available_from_utc,
                    available_to_utc=available_to_utc,
                    record_type=record_type,
                )

    def verify_committed_records(
        self,
        records: Sequence[StorageRecord],
        *,
        as_of_utc: NanosecondTimestamp,
        verify_record_payloads: bool = False,
        stream_windows: Sequence[tuple[str, str, int, int, str]] | None = None,
    ) -> str | None:
        """Verify selected committed records and check for visible corrections.

        Opens one consistent read-only SQLite snapshot. Always verifies that
        each selected record matches its manifest/index entry and that its
        underlying Parquet segment file exists with matching byte size and
        SHA-256 (deduplicated per segment). When ``verify_record_payloads`` is
        True, also parses each selected segment and compares canonical record
        payloads.

        Checks higher revisions only for the selected ``record_id`` keys;
        ordinary new records with distinct IDs are ignored. For a higher
        revision whose segment straddles ``as_of_utc``, reads and checksums
        only that single segment to decide visibility.

        When ``stream_windows`` is supplied (for publication), also verifies
        every ``(source, record_type, available_from_utc, available_to_utc,
        expected_sha256)`` window against the exact same SQLite snapshot.
        """
        as_of_utc = NANOSECOND_ADAPTER.validate_python(as_of_utc)
        if not records:
            return "provenance-unverified"
        manifest_path = self.layout.state / "storage.sqlite3"
        if not manifest_path.is_file():
            return "provenance-unverified"

        verified_file_segments: set[str] = set()
        parsed_segments: dict[str, dict[tuple[str, int], StorageRecord]] = {}

        def _verify_segment_file(entry: SegmentManifestEntry) -> bytes | None:
            path = self.layout.root / entry.relative_path
            if not path.is_file():
                return None
            try:
                content = path.read_bytes()
            except OSError:
                return None
            if (
                len(content) != entry.byte_size
                or hashlib.sha256(content).hexdigest() != entry.sha256
            ):
                return None
            return content

        def _parse_segment_rows(
            manifest: SqliteStorage,
            entry: SegmentManifestEntry,
        ) -> dict[tuple[str, int], StorageRecord] | None:
            cached = parsed_segments.get(entry.segment_id)
            if cached is not None:
                return cached
            content = _verify_segment_file(entry)
            if content is None:
                return None
            try:
                table = align_storage_table(pq.read_table(pa.BufferReader(content)))
                rows = tuple(
                    StorageRecord.model_validate(row) for row in table.to_pylist()
                )
            except (pa.ArrowException, ValidationError, StorageReadError):
                return None
            indexed = set(manifest.segment_records(entry.segment_id))
            by_key: dict[tuple[str, int], StorageRecord] = {}
            for rec in rows:
                if record_index_row(rec) not in indexed:
                    return None
                by_key[(rec.record_id, rec.revision)] = rec
            parsed_segments[entry.segment_id] = by_key
            verified_file_segments.add(entry.segment_id)
            return by_key

        with SqliteStorage(
            manifest_path,
            initialize=False,
            read_only=True,
        ) as manifest:
            with manifest.read_snapshot():
                for record in records:
                    rows = manifest.record_revisions(
                        record.storage_layer, record.record_id
                    )
                    matched_entry: SegmentManifestEntry | None = None
                    for row_rev, row_seq, row_sha, entry in rows:
                        if row_rev == record.revision:
                            if (
                                row_seq != record.sequence_number
                                or row_sha != record.value_body_sha256
                                or entry.source != record.source
                                or entry.record_type != record.record_type
                                or entry.entitlement_policy != record.entitlement_policy
                            ):
                                return "provenance-unverified"
                            matched_entry = entry
                            break
                    if matched_entry is None:
                        return "provenance-unverified"

                    if verify_record_payloads:
                        seg_rows = _parse_segment_rows(manifest, matched_entry)
                        if seg_rows is None:
                            return "provenance-unverified"
                        seg_record = seg_rows.get((record.record_id, record.revision))
                        if seg_record is None or (
                            storage_record_canonical_payload(seg_record)
                            != storage_record_canonical_payload(record)
                        ):
                            return "provenance-unverified"
                    elif matched_entry.segment_id not in verified_file_segments:
                        if _verify_segment_file(matched_entry) is None:
                            return "provenance-unverified"
                        verified_file_segments.add(matched_entry.segment_id)

                    for row_rev, _row_seq, _row_sha, entry in rows:
                        if row_rev <= record.revision:
                            continue
                        if entry.available_time_end_utc <= as_of_utc:
                            return "evidence-superseded"
                        if entry.available_time_start_utc <= as_of_utc:
                            seg_rows = _parse_segment_rows(manifest, entry)
                            if seg_rows is None:
                                return "provenance-unverified"
                            higher = seg_rows.get((record.record_id, row_rev))
                            if higher is None:
                                return "provenance-unverified"
                            if higher.available_time_utc <= as_of_utc:
                                return "evidence-superseded"
                if stream_windows is not None:
                    for (
                        source,
                        record_type,
                        avail_from,
                        avail_to,
                        expected_sha,
                    ) in stream_windows:
                        try:
                            current_sha = self._manifest_fingerprint_in_snapshot(
                                manifest,
                                "silver",
                                source,
                                available_from_utc=avail_from,
                                available_to_utc=avail_to,
                                record_type=record_type,
                            )
                        except (StorageReadError, OSError):
                            return "provenance-unverified"
                        if current_sha != expected_sha:
                            return "evidence-superseded"
        return None

    def read(
        self,
        layer: StorageLayer,
        source: str,
        *,
        available_from_utc: NanosecondTimestamp,
        available_to_utc: NanosecondTimestamp,
        entitlement: EntitlementRegistry,
        as_of_utc: NanosecondTimestamp,
        purpose: Literal["display", "replay"] = "display",
        timestamp_contract: ProviderTimestampContract | None = None,
        latest_revisions_only: bool = False,
        record_type: str | None = None,
    ) -> pa.Table:
        available_from_utc = NANOSECOND_ADAPTER.validate_python(available_from_utc)
        available_to_utc = NANOSECOND_ADAPTER.validate_python(available_to_utc)
        as_of_utc = NANOSECOND_ADAPTER.validate_python(as_of_utc)
        if purpose not in {"display", "replay"}:
            raise ValueError("purpose must be display or replay")
        if not isinstance(latest_revisions_only, bool):
            raise TypeError("latest_revisions_only must be boolean")
        if latest_revisions_only and layer != "silver":
            raise ValueError("latest revision reads are available only for Silver")
        if available_to_utc < available_from_utc:
            raise ValueError("available_to_utc must not precede available_from_utc")
        if purpose == "replay" and available_to_utc > as_of_utc:
            raise StorageEntitlementError(
                "replay availability window cannot extend beyond as_of_utc"
            )
        if not source.strip():
            raise ValueError("source cannot be blank")
        if record_type is not None and (
            not isinstance(record_type, str) or not record_type.strip()
        ):
            raise ValueError("record_type cannot be blank")
        entitlement = ParquetSegmentStorage._resolve_entitlement(
            entitlement,
            source=source,
            policy=None,
        )
        if entitlement.source != source:
            raise StorageEntitlementError(
                "read source does not match provider entitlement"
            )
        if not entitlement.allows_storage(as_of_utc):
            raise StorageEntitlementError(
                "provider entitlement does not currently allow storage"
            )
        if not entitlement.allows_display(as_of_utc):
            raise StorageEntitlementError(
                "provider entitlement does not currently allow display"
            )
        if purpose == "replay":
            if not isinstance(timestamp_contract, ProviderTimestampContract):
                raise TypeError("replay reads require a timestamp contract")
            timestamp_contract = ProviderTimestampContract.model_validate(
                timestamp_contract.model_dump()
            )
            if timestamp_contract.source != source:
                raise StorageEntitlementError(
                    "timestamp source does not match the read source"
                )
            if not timestamp_contract.is_strict_replay_eligible(as_of_utc):
                raise StorageEntitlementError(
                    "timestamp contract is not strict-replay eligible"
                )
            if (
                record_type is not None
                and timestamp_contract.record_type != record_type
            ):
                raise StorageEntitlementError(
                    "timestamp record type does not match the read records"
                )
        self.layout.for_layer(layer)
        manifest_path = self.layout.state / "storage.sqlite3"
        if not manifest_path.is_file():
            return pa.Table.from_pylist([], schema=storage_arrow_schema())
        with duckdb.connect() as connection:
            connection.execute(f"SET memory_limit = '{self.memory_limit}'")
            connection.execute("SET autoinstall_known_extensions = false")
            connection.execute("SET autoload_known_extensions = false")
            with SqliteStorage(
                manifest_path,
                initialize=False,
                read_only=True,
            ) as manifest:
                entries = tuple(
                    entry
                    for entry in manifest.segment_manifest()
                    if entry.storage_layer == layer
                    and entry.source == source
                    and (record_type is None or entry.record_type == record_type)
                    and entry.available_time_end_utc >= available_from_utc
                    and entry.available_time_start_utc <= available_to_utc
                )
                indexed_records = {
                    entry.segment_id: manifest.segment_records(entry.segment_id)
                    for entry in entries
                }
            mismatched = [
                entry
                for entry in entries
                if entry.entitlement_policy != entitlement.entitlement_policy
            ]
            if mismatched:
                raise StorageEntitlementError(
                    "manifest entitlement policy does not match the read policy"
                )
            if purpose == "replay" and any(
                entry.record_type != timestamp_contract.record_type for entry in entries
            ):
                raise StorageEntitlementError(
                    "timestamp record type does not match the read records"
                )
            segment_tables: list[pa.Table] = []
            for entry in entries:
                path = self.layout.root / entry.relative_path
                if not path.is_file():
                    raise StorageReadError(
                        f"manifest segment is missing: {entry.relative_path}"
                    )
                content = path.read_bytes()
                if hashlib.sha256(content).hexdigest() != entry.sha256:
                    raise StorageReadError(
                        f"manifest checksum mismatch: {entry.relative_path}"
                    )
                if len(content) != entry.byte_size:
                    raise StorageReadError(
                        f"manifest byte size mismatch: {entry.relative_path}"
                    )
                try:
                    segment_table = align_storage_table(
                        pq.read_table(pa.BufferReader(content))
                    )
                except pa.ArrowException as error:
                    raise StorageReadError(
                        f"manifest segment is invalid Parquet: {entry.relative_path}"
                    ) from error
                if purpose == "replay":
                    segment_table = self._validate_replay_read_table(
                        segment_table,
                        entry,
                        entitlement,
                        indexed_records[entry.segment_id],
                        as_of_utc,
                        available_from_utc,
                        available_to_utc,
                    )
                else:
                    self._validate_read_table(
                        segment_table,
                        entry,
                        entitlement,
                        indexed_records[entry.segment_id],
                        as_of_utc,
                    )
                segment_tables.append(segment_table)
            if not segment_tables:
                return pa.Table.from_pylist([], schema=storage_arrow_schema())
            arrow_table = (
                segment_tables[0]
                if len(segment_tables) == 1
                else pa.concat_tables(segment_tables)
            )
            connection.register("manifest_segments", arrow_table)
            revision_clause = (
                """
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY storage_layer, record_id
                    ORDER BY revision DESC, sequence_number DESC,
                             available_time_utc DESC, received_time_utc DESC,
                             provider_time_utc DESC, event_time_utc DESC,
                             correlation_id DESC, entitlement_policy DESC,
                             source DESC, source_symbol DESC,
                             canonical_symbol DESC, record_type DESC,
                             data_classification DESC, payload_json DESC,
                             value_body_json DESC, value_body_sha256 DESC
                ) = 1
                """
                if latest_revisions_only
                else ""
            )
            record_type_clause = (
                "AND record_type = ?" if record_type is not None else ""
            )
            params: list[object] = [
                layer,
                source,
                available_from_utc,
                available_to_utc,
            ]
            if record_type is not None:
                params.append(record_type)
            return connection.execute(
                f"""
                SELECT *
                FROM manifest_segments
                WHERE storage_layer = ?
                  AND source = ?
                  AND available_time_utc >= ?
                  AND available_time_utc <= ?
                  {record_type_clause}
                {revision_clause}
                ORDER BY available_time_utc, received_time_utc,
                         provider_time_utc, event_time_utc, source,
                         canonical_symbol, source_symbol, sequence_number,
                         record_id, revision, correlation_id,
                         entitlement_policy, storage_layer, data_classification,
                         record_type, payload_json, value_body_json,
                         value_body_sha256
                """,
                params,
            ).to_arrow_table()

    @staticmethod
    def _validate_read_table(
        table: pa.Table,
        entry: SegmentManifestEntry,
        entitlement: ProviderEntitlement,
        indexed_records: tuple[SegmentIndexRow, ...],
        as_of_utc: int,
    ) -> None:
        write_entitlement, expected_classification = (
            DuckDBHistoryReader._validate_manifest_entitlement(entry, entitlement)
        )
        try:
            records = tuple(
                StorageRecord.model_validate(row) for row in table.to_pylist()
            )
        except ValidationError as error:
            raise StorageReadError("manifest segment contains invalid rows") from error
        if len(records) != entry.row_count:
            raise StorageReadError(
                "manifest segment row count changed between write and read"
            )
        for record in records:
            retention_ns = (
                min(
                    write_entitlement.retention_days,
                    entitlement.retention_days,
                )
                * 86_400_000_000_000
            )
            if as_of_utc - record.available_time_utc > retention_ns:
                raise StorageReadError(
                    "manifest record is outside the authorized retention window"
                )
            identity = (
                record.storage_layer,
                record.source,
                record.record_type,
                record.entitlement_policy,
                record.data_classification,
            )
            expected = (
                entry.storage_layer,
                entry.source,
                entry.record_type,
                entry.entitlement_policy,
                expected_classification,
            )
            if identity != expected:
                raise StorageReadError(
                    "manifest segment row identity does not match admission policy"
                )
        sequences = [record.sequence_number for record in records]
        expected_sequences = list(range(entry.sequence_start, entry.sequence_end + 1))
        actual_index = tuple(record_index_row(record) for record in records)
        if (
            sequences != expected_sequences
            or actual_index != indexed_records
            or min(record.event_time_utc for record in records)
            != entry.event_time_start_utc
            or max(record.event_time_utc for record in records)
            != entry.event_time_end_utc
            or min(record.available_time_utc for record in records)
            != entry.available_time_start_utc
            or max(record.available_time_utc for record in records)
            != entry.available_time_end_utc
        ):
            raise StorageReadError(
                "manifest segment rows do not match the manifest ranges"
            )

    @staticmethod
    def _validate_replay_read_table(
        table: pa.Table,
        entry: SegmentManifestEntry,
        entitlement: ProviderEntitlement,
        indexed_records: tuple[SegmentIndexRow, ...],
        as_of_utc: int,
        available_from_utc: int,
        available_to_utc: int,
    ) -> pa.Table:
        write_entitlement, expected_classification = (
            DuckDBHistoryReader._validate_manifest_entitlement(entry, entitlement)
        )
        records = DuckDBHistoryReader._records_in_available_window(
            table,
            available_from_utc,
            available_to_utc,
        )
        if (
            write_entitlement.retention_days is None
            or entitlement.retention_days is None
        ):
            raise StorageReadError("replay retention evidence is incomplete")
        retention_days = min(
            write_entitlement.retention_days,
            entitlement.retention_days,
        )
        indexed = set(indexed_records)
        for record in records:
            retention_ns = retention_days * 86_400_000_000_000
            if as_of_utc - record.available_time_utc > retention_ns:
                raise StorageReadError(
                    "manifest record is outside the authorized retention window"
                )
            identity = (
                record.storage_layer,
                record.source,
                record.record_type,
                record.entitlement_policy,
                record.data_classification,
            )
            expected = (
                entry.storage_layer,
                entry.source,
                entry.record_type,
                entry.entitlement_policy,
                expected_classification,
            )
            if identity != expected:
                raise StorageReadError(
                    "manifest segment row identity does not match admission policy"
                )
            index = record_index_row(record)
            if index not in indexed:
                raise StorageReadError(
                    "manifest record/revision index is missing a replay row"
                )
        if not records:
            return pa.Table.from_pylist([], schema=storage_arrow_schema())
        return pa.Table.from_pylist(
            [storage_record_canonical_payload(record) for record in records],
            schema=storage_arrow_schema(),
        )

    @staticmethod
    def _records_in_available_window(
        table: pa.Table,
        available_from_utc: int,
        available_to_utc: int,
    ) -> tuple[StorageRecord, ...]:
        admitted_rows = [
            row
            for row in table.to_pylist()
            if available_from_utc <= row.get("available_time_utc") <= available_to_utc
        ]
        try:
            return tuple(StorageRecord.model_validate(row) for row in admitted_rows)
        except ValidationError as error:
            raise StorageReadError(
                "manifest segment contains invalid replay rows"
            ) from error

    @staticmethod
    def _validate_manifest_entitlement(
        entry: SegmentManifestEntry,
        entitlement: ProviderEntitlement,
    ) -> tuple[ProviderEntitlement, str]:
        if (
            entry.entitlement_snapshot_json is None
            or entry.entitlement_fingerprint is None
            or entry.authorization_time_utc is None
        ):
            raise StorageReadError(
                "manifest is missing write-time entitlement evidence"
            )
        if (
            hashlib.sha256(entry.entitlement_snapshot_json.encode("utf-8")).hexdigest()
            != entry.entitlement_fingerprint
        ):
            raise StorageReadError("manifest entitlement snapshot fingerprint mismatch")
        try:
            write_entitlement = ProviderEntitlement.model_validate_json(
                entry.entitlement_snapshot_json
            )
        except ValidationError as error:
            raise StorageReadError(
                "manifest entitlement snapshot is invalid"
            ) from error
        if (
            write_entitlement.entitlement_policy != entry.entitlement_policy
            or write_entitlement.source != entry.source
            or not write_entitlement.allows_storage(entry.authorization_time_utc)
            or write_entitlement.retention_right != "allowed"
            or write_entitlement.retention_days is None
            or entitlement.retention_right != "allowed"
            or entitlement.retention_days is None
            or write_entitlement.source != entitlement.source
            or write_entitlement.entitlement_policy != entitlement.entitlement_policy
            or write_entitlement.data_classification != entitlement.data_classification
            or write_entitlement.retention_days != entitlement.retention_days
        ):
            raise StorageReadError(
                "manifest entitlement snapshot did not authorize storage"
            )
        expected_classification = {
            "bronze": entitlement.data_classification,
            "silver": "normalized",
            "gold": "derived",
        }[entry.storage_layer]
        if entitlement.data_classification != expected_classification:
            raise StorageEntitlementError(
                "read layer classification does not match entitlement"
            )
        return write_entitlement, expected_classification

    @staticmethod
    def _sha256(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as segment:
            for block in iter(lambda: segment.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()

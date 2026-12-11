"""Entitlement-gated Bronze/Silver/Gold segment storage and recovery."""

from __future__ import annotations

import hashlib
import os
import re
from collections import defaultdict
from pathlib import Path
from typing import Final, Literal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import TypeAdapter, ValidationError

from .contracts import NanosecondTimestamp
from .provider_governance import (
    ProviderEntitlement,
    ProviderTimestampContract,
)
from .storage_contracts import (
    RecoveryIssue,
    RecoveryReport,
    SegmentManifestEntry,
    StorageLayer,
    StorageRecord,
)
from .storage_io import fsync_directory
from .storage_sqlite import SqliteStorage

NANOSECOND_ADAPTER = TypeAdapter(NanosecondTimestamp)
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
        ]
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
        entitlement: ProviderEntitlement,
        as_of_utc: NanosecondTimestamp,
    ) -> SegmentManifestEntry:
        """Write an immutable segment and then register it transactionally."""
        as_of_utc = NANOSECOND_ADAPTER.validate_python(as_of_utc)
        if not isinstance(entitlement, ProviderEntitlement):
            raise TypeError("entitlement must be a validated ProviderEntitlement")
        entitlement = ProviderEntitlement.model_validate(entitlement.model_dump())
        if not records:
            raise ValueError("a segment requires at least one record")
        validated = tuple(
            self._validate_record(record, entitlement, as_of_utc) for record in records
        )
        self._validate_segment_consistency(validated)
        record_payloads = [record.model_dump(mode="json") for record in validated]
        canonical_rows = "\n".join(
            record.model_dump_json() for record in validated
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
        destination = self.layout.root / relative_path
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            raise FileExistsError(f"immutable segment already exists: {destination}")
        temporary = destination.with_suffix(".parquet.tmp")
        if temporary.exists():
            raise FileExistsError(f"segment temp path already exists: {temporary}")
        table = pa.Table.from_pylist(
            record_payloads,
            schema=storage_arrow_schema(),
        )
        with temporary.open("wb") as parquet_file:
            pq.write_table(table, parquet_file)
            parquet_file.flush()
            os.fsync(parquet_file.fileno())
        checksum = self._sha256(temporary)
        os.replace(temporary, destination)
        fsync_directory(destination.parent)
        entry = SegmentManifestEntry(
            schema_version="1.0.0",
            segment_id=segment_id,
            storage_layer=first.storage_layer,
            relative_path=relative_path,
            source=first.source,
            record_type=first.record_type,
            entitlement_policy=first.entitlement_policy,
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
            byte_size=destination.stat().st_size,
            sha256=checksum,
            created_time_utc=as_of_utc,
        )
        self.manifest.register_segment(entry, validated)
        return entry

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
                if self._sha256(path) != entry.sha256:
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
                segment_issues = self._inspect_manifest_segment(path, entry)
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
            for record_id, revision, sequence in self.manifest.segment_records(
                previous.segment_id
            )
        }
        current_by_sequence = {
            sequence: (record_id, revision)
            for record_id, revision, sequence in self.manifest.segment_records(
                current.segment_id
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
        if record.storage_layer == "bronze" and (
            entitlement.provider_payload_right != "allowed"
            or not entitlement.data_classification.startswith("raw-")
        ):
            raise StorageEntitlementError(
                "Bronze requires raw-provider storage payload permission"
            )
        return record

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
    ) -> list[RecoveryIssue]:
        try:
            rows = pq.read_table(path).to_pylist()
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
        if path.stat().st_size != entry.byte_size:
            issues.append(
                RecoveryIssue(
                    schema_version="1.0.0",
                    issue_kind="segment-row-mismatch",
                    relative_path=entry.relative_path,
                    detail=(
                        f"manifest byte size {entry.byte_size} does not match "
                        f"segment byte size {path.stat().st_size}"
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
        actual = tuple(
            (record.record_id, record.revision, record.sequence_number)
            for record in records
        )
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

    def read(
        self,
        layer: StorageLayer,
        source: str,
        *,
        available_from_utc: NanosecondTimestamp,
        available_to_utc: NanosecondTimestamp,
        entitlement: ProviderEntitlement,
        as_of_utc: NanosecondTimestamp,
        purpose: Literal["display", "replay"] = "display",
        timestamp_contract: ProviderTimestampContract | None = None,
    ) -> pa.Table:
        available_from_utc = NANOSECOND_ADAPTER.validate_python(available_from_utc)
        available_to_utc = NANOSECOND_ADAPTER.validate_python(available_to_utc)
        as_of_utc = NANOSECOND_ADAPTER.validate_python(as_of_utc)
        if purpose not in {"display", "replay"}:
            raise ValueError("purpose must be display or replay")
        if available_to_utc < available_from_utc:
            raise ValueError("available_to_utc must not precede available_from_utc")
        if purpose == "replay" and available_to_utc > as_of_utc:
            raise StorageEntitlementError(
                "replay availability window cannot extend beyond as_of_utc"
            )
        if not source.strip():
            raise ValueError("source cannot be blank")
        if not isinstance(entitlement, ProviderEntitlement):
            raise TypeError("entitlement must be a validated ProviderEntitlement")
        entitlement = ProviderEntitlement.model_validate(entitlement.model_dump())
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
            ) as manifest:
                entries = tuple(
                    entry
                    for entry in manifest.segment_manifest()
                    if entry.storage_layer == layer
                    and entry.source == source
                    and entry.available_time_end_utc >= available_from_utc
                    and entry.available_time_start_utc <= available_to_utc
                )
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
            paths: list[str] = []
            for entry in entries:
                path = self.layout.root / entry.relative_path
                if not path.is_file():
                    raise StorageReadError(
                        f"manifest segment is missing: {entry.relative_path}"
                    )
                if self._sha256(path) != entry.sha256:
                    raise StorageReadError(
                        f"manifest checksum mismatch: {entry.relative_path}"
                    )
                paths.append(path.as_posix())
            if not paths:
                return pa.Table.from_pylist([], schema=storage_arrow_schema())
            return connection.execute(
                """
                SELECT *
                FROM read_parquet(?)
                WHERE storage_layer = ?
                  AND source = ?
                  AND available_time_utc >= ?
                  AND available_time_utc <= ?
                ORDER BY available_time_utc, sequence_number
                """,
                [
                    paths,
                    layer,
                    source,
                    available_from_utc,
                    available_to_utc,
                ],
            ).to_arrow_table()

    @staticmethod
    def _sha256(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as segment:
            for block in iter(lambda: segment.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()

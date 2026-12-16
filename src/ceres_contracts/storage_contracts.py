"""Versioned durability contracts for storage and recovery."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import (
    Field,
    SerializerFunctionWrapHandler,
    model_serializer,
    model_validator,
)

from .contracts import (
    CeresBaseModel,
    EntitlementPolicy,
    NanosecondTimestamp,
    VersionedIdentifier,
    absolute_end_json_schema,
)

StorageLayer = Literal["bronze", "silver", "gold"]
LedgerKind = Literal[
    "manual-fill",
    "position",
    "journal",
    "scheduler-job",
    "audit",
]
RecoveryIssueKind = Literal[
    "orphan-temp",
    "unlisted-segment",
    "checksum-mismatch",
    "missing-segment",
    "missing-sequence-range",
    "overlapping-sequence-range",
    "missing-time-range",
    "internal-sequence-gap",
    "segment-row-mismatch",
    "segment-revision-mismatch",
]
Sha256Checksum = Annotated[
    str,
    Field(
        strict=True,
        pattern=r"^[0-9a-f]{64}\z",
    ),
    absolute_end_json_schema(r"^[0-9a-f]{64}\z"),
]
ManifestRelativePath = Annotated[
    str,
    Field(
        strict=True,
        pattern=(
            r"^(bronze|silver|gold)/[a-z0-9]+(?:-[a-z0-9]+)*/"
            r"[0-9a-f]{64}\.parquet\z"
        ),
    ),
    absolute_end_json_schema(
        r"^(bronze|silver|gold)/[a-z0-9]+(?:-[a-z0-9]+)*/"
        r"[0-9a-f]{64}\.parquet\z"
    ),
]


def validate_json_object_payload(value: str) -> str:
    """Validate UTF-8 JSON without floats, non-finite values, or duplicate keys."""

    def reject_constant(token: str) -> None:
        raise ValueError(f"non-finite JSON value {token!r} is not permitted")

    def reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, item in pairs:
            if key in result:
                raise ValueError(f"duplicate JSON key {key!r}")
            result[key] = item
        return result

    parsed = json.loads(
        value,
        parse_float=Decimal,
        parse_constant=reject_constant,
        object_pairs_hook=reject_duplicate_keys,
    )
    if not isinstance(parsed, dict):
        raise ValueError("payload_json must contain a JSON object")

    def reject_decimal_numbers(item: object) -> None:
        if isinstance(item, Decimal):
            raise ValueError("decimal values must be strings on the JSON wire")
        if isinstance(item, dict):
            for child in item.values():
                reject_decimal_numbers(child)
        elif isinstance(item, list):
            for child in item:
                reject_decimal_numbers(child)

    reject_decimal_numbers(parsed)
    return value


def value_body_digest(value_body_json: str) -> str:
    """Checksum the exact value-body bytes stored with a StorageRecord."""

    preserved = validate_json_object_payload(value_body_json)
    if preserved != value_body_json:
        raise ValueError("value_body_json was not preserved")
    return hashlib.sha256(value_body_json.encode("utf-8")).hexdigest()


class StorageRecord(CeresBaseModel):
    storage_layer: StorageLayer
    data_classification: Literal[
        "raw-provider",
        "raw-opra",
        "normalized",
        "derived",
    ]
    source: str = Field(min_length=1)
    record_type: str = Field(min_length=1)
    record_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    source_symbol: str | None = None
    canonical_symbol: str | None = None
    sequence_number: int = Field(strict=True, ge=0)
    revision: int = Field(strict=True, ge=0)
    event_time_utc: NanosecondTimestamp
    provider_time_utc: NanosecondTimestamp
    received_time_utc: NanosecondTimestamp
    available_time_utc: NanosecondTimestamp
    entitlement_policy: EntitlementPolicy
    payload_json: str = Field(min_length=2)
    value_body_json: str | None = None
    value_body_sha256: Sha256Checksum | None = None

    @model_validator(mode="after")
    def validate_storage_record(self) -> StorageRecord:
        expected = {
            "bronze": {"raw-provider", "raw-opra"},
            "silver": {"normalized"},
            "gold": {"derived"},
        }
        if self.data_classification not in expected[self.storage_layer]:
            raise ValueError(
                f"{self.storage_layer} requires its matching data classification"
            )
        if not (
            self.event_time_utc
            <= self.provider_time_utc
            <= self.received_time_utc
            <= self.available_time_utc
        ):
            raise ValueError("storage timestamp ordering is invalid")
        self_payload = validate_json_object_payload(self.payload_json)
        if self_payload != self.payload_json:
            raise ValueError("payload_json was not preserved")
        has_body = self.value_body_json is not None
        has_digest = self.value_body_sha256 is not None
        if has_body != has_digest:
            raise ValueError("value body and checksum must be stored together")
        if self.value_body_json is not None:
            if value_body_digest(self.value_body_json) != self.value_body_sha256:
                raise ValueError("value body checksum does not match value_body_json")
        return self

    @model_serializer(mode="wrap")
    def serialize_storage_record(
        self,
        handler: SerializerFunctionWrapHandler,
    ) -> dict[str, object]:
        """Omit a null value-body pair from this record and every parent dump."""

        data = handler(self)
        excluded = storage_record_wire_exclude(self)
        if excluded is None or not isinstance(data, dict):
            return data
        rendered = dict(data)
        for field_name in excluded:
            rendered.pop(field_name, None)
        return rendered


def storage_record_wire_exclude(record: StorageRecord) -> set[str] | None:
    """Omit the value-body pair only when both fields are null.

    Other nulls, such as ``source_symbol``, stay on the wire. A present body
    keeps both fields so the checksum remains visible.
    """

    if record.value_body_json is None and record.value_body_sha256 is None:
        return {"value_body_json", "value_body_sha256"}
    return None


def storage_record_canonical_payload(record: StorageRecord) -> dict[str, object]:
    """Return the JSON object used for segment identity and replay input."""

    return record.model_dump(mode="json")


def storage_record_canonical_json(record: StorageRecord) -> str:
    """Return the canonical JSON text used for segment ids."""

    return record.model_dump_json()


class SegmentManifestEntry(CeresBaseModel):
    segment_id: VersionedIdentifier
    storage_layer: StorageLayer
    relative_path: ManifestRelativePath
    source: str = Field(min_length=1)
    record_type: str = Field(min_length=1)
    entitlement_policy: EntitlementPolicy
    entitlement_snapshot_json: str | None = None
    entitlement_fingerprint: Sha256Checksum | None = None
    authorization_time_utc: NanosecondTimestamp | None = None
    sequence_start: int = Field(strict=True, ge=0)
    sequence_end: int = Field(strict=True, ge=0)
    event_time_start_utc: NanosecondTimestamp
    event_time_end_utc: NanosecondTimestamp
    available_time_start_utc: NanosecondTimestamp
    available_time_end_utc: NanosecondTimestamp
    row_count: int = Field(strict=True, gt=0)
    byte_size: int = Field(strict=True, gt=0)
    sha256: Sha256Checksum
    created_time_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_entry(self) -> SegmentManifestEntry:
        if self.sequence_end < self.sequence_start:
            raise ValueError("sequence_end must not precede sequence_start")
        if self.event_time_end_utc < self.event_time_start_utc:
            raise ValueError("event_time_end_utc must not precede start")
        if self.available_time_end_utc < self.available_time_start_utc:
            raise ValueError("available_time_end_utc must not precede start")
        if self.available_time_start_utc < self.event_time_start_utc:
            raise ValueError("available time cannot precede event time")
        parts = self.relative_path.split("/")
        if parts[0] != self.storage_layer:
            raise ValueError("manifest path must stay inside its storage layer")
        optional_evidence = (
            self.entitlement_snapshot_json,
            self.entitlement_fingerprint,
            self.authorization_time_utc,
        )
        if any(value is not None for value in optional_evidence) and not all(
            value is not None for value in optional_evidence
        ):
            raise ValueError("entitlement snapshot evidence must be complete or absent")
        return self


class RecoveryIssue(CeresBaseModel):
    issue_kind: RecoveryIssueKind
    relative_path: str | None = None
    detail: str = Field(min_length=1)
    quarantined_path: str | None = None


class RecoveryReport(CeresBaseModel):
    recovered_time_utc: NanosecondTimestamp
    issues: tuple[RecoveryIssue, ...]

    @model_validator(mode="after")
    def validate_report(self) -> RecoveryReport:
        for issue in self.issues:
            if issue.issue_kind.endswith("range") and not issue.detail:
                raise ValueError("range recovery issues require detail")
            if issue.quarantined_path and not issue.relative_path:
                raise ValueError("quarantined issues require relative_path")
        return self


class LedgerRecord(CeresBaseModel):
    ledger_kind: LedgerKind
    record_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    created_time_utc: NanosecondTimestamp
    payload_json: str = Field(min_length=2)

    @model_validator(mode="after")
    def validate_record(self) -> LedgerRecord:
        validate_json_object_payload(self.payload_json)
        return self


class LedgerCommit(CeresBaseModel):
    record_id: VersionedIdentifier
    ledger_kind: LedgerKind
    outbox_message_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    committed_time_utc: NanosecondTimestamp
    acknowledged: Literal[True] = True


class OutboxMessage(CeresBaseModel):
    message_id: VersionedIdentifier
    ledger_kind: LedgerKind
    record_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    payload_json: str = Field(min_length=2)
    created_time_utc: NanosecondTimestamp
    delivery_attempts: int = Field(strict=True, ge=0)

    @model_validator(mode="after")
    def validate_message(self) -> OutboxMessage:
        validate_json_object_payload(self.payload_json)
        return self


class OutboxDelivery(CeresBaseModel):
    message_id: VersionedIdentifier
    consumer_id: str = Field(min_length=1)
    delivered_time_utc: NanosecondTimestamp
    duplicate: bool = Field(strict=True)


STORAGE_MODELS = (
    StorageRecord,
    SegmentManifestEntry,
    RecoveryIssue,
    RecoveryReport,
    LedgerRecord,
    LedgerCommit,
    OutboxMessage,
    OutboxDelivery,
)

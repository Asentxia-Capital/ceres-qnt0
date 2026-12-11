"""Strict replay state, disposition, and checkpoint contracts."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from typing import Literal

from pydantic import Field, model_validator

from ceres_contracts.contracts import (
    CeresBaseModel,
    CodeVersion,
    EntitlementPolicy,
    ExactDecimal,
    MarketEvent,
    MarketSnapshot,
    NanosecondTimestamp,
    NonNegativeInteger,
    ReplayManifest,
    VersionedIdentifier,
)
from ceres_contracts.storage_contracts import (
    Sha256Checksum,
    StorageRecord,
)
from ceres_sentinel import (
    DependencyHealth,
    DependencyRequirement,
    SentinelConfiguration,
    SentinelEvaluation,
)


def canonical_payload_bytes(payload: object) -> bytes:
    """Serialize JSON-compatible wire data in one stable representation."""
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")


class ReplayEventDisposition(CeresBaseModel):
    arrival_index: int = Field(strict=True, ge=0)
    order_index: int = Field(strict=True, ge=0)
    storage_record: StorageRecord
    event: MarketEvent | None = None
    classifications: tuple[
        Literal[
            "accepted",
            "duplicate",
            "out-of-order",
            "late-arrival",
            "sequence-gap",
            "data-gap",
            "correction",
            "invalid",
            "sequence-conflict",
            "time-gap",
        ],
        ...,
    ]
    gap_start: int | None = Field(default=None, strict=True, ge=0)
    gap_end: int | None = Field(default=None, strict=True, ge=0)
    source_watermark: NonNegativeInteger
    snapshot: MarketSnapshot | None = None
    sentinel_evaluation: SentinelEvaluation | None = None
    sentinel_configuration: SentinelConfiguration | None = None
    sentinel_requirements: tuple[DependencyRequirement, ...] = ()
    analysis_permitted: bool = Field(strict=True)
    certainty_multiplier: ExactDecimal
    reason_codes: tuple[str, ...] = ()
    evidence_refs: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_disposition(self) -> ReplayEventDisposition:
        if not self.classifications:
            raise ValueError("at least one replay classification is required")
        if len(self.classifications) != len(set(self.classifications)):
            raise ValueError("replay classifications must be unique")
        if not 0 <= self.certainty_multiplier <= 1:
            raise ValueError("certainty multiplier must be between zero and one")
        if (self.gap_start is None) != (self.gap_end is None):
            raise ValueError("gap start and end must be paired")
        if self.gap_start is not None and self.gap_end < self.gap_start:
            raise ValueError("gap end cannot precede gap start")
        accepted = "accepted" in self.classifications
        if accepted and (self.event is None or self.snapshot is None):
            raise ValueError("accepted events require an event and snapshot")
        if not accepted and self.snapshot is not None:
            raise ValueError("ignored events cannot publish a snapshot")
        if (
            self.sentinel_evaluation is not None
            and self.sentinel_evaluation.evaluation_time_utc
            != self.storage_record.available_time_utc
        ):
            raise ValueError("Sentinel evaluation must use the event availability time")
        return self


class ReplayState(CeresBaseModel):
    replay_id: VersionedIdentifier
    run_input_sha256: Sha256Checksum
    segment_manifest_sha256: Sha256Checksum
    source: str = Field(min_length=1)
    record_type: str = Field(min_length=1)
    as_of_utc: NanosecondTimestamp
    seed: int = Field(strict=True, ge=0)
    checkpoint_epoch: int = Field(strict=True, ge=0)
    event_time_gap_limit_ns: int = Field(strict=True, gt=0, le=2**63 - 1)
    processed_count: int = Field(strict=True, ge=0)
    source_watermarks: dict[str, NonNegativeInteger]
    last_sequence_by_source: dict[str, NonNegativeInteger]
    last_event_time_by_source: dict[str, NonNegativeInteger]
    record_revisions: dict[str, NonNegativeInteger]
    seen_record_sha256: tuple[Sha256Checksum, ...]
    active_event_by_record: dict[VersionedIdentifier, VersionedIdentifier]
    active_event_ids: tuple[VersionedIdentifier, ...]
    dispositions: tuple[ReplayEventDisposition, ...]
    latest_dependency_health: dict[str, DependencyHealth]
    latest_dependency_requirements: dict[str, DependencyRequirement]
    last_snapshot: MarketSnapshot | None = None
    last_sentinel_evaluation: SentinelEvaluation | None = None

    @model_validator(mode="after")
    def validate_state(self) -> ReplayState:
        if self.processed_count != len(self.dispositions):
            raise ValueError("processed count must match replay dispositions")
        if len(self.seen_record_sha256) != len(set(self.seen_record_sha256)):
            raise ValueError("seen record fingerprints must be unique")
        if len(self.active_event_ids) != len(set(self.active_event_ids)):
            raise ValueError("active event IDs must be unique")
        if tuple(sorted(self.active_event_by_record.values())) != self.active_event_ids:
            raise ValueError("active event index disagrees with active event IDs")
        for disposition in self.dispositions:
            if disposition.storage_record.source != self.source:
                raise ValueError("replay state contains a mismatched source")
            if disposition.storage_record.record_type != self.record_type:
                raise ValueError("replay state contains a mismatched record type")
        for dependency_id, health in self.latest_dependency_health.items():
            if health.dependency_id != dependency_id:
                raise ValueError(
                    "latest dependency health key does not match its dependency ID"
                )
        for dependency_id, requirement in self.latest_dependency_requirements.items():
            if requirement.dependency_id != dependency_id:
                raise ValueError(
                    "latest dependency requirement key does not match its dependency ID"
                )
        if set(self.latest_dependency_requirements) - set(
            self.latest_dependency_health
        ):
            raise ValueError("latest dependency requirements require matching health")
        return self


class ReplayCheckpoint(CeresBaseModel):
    checkpoint_id: VersionedIdentifier
    replay_id: VersionedIdentifier
    code_version: CodeVersion
    seed: int = Field(strict=True, ge=0)
    checkpoint_epoch: int = Field(strict=True, ge=0)
    source: str = Field(min_length=1)
    record_type: str = Field(min_length=1)
    as_of_utc: NanosecondTimestamp
    run_input_sha256: Sha256Checksum
    segment_manifest_sha256: Sha256Checksum
    state_sha256: Sha256Checksum
    checkpoint_sha256: Sha256Checksum
    checkpoint_authentication_sha256: Sha256Checksum
    state: ReplayState

    @model_validator(mode="after")
    def validate_checkpoint(self) -> ReplayCheckpoint:
        if (
            self.state.replay_id != self.replay_id
            or self.state.seed != self.seed
            or self.state.checkpoint_epoch != self.checkpoint_epoch
            or self.state.source != self.source
            or self.state.record_type != self.record_type
            or self.state.as_of_utc != self.as_of_utc
            or self.state.run_input_sha256 != self.run_input_sha256
            or self.state.segment_manifest_sha256 != self.segment_manifest_sha256
            or self.state.event_time_gap_limit_ns <= 0
        ):
            raise ValueError("checkpoint envelope does not match replay state")
        state_bytes = canonical_payload_bytes(
            self.state.model_dump(mode="json"),
        )
        if hashlib.sha256(state_bytes).hexdigest() != self.state_sha256:
            raise ValueError("checkpoint state SHA-256 mismatch")
        expected_identity = hashlib.sha256(
            canonical_payload_bytes(
                {
                    "checkpoint_epoch": self.checkpoint_epoch,
                    "replay_id": self.replay_id,
                    "run_input_sha256": self.run_input_sha256,
                    "segment_manifest_sha256": self.segment_manifest_sha256,
                    "seed": self.seed,
                    "state_sha256": self.state_sha256,
                }
            )
        ).hexdigest()
        if self.checkpoint_id != f"checkpoint:{expected_identity}":
            raise ValueError("checkpoint ID does not match bound replay identity")
        payload = self.model_dump(
            mode="json",
            exclude={
                "checkpoint_sha256",
                "checkpoint_authentication_sha256",
            },
        )
        if hashlib.sha256(canonical_payload_bytes(payload)).hexdigest() != (
            self.checkpoint_sha256
        ):
            raise ValueError("checkpoint SHA-256 mismatch")
        return self


class ReplayResult(CeresBaseModel):
    replay_id: VersionedIdentifier
    manifest: ReplayManifest
    state: ReplayState

    @model_validator(mode="after")
    def validate_result(self) -> ReplayResult:
        if self.manifest.replay_id != self.replay_id:
            raise ValueError("manifest replay ID does not match result")
        if self.state.replay_id != self.replay_id:
            raise ValueError("state replay ID does not match result")
        if self.manifest.source_watermarks != self.state.source_watermarks:
            raise ValueError("manifest and state watermarks must match")
        if self.manifest.event_ids != self.state.active_event_ids:
            raise ValueError("manifest and state active events must match")
        return self


class SyntheticReplayAuthorization(CeresBaseModel):
    authorization_id: VersionedIdentifier
    synthetic_only: Literal[True] = True
    source: str = Field(min_length=1)
    record_type: str = Field(min_length=1)
    entitlement_policy: EntitlementPolicy
    verification_status: Literal["owner-confirmed"]
    evidence_refs: tuple[str, ...] = Field(min_length=1)


def build_checkpoint(
    *,
    replay_id: str,
    code_version: str,
    checkpoint_epoch: int,
    source: str,
    record_type: str,
    as_of_utc: int,
    segment_manifest_sha256: str,
    state: ReplayState,
    authenticate: Callable[[bytes], str],
) -> ReplayCheckpoint:
    """Construct an internally bound checkpoint after hashing state and envelope."""
    state_bytes = canonical_payload_bytes(state.model_dump(mode="json"))
    state_sha256 = hashlib.sha256(state_bytes).hexdigest()
    identity = hashlib.sha256(
        canonical_payload_bytes(
            {
                "checkpoint_epoch": checkpoint_epoch,
                "replay_id": replay_id,
                "run_input_sha256": state.run_input_sha256,
                "segment_manifest_sha256": segment_manifest_sha256,
                "seed": state.seed,
                "state_sha256": state_sha256,
            }
        )
    ).hexdigest()
    payload = {
        "schema_version": "1.0.0",
        "checkpoint_id": f"checkpoint:{identity}",
        "replay_id": replay_id,
        "code_version": code_version,
        "seed": state.seed,
        "checkpoint_epoch": checkpoint_epoch,
        "source": source,
        "record_type": record_type,
        "as_of_utc": as_of_utc,
        "run_input_sha256": state.run_input_sha256,
        "segment_manifest_sha256": segment_manifest_sha256,
        "state_sha256": state_sha256,
        "state": state.model_dump(mode="json"),
    }
    payload["checkpoint_sha256"] = hashlib.sha256(
        canonical_payload_bytes(payload)
    ).hexdigest()
    payload["checkpoint_authentication_sha256"] = authenticate(
        canonical_payload_bytes(payload)
    )
    return ReplayCheckpoint.model_validate(payload)


REPLAY_MODELS = (
    SyntheticReplayAuthorization,
    ReplayEventDisposition,
    ReplayState,
    ReplayCheckpoint,
    ReplayResult,
)

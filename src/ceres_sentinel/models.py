"""Strict contracts for deterministic data-quality evaluation."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import Field, StringConstraints, model_validator

from ceres_contracts.contracts import (
    CeresBaseModel,
    CodeVersion,
    EntitlementPolicy,
    ExactDecimal,
    NanosecondTimestamp,
    NonNegativeInteger,
    VersionedIdentifier,
    absolute_end_json_schema,
)
from ceres_contracts.provider_governance import EntitlementRegistry
from ceres_contracts.storage_contracts import RecoveryReport, Sha256Checksum

MAX_HEARTBEAT_TIMEOUT_NS = 300_000_000_000
MAX_QUOTE_STALENESS_NS = 300_000_000_000
MAX_CLOCK_DRIFT_NS = 600_000_000_000
MAX_FEED_DELAY_NS = 86_400_000_000_000
MAX_EVENT_TIME_GAP_NS = 86_400_000_000_000
MAX_SEQUENCE_GAP = 1_000_000
MAX_QUEUE_DEPTH = 10_000_000

NonEmpty = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1),
    Field(strict=True),
]
ReasonCode = Annotated[
    str,
    Field(
        strict=True,
        pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*\z",
    ),
    absolute_end_json_schema(r"^[a-z0-9]+(?:-[a-z0-9]+)*\z"),
]
SentinelStatus = Literal["GREEN", "AMBER", "RED", "UNKNOWN"]
DependencyKind = Literal["provider-feed", "entitlement", "session", "storage"]
DataClassification = Literal[
    "raw-provider",
    "raw-opra",
    "normalized",
    "derived",
    "reference",
]


class SentinelReason(CeresBaseModel):
    reason_code: ReasonCode
    category: Literal[
        "feed",
        "entitlement",
        "session",
        "storage",
        "recovery",
        "configuration",
    ]
    status: SentinelStatus
    evidence_refs: tuple[NonEmpty, ...] = ()
    detail: NonEmpty | None = None


class DependencyRequirement(CeresBaseModel):
    dependency_id: VersionedIdentifier
    kind: DependencyKind
    source: NonEmpty
    canonical_symbol: NonEmpty | None = None
    entitlement_policy: EntitlementPolicy | None = None
    data_classification: DataClassification | None = None
    required_right: Literal["storage", "display"] | None = None
    allowed_open_sessions: tuple[NonEmpty, ...] = ()
    evidence_refs: tuple[NonEmpty, ...]

    @model_validator(mode="after")
    def validate_kind_fields(self) -> DependencyRequirement:
        if self.kind == "provider-feed" and self.canonical_symbol is None:
            raise ValueError("provider-feed dependencies require canonical_symbol")
        if self.kind == "entitlement":
            if (
                self.entitlement_policy is None
                or self.data_classification is None
                or self.required_right is None
            ):
                raise ValueError("entitlement dependencies require policy and rights")
        if self.kind == "session" and not self.allowed_open_sessions:
            raise ValueError("session dependencies require allowed_open_sessions")
        return self


class SentinelThresholds(CeresBaseModel):
    heartbeat_timeout_ns: int = Field(
        strict=True,
        gt=0,
        le=MAX_HEARTBEAT_TIMEOUT_NS,
    )
    quote_staleness_ns: int = Field(
        strict=True,
        gt=0,
        le=MAX_QUOTE_STALENESS_NS,
    )
    clock_drift_limit_ns: int = Field(
        strict=True,
        gt=0,
        le=MAX_CLOCK_DRIFT_NS,
    )
    feed_delay_limit_ns: int = Field(
        strict=True,
        gt=0,
        le=MAX_FEED_DELAY_NS,
    )
    event_time_gap_limit_ns: int = Field(
        strict=True,
        gt=0,
        le=MAX_EVENT_TIME_GAP_NS,
    )
    sequence_gap_limit: int = Field(
        strict=True,
        ge=0,
        le=MAX_SEQUENCE_GAP,
    )
    cross_source_disagreement_limit: ExactDecimal
    queue_depth_limit: int = Field(
        strict=True,
        ge=0,
        le=MAX_QUEUE_DEPTH,
    )
    minimum_disk_free_bytes: int = Field(
        strict=True,
        ge=0,
        le=2**63 - 1,
    )

    @model_validator(mode="after")
    def validate_thresholds(self) -> SentinelThresholds:
        if self.cross_source_disagreement_limit <= 0:
            raise ValueError("cross_source_disagreement_limit must be positive")
        return self


class SentinelConfiguration(CeresBaseModel):
    configuration_id: VersionedIdentifier
    required_dependencies: tuple[DependencyRequirement, ...] = Field(min_length=1)
    thresholds: SentinelThresholds
    amber_certainty_multiplier: ExactDecimal

    @model_validator(mode="after")
    def validate_configuration(self) -> SentinelConfiguration:
        identifiers = [item.dependency_id for item in self.required_dependencies]
        if len(identifiers) != len(set(identifiers)):
            raise ValueError("required dependency IDs must be unique")
        if not 0 < self.amber_certainty_multiplier < 1:
            raise ValueError("amber_certainty_multiplier must be between zero and one")
        return self


class FeedObservation(CeresBaseModel):
    event_id: VersionedIdentifier
    correlation_id: NonEmpty
    source_symbol: NonEmpty
    mapped_canonical_symbol: NonEmpty | None
    event_time_utc: NanosecondTimestamp
    provider_time_utc: NanosecondTimestamp
    received_time_utc: NanosecondTimestamp
    available_time_utc: NanosecondTimestamp
    sequence_number: NonNegativeInteger
    source_watermark: NonNegativeInteger
    revision: int = Field(strict=True, ge=0)
    correction: bool = Field(strict=True)
    supersedes_event_id: VersionedIdentifier | None = None
    bid: ExactDecimal | None = None
    ask: ExactDecimal | None = None
    bid_size: ExactDecimal | None = None
    ask_size: ExactDecimal | None = None
    evidence_refs: tuple[NonEmpty, ...] = ()


class ReferenceQuote(CeresBaseModel):
    source: NonEmpty
    canonical_symbol: NonEmpty
    event_time_utc: NanosecondTimestamp
    mid_price: ExactDecimal
    evidence_refs: tuple[NonEmpty, ...] = ()


class FeedDependencySignal(CeresBaseModel):
    dependency_id: VersionedIdentifier
    source: NonEmpty
    canonical_symbol: NonEmpty
    source_time_utc: NanosecondTimestamp
    evaluation_time_utc: NanosecondTimestamp
    connection_state: Literal["connected", "disconnected", "unknown"]
    last_heartbeat_time_utc: NanosecondTimestamp | None = None
    source_watermark: NonNegativeInteger | None = None
    expected_watermark: NonNegativeInteger | None = None
    observations: tuple[FeedObservation, ...] = ()
    expected_source_symbols: tuple[NonEmpty, ...] = ()
    expected_contract_symbols: tuple[NonEmpty, ...] = ()
    reference_quotes: tuple[ReferenceQuote, ...] = ()
    symbol_map_failure: NonEmpty | None = None
    evidence_refs: tuple[NonEmpty, ...] = ()


class EntitlementDependencySignal(CeresBaseModel):
    dependency_id: VersionedIdentifier
    source: NonEmpty
    source_time_utc: NanosecondTimestamp
    evaluation_time_utc: NanosecondTimestamp
    registry: EntitlementRegistry
    evidence_refs: tuple[NonEmpty, ...] = ()


class SessionDependencySignal(CeresBaseModel):
    dependency_id: VersionedIdentifier
    source: NonEmpty
    canonical_symbol: NonEmpty
    source_time_utc: NanosecondTimestamp
    evaluation_time_utc: NanosecondTimestamp
    session_state: Literal["open", "closed", "halted", "unknown", "error"]
    session_kind: NonEmpty | None = None
    detail_reason: ReasonCode | None = None
    source_watermark: NonNegativeInteger | None
    evidence_refs: tuple[NonEmpty, ...] = ()


class StorageDependencySignal(CeresBaseModel):
    dependency_id: VersionedIdentifier
    source: NonEmpty
    source_time_utc: NanosecondTimestamp
    evaluation_time_utc: NanosecondTimestamp
    recovery: RecoveryReport
    disk_accessible: bool | None = Field(default=None, strict=True)
    disk_writable: bool | None = Field(default=None, strict=True)
    disk_free_bytes: int | None = Field(
        default=None,
        strict=True,
        ge=0,
        le=2**63 - 1,
    )
    queue_operational: bool | None = Field(default=None, strict=True)
    queue_depth: int | None = Field(
        default=None,
        strict=True,
        ge=0,
        le=MAX_QUEUE_DEPTH,
    )
    source_watermark: NonNegativeInteger
    expected_watermark: NonNegativeInteger
    evidence_refs: tuple[NonEmpty, ...] = ()


class RecoveryEvidence(CeresBaseModel):
    dependency_id: VersionedIdentifier
    reconnect_time_utc: NanosecondTimestamp | None = None
    reconnect_evidence_refs: tuple[NonEmpty, ...] = ()
    baseline_kind: (
        Literal[
            "verified-backfill",
            "explicit-owner-baseline",
            "explicit-system-baseline",
        ]
        | None
    ) = None
    baseline_verified: bool = Field(default=False, strict=True)
    baseline_evidence_refs: tuple[NonEmpty, ...] = ()
    reconciliation_complete: bool = Field(default=False, strict=True)
    reconciliation_evidence_refs: tuple[NonEmpty, ...] = ()
    reconciliation_fingerprint: Sha256Checksum | None = None
    observed_watermark: NonNegativeInteger | None = None
    expected_watermark: NonNegativeInteger | None = None
    watermark_evidence_refs: tuple[NonEmpty, ...] = ()
    watermark_fingerprint: Sha256Checksum | None = None


class DependencyHealth(CeresBaseModel):
    dependency_id: VersionedIdentifier
    kind: DependencyKind
    source: NonEmpty
    status: SentinelStatus
    effective_status: Literal["GREEN", "AMBER", "RED"]
    action: Literal["ALLOW", "LIMIT", "SUPPRESS"]
    suppress_new_advice: bool = Field(strict=True)
    certainty_multiplier: ExactDecimal
    dependency_fingerprint: Sha256Checksum
    source_time_utc: NanosecondTimestamp
    evaluation_time_utc: NanosecondTimestamp
    source_watermarks: dict[str, NonNegativeInteger]
    reason_codes: tuple[SentinelReason, ...]
    limitations: tuple[NonEmpty, ...]
    evidence_refs: tuple[NonEmpty, ...]


class SentinelTransition(CeresBaseModel):
    dependency_id: VersionedIdentifier
    source: NonEmpty
    from_status: SentinelStatus
    to_status: SentinelStatus
    from_dependency_fingerprint: Sha256Checksum | None = None
    to_dependency_fingerprint: Sha256Checksum
    transition_time_utc: NanosecondTimestamp
    source_time_utc: NanosecondTimestamp
    evaluation_time_utc: NanosecondTimestamp
    source_watermarks: dict[str, NonNegativeInteger]
    reason_codes: tuple[ReasonCode, ...]
    evidence_refs: tuple[NonEmpty, ...]


class SuppressionDecision(CeresBaseModel):
    decision_id: VersionedIdentifier
    dependency_id: VersionedIdentifier
    source: NonEmpty
    affected_scope: Literal["new-advice"] = "new-advice"
    suppressed: Literal[True] = True
    reason_codes: tuple[ReasonCode, ...]
    source_time_utc: NanosecondTimestamp
    evaluation_time_utc: NanosecondTimestamp
    source_watermarks: dict[str, NonNegativeInteger]
    evidence_refs: tuple[NonEmpty, ...]


class SentinelGate(CeresBaseModel):
    status: SentinelStatus
    effective_status: Literal["GREEN", "AMBER", "RED"]
    analysis_permitted: bool = Field(strict=True)
    new_advice_suppressed: bool = Field(strict=True)
    certainty_multiplier: ExactDecimal
    limitation_codes: tuple[ReasonCode, ...]
    evidence_refs: tuple[NonEmpty, ...]


class SentinelEvaluationRequest(CeresBaseModel):
    evaluation_id: VersionedIdentifier
    correlation_id: NonEmpty
    code_version: CodeVersion
    evaluation_time_utc: NanosecondTimestamp
    configuration: SentinelConfiguration
    feed_signals: tuple[FeedDependencySignal, ...] = ()
    entitlement_signals: tuple[EntitlementDependencySignal, ...] = ()
    session_signals: tuple[SessionDependencySignal, ...] = ()
    storage_signals: tuple[StorageDependencySignal, ...] = ()
    previous_health: tuple[DependencyHealth, ...] = ()
    recovery_evidence: tuple[RecoveryEvidence, ...] = ()

    @model_validator(mode="after")
    def validate_unique_signals(self) -> SentinelEvaluationRequest:
        signal_groups = (
            self.feed_signals,
            self.entitlement_signals,
            self.session_signals,
            self.storage_signals,
        )
        all_ids = [signal.dependency_id for group in signal_groups for signal in group]
        if len(all_ids) != len(set(all_ids)):
            raise ValueError("dependency signals must have unique IDs")
        prior_ids = [health.dependency_id for health in self.previous_health]
        if len(prior_ids) != len(set(prior_ids)):
            raise ValueError("previous health records must have unique IDs")
        recovery_ids = [item.dependency_id for item in self.recovery_evidence]
        if len(recovery_ids) != len(set(recovery_ids)):
            raise ValueError("recovery evidence records must have unique IDs")
        return self


class SentinelEvaluation(CeresBaseModel):
    evaluation_id: VersionedIdentifier
    correlation_id: NonEmpty
    code_version: CodeVersion
    evaluation_time_utc: NanosecondTimestamp
    dependency_health: tuple[DependencyHealth, ...]
    gate: SentinelGate
    transitions: tuple[SentinelTransition, ...]
    suppression_decisions: tuple[SuppressionDecision, ...]


SENTINEL_MODELS = (
    SentinelReason,
    DependencyRequirement,
    SentinelThresholds,
    SentinelConfiguration,
    FeedObservation,
    ReferenceQuote,
    FeedDependencySignal,
    EntitlementDependencySignal,
    SessionDependencySignal,
    StorageDependencySignal,
    RecoveryEvidence,
    DependencyHealth,
    SentinelTransition,
    SuppressionDecision,
    SentinelGate,
    SentinelEvaluationRequest,
    SentinelEvaluation,
)

"""Provider entitlement, capability, and timestamp governance contracts."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import (
    BaseModel,
    Field,
    StringConstraints,
    WithJsonSchema,
    model_validator,
)
from yaml.constructor import ConstructorError
from yaml.nodes import MappingNode

from .contracts import (
    CeresBaseModel,
    EntitlementPolicy,
    NanosecondTimestamp,
    VersionedIdentifier,
    absolute_end_json_schema,
)

EntitlementRight = Literal["allowed", "denied", "unknown"]
VerificationStatus = Literal[
    "verified",
    "owner-confirmed",
    "proposal",
    "todo-verify",
]
APPROVED_VERIFICATION_STATUSES = {"verified", "owner-confirmed"}
StrippedNonEmpty = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1),
    Field(strict=True),
]
SourceSlug = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1),
    Field(
        strict=True,
        pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*\z",
    ),
    WithJsonSchema(
        {
            "type": "string",
            "minLength": 1,
            "pattern": r"^[a-z0-9]+(?:-[a-z0-9]+)*(?![\s\S])",
        }
    ),
]


class ProviderEntitlement(CeresBaseModel):
    entitlement_policy: EntitlementPolicy
    source: SourceSlug
    tier: StrippedNonEmpty | None = None
    data_classification: Literal[
        "raw-provider",
        "raw-opra",
        "normalized",
        "derived",
        "reference",
    ]
    delivery_mode: Literal[
        "live",
        "delayed",
        "historical",
        "offline",
        "unknown",
        "mixed",
    ]
    delay_seconds: int = Field(strict=True, ge=0)
    trading: Literal["forbidden"] = "forbidden"
    storage_right: EntitlementRight
    display_right: EntitlementRight
    retention_right: EntitlementRight
    redistribution_right: EntitlementRight
    provider_payload_right: EntitlementRight
    retention_days: int | None = Field(default=None, strict=True, ge=1)
    rate_limits: tuple[StrippedNonEmpty, ...]
    live_history_schema_consistent: Literal["yes", "no", "unknown"]
    verification_status: VerificationStatus
    evidence_refs: tuple[StrippedNonEmpty, ...]
    reviewed_at_utc: NanosecondTimestamp
    expires_at_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_entitlement(self) -> ProviderEntitlement:
        if self.expires_at_utc <= self.reviewed_at_utc:
            raise ValueError("expires_at_utc must follow reviewed_at_utc")
        if self.delivery_mode in {"live", "offline"} and self.delay_seconds != 0:
            raise ValueError("live and offline entitlements cannot declare a delay")
        if self.delivery_mode == "delayed" and self.delay_seconds == 0:
            raise ValueError("delayed entitlements require a positive delay")
        if self.delivery_mode == "mixed" and self.delay_seconds != 0:
            raise ValueError("mixed entitlements cannot declare a single delay")
        if self.retention_right == "allowed":
            if self.retention_days is None:
                raise ValueError("allowed retention requires retention_days")
            if self.storage_right != "allowed":
                raise ValueError("retention requires allowed storage")
        elif self.retention_days is not None:
            raise ValueError("retention_days requires allowed retention")
        if self.provider_payload_right == "allowed" and self.storage_right != "allowed":
            raise ValueError("provider payload retention requires allowed storage")
        if self.data_classification.startswith("raw-"):
            if self.redistribution_right != "denied":
                raise ValueError("raw data redistribution must be denied")
        if "opra" in self.source and self.data_classification != "raw-opra":
            raise ValueError("OPRA sources must use raw-opra classification")
        if (
            self.data_classification == "raw-opra"
            and self.provider_payload_right == "allowed"
            and self.verification_status != "verified"
        ):
            raise ValueError("raw OPRA payload retention requires verification")
        if (self.source == "databento" or self.source.startswith("databento-")) and (
            self.storage_right == "allowed" or self.display_right == "allowed"
        ):
            raise ValueError("Databento is inactive at the TODO $0 baseline")
        if self.verification_status == "verified" and not self.evidence_refs:
            raise ValueError("verified entitlements require evidence references")
        return self

    def _allows(self, right: EntitlementRight, as_of_utc: int) -> bool:
        return (
            right == "allowed"
            and self.verification_status in APPROVED_VERIFICATION_STATUSES
            and self.reviewed_at_utc <= as_of_utc < self.expires_at_utc
        )

    def allows_storage(self, as_of_utc: int) -> bool:
        """Return whether this entitlement currently permits storage."""
        return self._allows(self.storage_right, as_of_utc)

    def allows_display(self, as_of_utc: int) -> bool:
        """Return whether this entitlement currently permits display."""
        return self._allows(self.display_right, as_of_utc)


class EntitlementRegistry(CeresBaseModel):
    records: tuple[ProviderEntitlement, ...]

    @model_validator(mode="after")
    def validate_registry(self) -> EntitlementRegistry:
        policies = [record.entitlement_policy for record in self.records]
        if len(policies) != len(set(policies)):
            raise ValueError("entitlement policies must be unique")
        sources = [record.source for record in self.records]
        if len(sources) != len(set(sources)):
            raise ValueError("entitlement sources must be unique")
        return self


CapabilityDimension = Literal[
    "live-index-nbbo",
    "live-option-nbbo",
    "rth-coverage",
    "gth-coverage",
    "timestamp-semantics",
    "chain-completeness",
    "trade-and-size",
    "expiration-reference",
    "history-depth",
    "local-latency",
    "quotas",
    "license-and-redistribution",
    "monthly-cost",
    "one-time-cost",
]
CAPABILITY_DIMENSIONS: tuple[CapabilityDimension, ...] = (
    "live-index-nbbo",
    "live-option-nbbo",
    "rth-coverage",
    "gth-coverage",
    "timestamp-semantics",
    "chain-completeness",
    "trade-and-size",
    "expiration-reference",
    "history-depth",
    "local-latency",
    "quotas",
    "license-and-redistribution",
    "monthly-cost",
    "one-time-cost",
)
REGISTERED_SOURCES: frozenset[str] = frozenset(
    {
        "moomoo",
        "ibkr",
        "thetadata",
        "fred",
        "databento",
        "unusual-whales",
        "benzinga",
    }
)
SourceRole = Literal[
    "primary-live",
    "read-only-backup",
    "historical-eod",
    "reference-eod",
    "disabled",
    "planned",
    "human-use-only",
]
ACTIVE_SOURCE_ROLES = frozenset(
    {
        "primary-live",
        "read-only-backup",
        "historical-eod",
        "reference-eod",
    }
)
INACTIVE_SOURCE_ROLES = frozenset({"disabled", "planned", "human-use-only"})
EOD_SOURCE_ROLES = frozenset({"historical-eod", "reference-eod"})
DELAYED_FEED_ROLES = frozenset({"read-only-backup", "historical-eod", "reference-eod"})
LIVE_CAPABILITY_DIMENSIONS = frozenset({"live-index-nbbo", "live-option-nbbo"})
INDEX_FEED_INSTRUMENTS = frozenset({"spx", "vix"})
OPTION_FEED_INSTRUMENTS = frozenset({"spxw"})
DELAYED_FEED_FRESHNESS = frozenset({"delayed", "end-of-day"})
DELAY_WARNING_DELIVERY_MODES = frozenset({"delayed", "mixed"})
DECLARED_DELAY_MAPPINGS = frozenset(
    {
        "receipt-minus-declared-delay",
        "session-date-plus-declared-delay",
        "next-business-day-0800-et",
        "next-session",
    }
)
HistoryStart = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=10, max_length=10),
    Field(strict=True, pattern=r"^\d{4}-\d{2}-\d{2}\z"),
    absolute_end_json_schema(r"^\d{4}-\d{2}-\d{2}\z"),
]


class CapabilityAssessment(CeresBaseModel):
    dimension: CapabilityDimension
    result: Literal["supported", "unsupported", "unknown", "not-applicable"]
    observed_value: StrippedNonEmpty | None = None
    notes: StrippedNonEmpty
    verification_status: VerificationStatus
    evidence_refs: tuple[StrippedNonEmpty, ...]
    instruments: tuple[SourceSlug, ...] = ()

    @model_validator(mode="after")
    def validate_assessment(self) -> CapabilityAssessment:
        if self.result == "supported" and not self.observed_value:
            raise ValueError("supported capabilities require an observed value")
        if self.verification_status == "verified" and not self.evidence_refs:
            raise ValueError("verified capabilities require evidence references")
        if len(self.instruments) != len(set(self.instruments)):
            raise ValueError("instrument names must be unique")
        if self.instruments and self.dimension not in LIVE_CAPABILITY_DIMENSIONS:
            raise ValueError("instrument names belong only on live dimensions")
        return self


class InstrumentDelay(CeresBaseModel):
    instrument: SourceSlug
    freshness: Literal["live", "delayed", "end-of-day", "unavailable"]
    delay_seconds: int = Field(strict=True, ge=0)
    notes: StrippedNonEmpty

    @model_validator(mode="after")
    def validate_delay(self) -> InstrumentDelay:
        if self.freshness == "live" and self.delay_seconds != 0:
            raise ValueError("live instruments cannot declare a delay")
        if self.freshness == "delayed" and self.delay_seconds <= 0:
            raise ValueError("delayed instruments require a positive delay")
        if self.freshness == "end-of-day" and self.delay_seconds <= 0:
            raise ValueError("end-of-day instruments require a positive delay")
        if self.freshness == "unavailable" and self.delay_seconds != 0:
            raise ValueError("unavailable instruments cannot declare a delay")
        return self


class SourceCapabilityRow(CeresBaseModel):
    source: SourceSlug
    entitlement_policy: EntitlementPolicy
    assessments: tuple[CapabilityAssessment, ...]
    evaluated_at_utc: NanosecondTimestamp
    expires_at_utc: NanosecondTimestamp
    role: SourceRole | None = None
    enabled: bool | None = Field(default=None, strict=True)
    intraday: bool | None = Field(default=None, strict=True)
    chain_list: bool | None = Field(default=None, strict=True)
    snapshot_ladder: bool | None = Field(default=None, strict=True)
    builds_own_contract_codes: bool | None = Field(default=None, strict=True)
    option_ladder_call: Literal["snapshot", "quote", "not-applicable"] | None = None
    vendor_greeks: Literal["informational-only", "not-stated"] | None = None
    authoritative_greeks: Literal["repository-quant-only"] = "repository-quant-only"
    paid_endpoints: Literal["refused", "not-applicable"] | None = None
    ingestion: Literal["owner-api", "human-only", "not-wired"] | None = None
    history_start: HistoryStart | None = None
    feeds: tuple[InstrumentDelay, ...] = ()

    @model_validator(mode="after")
    def validate_row(self) -> SourceCapabilityRow:
        if self.expires_at_utc <= self.evaluated_at_utc:
            raise ValueError("expires_at_utc must follow evaluated_at_utc")
        dimensions = [assessment.dimension for assessment in self.assessments]
        if len(dimensions) != len(set(dimensions)):
            raise ValueError("capability dimensions must be unique")
        if set(dimensions) != set(CAPABILITY_DIMENSIONS):
            raise ValueError("capability row must cover every required dimension")
        instruments = [feed.instrument for feed in self.feeds]
        if len(instruments) != len(set(instruments)):
            raise ValueError("instrument feeds must be unique")
        if self._uses_registry_fields():
            self._validate_registry_fields()
        return self

    def _uses_registry_fields(self) -> bool:
        return bool(self.feeds) or any(
            value is not None
            for value in (
                self.role,
                self.enabled,
                self.intraday,
                self.chain_list,
                self.snapshot_ladder,
                self.builds_own_contract_codes,
                self.option_ladder_call,
                self.vendor_greeks,
                self.paid_endpoints,
                self.ingestion,
                self.history_start,
            )
        )

    def _validate_registry_fields(self) -> None:
        if (
            self.role is None
            or self.enabled is None
            or self.intraday is None
            or self.ingestion is None
        ):
            raise ValueError("missing field")
        if self.enabled and not self.feeds:
            raise ValueError("missing field")
        ladder_fields = (
            self.chain_list,
            self.snapshot_ladder,
            self.builds_own_contract_codes,
            self.option_ladder_call,
        )
        if any(value is not None for value in ladder_fields) and any(
            value is None for value in ladder_fields
        ):
            raise ValueError("missing field")
        if self.role in INACTIVE_SOURCE_ROLES and self.enabled:
            raise ValueError("inactive source cannot be enabled")
        if self.role in ACTIVE_SOURCE_ROLES and not self.enabled:
            raise ValueError("active source must be enabled")
        if self.ingestion == "human-only" and (
            self.enabled or self.role != "human-use-only"
        ):
            raise ValueError("human-only ingestion cannot be enabled")
        if self.role == "human-use-only" and self.ingestion != "human-only":
            raise ValueError("human-use-only source cannot be ingested")
        live_claim = (self.role in EOD_SOURCE_ROLES) or (self.intraday is False)
        supported_live = any(
            assessment.dimension in LIVE_CAPABILITY_DIMENSIONS
            and assessment.result == "supported"
            for assessment in self.assessments
        )
        live_feed = any(feed.freshness == "live" for feed in self.feeds)
        if live_claim and (supported_live or live_feed):
            raise ValueError("live claim on a delayed/EOD source")

        def require_named_live_feeds(dimension: str, allowed: frozenset[str]) -> None:
            assessment = next(
                item for item in self.assessments if item.dimension == dimension
            )
            if assessment.result != "supported":
                return
            if not assessment.instruments:
                raise ValueError("supported live capability must name its instrument")
            for instrument in assessment.instruments:
                own_feed = next(
                    (feed for feed in self.feeds if feed.instrument == instrument),
                    None,
                )
                if (
                    instrument not in allowed
                    or own_feed is None
                    or own_feed.freshness != "live"
                ):
                    raise ValueError(
                        "supported live capability requires that "
                        "instrument's real-time feed"
                    )

        require_named_live_feeds("live-index-nbbo", INDEX_FEED_INSTRUMENTS)
        require_named_live_feeds("live-option-nbbo", OPTION_FEED_INSTRUMENTS)
        if self.snapshot_ladder and self.option_ladder_call != "snapshot":
            raise ValueError("snapshot ladder requires the snapshot call")
        if (
            self.snapshot_ladder
            and self.chain_list is False
            and not self.builds_own_contract_codes
        ):
            raise ValueError(
                "snapshot ladder without chain list requires built contract codes"
            )


class SourceCapabilityMatrix(CeresBaseModel):
    rows: tuple[SourceCapabilityRow, ...]

    @model_validator(mode="after")
    def validate_matrix(self) -> SourceCapabilityMatrix:
        sources = [row.source for row in self.rows]
        if len(sources) != len(set(sources)):
            raise ValueError("source capability rows must have unique sources")
        return self


TimestampCanonicalField = Literal[
    "event_time_utc",
    "provider_time_utc",
    "received_time_utc",
    "available_time_utc",
]
TimestampPrecision = Literal[
    "nanosecond",
    "microsecond",
    "millisecond",
    "second",
    "date-only",
    "unknown",
]
TimestampMappingKind = Literal[
    "source-field",
    "system-receipt",
    "release-calendar",
    "next-business-day-0800-et",
    "receipt-minus-declared-delay",
    "session-date",
    "session-date-plus-declared-delay",
    "next-session",
    "unavailable",
]


class TimestampMapping(CeresBaseModel):
    canonical_field: TimestampCanonicalField
    mapping_kind: TimestampMappingKind
    source_field: StrippedNonEmpty | None = None
    meaning: StrippedNonEmpty
    precision: TimestampPrecision
    timezone: Literal["UTC", "America/New_York", "unknown"]

    @model_validator(mode="after")
    def validate_mapping(self) -> TimestampMapping:
        if self.mapping_kind == "source-field" and not self.source_field:
            raise ValueError("source-field mappings require source_field")
        if self.mapping_kind != "source-field" and self.source_field is not None:
            raise ValueError("non-source mappings cannot declare source_field")
        if self.mapping_kind == "receipt-minus-declared-delay" and (
            self.precision != "second" or self.timezone != "UTC"
        ):
            raise ValueError(
                "receipt-minus-declared-delay requires UTC second precision"
            )
        if self.mapping_kind == "session-date" and self.precision != "date-only":
            raise ValueError("session-date requires date-only precision")
        if self.mapping_kind == "session-date-plus-declared-delay" and (
            self.precision != "second" or self.timezone != "UTC"
        ):
            raise ValueError(
                "session-date-plus-declared-delay requires UTC second precision"
            )
        if self.mapping_kind in {
            "receipt-minus-declared-delay",
            "session-date-plus-declared-delay",
        }:
            if self.canonical_field == "received_time_utc":
                raise ValueError("a delay shift cannot move received_time")
            if self.mapping_kind == "receipt-minus-declared-delay":
                if self.canonical_field == "available_time_utc":
                    raise ValueError(
                        "an availability delay shift must add the declared delay"
                    )
            elif self.canonical_field != "available_time_utc":
                raise ValueError(
                    "a delay shift belongs on available_time and must add "
                    "the declared delay"
                )
        if self.mapping_kind == "next-session" and (
            self.precision != "second" or self.timezone != "America/New_York"
        ):
            raise ValueError(
                "next-session availability is the America/New_York session, "
                "not midnight UTC"
            )
        if self.mapping_kind == "next-business-day-0800-et":
            if self.timezone != "America/New_York":
                raise ValueError("next-business-day-0800-et requires America/New_York")
            if self.precision not in {"second", "date-only"}:
                raise ValueError(
                    "next-business-day-0800-et requires second or date-only precision"
                )
        if (
            self.canonical_field == "available_time_utc"
            and self.precision == "date-only"
            and self.mapping_kind
            not in {
                "release-calendar",
                "next-business-day-0800-et",
            }
        ):
            raise ValueError(
                "date-only precision requires a calendar availability mapping"
            )
        if self.mapping_kind != "unavailable" and (
            self.precision == "unknown" or self.timezone == "unknown"
        ):
            raise ValueError("known timestamp mappings cannot contain unknown metadata")
        return self


class ProviderTimestampContract(CeresBaseModel):
    contract_id: VersionedIdentifier
    source: SourceSlug
    record_type: StrippedNonEmpty
    availability_rule: Literal["next-session", "next-business-day-0800-et"] | None = (
        None
    )
    mappings: tuple[TimestampMapping, ...]
    strict_replay_eligible: bool = Field(strict=True)
    availability_delay_seconds: int = Field(default=0, strict=True, ge=0)
    unknown_intraday_availability: Literal["exclude-from-strict-replay"]
    verification_status: VerificationStatus
    evidence_refs: tuple[StrippedNonEmpty, ...]
    reviewed_at_utc: NanosecondTimestamp
    expires_at_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_contract(self) -> ProviderTimestampContract:
        if self.expires_at_utc <= self.reviewed_at_utc:
            raise ValueError("expires_at_utc must follow reviewed_at_utc")
        fields = [mapping.canonical_field for mapping in self.mappings]
        if len(fields) != len(set(fields)):
            raise ValueError("timestamp canonical fields must be unique")
        required_fields = {
            "event_time_utc",
            "provider_time_utc",
            "received_time_utc",
            "available_time_utc",
        }
        if set(fields) != required_fields:
            raise ValueError("timestamp contract must map every canonical timestamp")
        mappings_by_field = {
            mapping.canonical_field: mapping for mapping in self.mappings
        }
        available_mapping = mappings_by_field["available_time_utc"]
        event_mapping = mappings_by_field["event_time_utc"]
        if (
            self.strict_replay_eligible
            and self.verification_status not in APPROVED_VERIFICATION_STATUSES
        ):
            raise ValueError(
                "strict replay requires verified or owner-confirmed status"
            )
        if self.strict_replay_eligible and any(
            mapping.mapping_kind == "unavailable" for mapping in self.mappings
        ):
            raise ValueError(
                "strict replay cannot contain unavailable timestamp mappings"
            )
        if (
            self.strict_replay_eligible
            and available_mapping.mapping_kind == "source-field"
            and event_mapping.mapping_kind == "source-field"
            and available_mapping.source_field == event_mapping.source_field
        ):
            raise ValueError(
                "strict replay availability cannot reuse the event source field"
            )
        if (
            (
                self.source in {"fred", "alfred"}
                or self.source.startswith(("fred-", "alfred-"))
            )
            and self.verification_status != "owner-confirmed"
            and available_mapping.mapping_kind != "next-business-day-0800-et"
        ):
            raise ValueError(
                "FRED/ALFRED availability requires next-business-day-0800-et"
            )
        if (
            self.source == "databento" or self.source.startswith("databento-")
        ) and self.strict_replay_eligible:
            raise ValueError("Databento is inactive at the TODO $0 baseline")
        if (
            available_mapping.precision == "date-only"
            and available_mapping.mapping_kind
            not in {"release-calendar", "next-business-day-0800-et"}
        ):
            raise ValueError(
                "date-only availability requires a calendar availability mapping"
            )
        if self.verification_status == "verified" and not self.evidence_refs:
            raise ValueError("verified timestamp contracts require evidence references")
        declared_delay = any(
            mapping.mapping_kind
            in {
                "receipt-minus-declared-delay",
                "session-date-plus-declared-delay",
                "next-session",
            }
            for mapping in self.mappings
        )
        if declared_delay and self.availability_delay_seconds <= 0:
            raise ValueError("declared delay mappings require a positive delay")
        if (
            available_mapping.mapping_kind == "session-date-plus-declared-delay"
            and not (
                event_mapping.mapping_kind == "session-date"
                and (
                    self.availability_rule is not None
                    or self.availability_delay_seconds >= 86400
                )
            )
        ):
            raise ValueError(
                "session-date-plus-declared-delay on available_time requires "
                "a session-dated event and a declared availability rule or "
                "a one-day delay"
            )
        if self.availability_rule is None and self.availability_delay_seconds >= 86400:
            raise ValueError("EOD and next-day sources require an availability rule")
        if (
            self.availability_rule == "next-business-day-0800-et"
            and available_mapping.mapping_kind != "next-business-day-0800-et"
        ):
            raise ValueError(
                "declared next-business-day rule cannot use next-session availability"
            )
        if self.availability_rule == "next-session":
            if (
                available_mapping.mapping_kind != "next-session"
                or self.availability_delay_seconds < 86400
            ):
                raise ValueError(
                    "declared next-session rule requires next-session "
                    "availability, not midnight UTC"
                )
        elif available_mapping.mapping_kind == "next-session":
            raise ValueError(
                "next-session availability requires the declared next-session rule"
            )
        if (
            self.source in {"fred", "alfred"}
            or self.source.startswith(("fred-", "alfred-"))
        ) and (
            available_mapping.mapping_kind == "next-session"
            or self.availability_rule == "next-session"
        ):
            raise ValueError(
                "FRED/ALFRED availability requires next-business-day-0800-et"
            )
        if (
            self.strict_replay_eligible
            and self.availability_delay_seconds > 0
            and not any(
                mapping.mapping_kind in DECLARED_DELAY_MAPPINGS
                for mapping in self.mappings
            )
        ):
            raise ValueError("strict replay must apply the declared delay")
        return self

    def is_strict_replay_eligible(self, as_of_utc: int) -> bool:
        """Return whether this contract currently permits strict replay."""
        return (
            self.strict_replay_eligible
            and self.verification_status in APPROVED_VERIFICATION_STATUSES
            and self.reviewed_at_utc <= as_of_utc < self.expires_at_utc
        )


class TimestampContractRegistry(CeresBaseModel):
    contracts: tuple[ProviderTimestampContract, ...]

    @model_validator(mode="after")
    def validate_registry(self) -> TimestampContractRegistry:
        identifiers = [contract.contract_id for contract in self.contracts]
        if len(identifiers) != len(set(identifiers)):
            raise ValueError("timestamp contract IDs must be unique")
        source_records = [
            (contract.source, contract.record_type) for contract in self.contracts
        ]
        if len(source_records) != len(set(source_records)):
            raise ValueError("timestamp source/record contracts must be unique")
        return self


class StrictSafeLoader(yaml.SafeLoader):
    """Safe YAML loader that rejects duplicate mapping keys."""


def _construct_unique_mapping(
    loader: StrictSafeLoader,
    node: MappingNode,
    deep: bool = False,
) -> dict[object, object]:
    mapping: dict[object, object] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in mapping:
            raise ConstructorError(
                "while constructing a mapping",
                node.start_mark,
                f"found duplicate key {key!r}",
                key_node.start_mark,
            )
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


StrictSafeLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_unique_mapping,
)


def load_yaml_model[ModelT: BaseModel](path: Path, model: type[ModelT]) -> ModelT:
    """Load and strictly validate a YAML governance document."""
    text = path.read_text(encoding="utf-8")
    if not text.strip():
        raise ValueError("governance YAML cannot be empty")
    payload = yaml.load(text, Loader=StrictSafeLoader)
    if payload is None:
        raise ValueError("governance YAML cannot contain only comments")
    return model.model_validate(payload)


def validate_governance_bundle(
    entitlements: EntitlementRegistry,
    capabilities: SourceCapabilityMatrix,
    timestamps: TimestampContractRegistry,
) -> None:
    """Validate cross-document source and entitlement references."""
    entitlement_by_source = {record.source: record for record in entitlements.records}
    entitlement_by_policy = {
        record.entitlement_policy: record for record in entitlements.records
    }
    for row in capabilities.rows:
        entitlement = entitlement_by_policy.get(row.entitlement_policy)
        if entitlement is None:
            raise ValueError(
                f"capability entitlement {row.entitlement_policy!r} is missing"
            )
        if entitlement.source != row.source:
            raise ValueError(
                f"capability source {row.source!r} does not match entitlement"
            )
    for contract in timestamps.contracts:
        if contract.source not in entitlement_by_source:
            raise ValueError(f"timestamp source {contract.source!r} has no entitlement")


def _record_matches_instrument(record_type: str, instrument: str) -> bool:
    return record_type == instrument or record_type.startswith(f"{instrument}-")


def _contracts_for_feed(
    feed: InstrumentDelay,
    contracts: tuple[ProviderTimestampContract, ...] | list[ProviderTimestampContract],
) -> list[ProviderTimestampContract]:
    return [
        contract
        for contract in contracts
        if _record_matches_instrument(contract.record_type, feed.instrument)
    ]


def _feeds_for_contract(
    contract: ProviderTimestampContract,
    feeds: tuple[InstrumentDelay, ...],
) -> list[InstrumentDelay]:
    return [
        feed
        for feed in feeds
        if _record_matches_instrument(contract.record_type, feed.instrument)
    ]


def require_registered_source(
    source: str,
    capabilities: SourceCapabilityMatrix,
) -> SourceCapabilityRow:
    """Return the enabled registry row for a source, or fail closed."""
    if source not in REGISTERED_SOURCES:
        raise ValueError(f"unknown source {source!r}")
    matches = [row for row in capabilities.rows if row.source == source]
    if len(matches) != 1:
        raise ValueError(f"unknown source {source!r}")
    row = matches[0]
    if row.enabled is not True:
        raise ValueError(f"source {source!r} is not enabled")
    return row


def validate_data_source_registry(
    entitlements: EntitlementRegistry,
    capabilities: SourceCapabilityMatrix,
    timestamps: TimestampContractRegistry,
) -> None:
    """Fail closed unless every registry row is known, complete, and consistent."""
    capability_sources = [row.source for row in capabilities.rows]
    entitlement_sources = [record.source for record in entitlements.records]
    for source in (
        *capability_sources,
        *entitlement_sources,
        *(contract.source for contract in timestamps.contracts),
    ):
        if source not in REGISTERED_SOURCES:
            raise ValueError(f"unknown source {source!r}")
    if (
        set(capability_sources) != REGISTERED_SOURCES
        or set(entitlement_sources) != REGISTERED_SOURCES
    ):
        raise ValueError("registry must list every registered source")
    validate_governance_bundle(entitlements, capabilities, timestamps)
    contracts_by_source: dict[str, list[ProviderTimestampContract]] = {}
    for contract in timestamps.contracts:
        contracts_by_source.setdefault(contract.source, []).append(contract)
    entitlements_by_source = {record.source: record for record in entitlements.records}
    for row in capabilities.rows:
        if row.role is None or row.enabled is None:
            raise ValueError("missing field")
        if row.enabled and not row.feeds:
            raise ValueError("missing field")
        entitlement = entitlements_by_source[row.source]
        if (row.role in EOD_SOURCE_ROLES or row.intraday is False) and (
            entitlement.delivery_mode == "live"
        ):
            raise ValueError("live claim on a delayed/EOD source")
        if any(feed.freshness in DELAYED_FEED_FRESHNESS for feed in row.feeds) and (
            entitlement.delivery_mode not in DELAY_WARNING_DELIVERY_MODES
        ):
            raise ValueError("delayed feeds require delayed or mixed delivery")
        source_contracts = contracts_by_source.get(row.source, [])
        if row.role in EOD_SOURCE_ROLES and any(
            contract.availability_rule is None for contract in source_contracts
        ):
            raise ValueError("EOD and next-day sources require an availability rule")
        if row.enabled and not source_contracts:
            raise ValueError(f"enabled source {row.source!r} has no timestamp contract")
        if not row.enabled and any(
            contract.strict_replay_eligible for contract in source_contracts
        ):
            raise ValueError("inactive source cannot enable strict replay")
        if row.role == "read-only-backup" and any(
            not contract.strict_replay_eligible for contract in source_contracts
        ):
            raise ValueError(
                "read-only backup timestamp contracts must be strict-replay eligible"
            )
        for feed in row.feeds:
            matches = _contracts_for_feed(feed, source_contracts)
            if len(matches) != 1:
                raise ValueError(
                    f"timestamp contract for {feed.instrument!r} is missing"
                )
            contract = matches[0]
            if contract.availability_delay_seconds != feed.delay_seconds:
                raise ValueError(f"timestamp delay does not match {feed.instrument}")
            if feed.freshness == "live" or row.role not in DELAYED_FEED_ROLES:
                continue
            if not contract.strict_replay_eligible:
                raise ValueError("delayed feed must be strict-replay eligible")
            if not any(
                mapping.mapping_kind in DECLARED_DELAY_MAPPINGS
                for mapping in contract.mappings
            ):
                raise ValueError("strict replay must apply the declared delay")
        for contract in source_contracts:
            feed_matches = _feeds_for_contract(contract, row.feeds)
            if len(feed_matches) != 1:
                raise ValueError(
                    f"timestamp contract {contract.record_type!r} has no matching feed"
                )
            if feed_matches[0].delay_seconds != contract.availability_delay_seconds:
                raise ValueError(
                    f"timestamp delay does not match {contract.record_type}"
                )


PROVIDER_GOVERNANCE_MODELS = (
    ProviderEntitlement,
    EntitlementRegistry,
    CapabilityAssessment,
    InstrumentDelay,
    SourceCapabilityRow,
    SourceCapabilityMatrix,
    TimestampMapping,
    ProviderTimestampContract,
    TimestampContractRegistry,
)

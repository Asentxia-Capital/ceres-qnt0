"""Provider entitlement, capability, and timestamp governance contracts."""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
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
        if self.mapping_kind == "session-date" and self.precision != "date-only":
            raise ValueError("session-date requires date-only precision")
        if self.mapping_kind == "receipt-minus-declared-delay":
            if self.precision != "second" or self.timezone != "UTC":
                raise ValueError(
                    "receipt-minus-declared-delay requires UTC second precision"
                )
            if self.canonical_field == "received_time_utc":
                raise ValueError("a delay shift cannot move received_time")
            if self.canonical_field == "available_time_utc":
                raise ValueError(
                    "an availability delay shift must add the declared delay"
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
    report_publication_local: str | None = None
    unknown_intraday_availability: Literal["exclude-from-strict-replay"]
    verification_status: VerificationStatus
    evidence_refs: tuple[StrippedNonEmpty, ...]
    reviewed_at_utc: NanosecondTimestamp
    expires_at_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_contract(self) -> ProviderTimestampContract:
        if self.expires_at_utc <= self.reviewed_at_utc:
            raise ValueError("expires_at_utc must follow reviewed_at_utc")
        if self.report_publication_local is not None:
            _require_hhmm(self.report_publication_local)
        if self.source == "thetadata" and self.report_publication_local is None:
            raise ValueError(
                "thetadata availability requires a report publication time"
            )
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
                "next-session",
            }
            for mapping in self.mappings
        )
        if declared_delay and self.availability_delay_seconds <= 0:
            raise ValueError("declared delay mappings require a positive delay")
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


def _require_hhmm(value: str) -> None:
    hour_text, separator, minute_text = value.partition(":")
    if (
        separator != ":"
        or not hour_text.isdigit()
        or not minute_text.isdigit()
        or len(minute_text) != 2
        or not 1 <= len(hour_text) <= 2
    ):
        raise ValueError("report publication must be HH:MM")
    hour = int(hour_text)
    minute = int(minute_text)
    if hour > 23 or minute > 59:
        raise ValueError("report publication is out of range")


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


# ---------------------------------------------------------------------------
# V2.1 Task 2: purpose-based data authorization (additive, fail-closed).
#
# This extension never grants a right that `config/entitlements.yaml` leaves
# `unknown` or `denied`. Purposes without a v1 right field (local compute,
# research, derived use, model export/training) require an explicit, evidenced
# `PurposeGrant`; without one they are refused. Redistribution and
# model export/training are refused unless explicitly authorized.
# ---------------------------------------------------------------------------

PURPOSE_GOVERNANCE_VERSION = "2.1.0"
PurposeGovernanceVersion = Literal["2.1.0"]

UsePurpose = Literal[
    "local_compute",
    "display",
    "store_retain",
    "research",
    "derived_use",
    "model_export_training",
    "redistribution",
]
PURPOSES: tuple[UsePurpose, ...] = (
    "local_compute",
    "display",
    "store_retain",
    "research",
    "derived_use",
    "model_export_training",
    "redistribution",
)
ArtifactClass = Literal[
    "raw-provider",
    "raw-opra",
    "normalized",
    "derived",
    "reference",
]
ARTIFACT_CLASSES: tuple[ArtifactClass, ...] = (
    "raw-provider",
    "raw-opra",
    "normalized",
    "derived",
    "reference",
)
# Artifact class a purpose operates on by default. `None` means the purpose
# operates on the source's own classification (raw input or reference data).
PURPOSE_ARTIFACT_CLASS: dict[str, str | None] = {
    "local_compute": None,
    "display": None,
    "store_retain": None,
    "research": None,
    "derived_use": "derived",
    "model_export_training": "derived",
    "redistribution": None,
}
_DERIVED_ONLY_PURPOSES = frozenset({"derived_use", "model_export_training"})
_GRANT_ONLY_PURPOSES = frozenset(
    {"local_compute", "research", "derived_use", "model_export_training"}
)
_RAW_ARTIFACT_CLASSES = frozenset({"raw-provider", "raw-opra"})
RequestedFreshness = Literal["live", "delayed", "end-of-day", "historical"]
_REQUESTED_FRESHNESS = frozenset({"live", "delayed", "end-of-day", "historical"})
_INACTIVE_TIERS = frozenset({"disabled", "planned-not-wired", "human-use-only"})
_INACTIVE_SOURCES = frozenset({"databento", "unusual-whales", "benzinga"})
MAX_INT64_NS = 2**63 - 1


class PurposeGrant(BaseModel):
    """Explicit, evidenced authorization of one purpose for one entitlement."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: PurposeGovernanceVersion
    entitlement_policy: EntitlementPolicy
    source: SourceSlug
    purpose: UsePurpose
    artifact_classes: tuple[ArtifactClass, ...] = Field(min_length=1)
    decision: EntitlementRight
    verification_status: VerificationStatus
    evidence_refs: tuple[StrippedNonEmpty, ...] = Field(min_length=1)
    reviewed_at_utc: NanosecondTimestamp
    expires_at_utc: NanosecondTimestamp
    revoked_at_utc: NanosecondTimestamp | None = None

    @model_validator(mode="after")
    def validate_grant(self) -> PurposeGrant:
        if self.expires_at_utc <= self.reviewed_at_utc:
            raise ValueError("expires_at_utc must follow reviewed_at_utc")
        if len(self.artifact_classes) != len(set(self.artifact_classes)):
            raise ValueError("artifact classes must be unique")
        return self


class PurposePolicyExtension(BaseModel):
    """Versioned purpose policy layered on top of v1 entitlements."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: PurposeGovernanceVersion
    grants: tuple[PurposeGrant, ...] = ()
    revoked_entitlement_policies: tuple[EntitlementPolicy, ...] = ()


@dataclass(frozen=True)
class UseDecision:
    """Deterministic authorization decision with a stable reason code."""

    allowed: bool
    reason_code: str
    purpose: str | None
    artifact_class: str | None
    sources: tuple[str, ...] = ()
    blocking_sources: tuple[str, ...] = ()
    schema_version: str = PURPOSE_GOVERNANCE_VERSION

    @property
    def contributing_sources(self) -> tuple[str, ...]:
        return self.sources


def _valid_as_of(value: object) -> bool:
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        and 0 <= value <= MAX_INT64_NS
    )


def _is_inactive(entitlement: ProviderEntitlement) -> bool:
    return (
        entitlement.tier in _INACTIVE_TIERS
        or entitlement.source in _INACTIVE_SOURCES
        or entitlement.source.startswith("databento-")
    )


TRUSTED_CAPABILITY_REGISTRY_PATH = (
    Path(__file__).resolve().parents[2] / "config" / "source-capabilities.yaml"
)


@lru_cache(maxsize=1)
def _load_trusted_capability_snapshot(
    path: str,
) -> SourceCapabilityMatrix | None:
    """Load and validate the on-disk capability registry; None if unusable."""
    try:
        return load_yaml_model(Path(path), SourceCapabilityMatrix)
    except (OSError, ValueError, ValidationError, yaml.YAMLError):
        return None


def _trusted_capability_snapshot() -> SourceCapabilityMatrix | None:
    """Return the trusted capability registry snapshot (cached, fail closed)."""
    return _load_trusted_capability_snapshot(str(TRUSTED_CAPABILITY_REGISTRY_PATH))


def _matrix_feed_is_live(
    matrix: object,
    entitlement: ProviderEntitlement,
    instrument: str,
    as_of_utc: int,
) -> bool:
    """True only if the exact (source, instrument) row is valid and live."""
    if not isinstance(matrix, SourceCapabilityMatrix):
        return False
    matches = [row for row in matrix.rows if row.source == entitlement.source]
    if len(matches) != 1:
        return False
    row = matches[0]
    if row.entitlement_policy != entitlement.entitlement_policy:
        return False
    if row.enabled is not True:
        return False
    if not (row.evaluated_at_utc <= as_of_utc < row.expires_at_utc):
        return False
    for feed in row.feeds:
        if feed.instrument == instrument:
            return feed.freshness == "live" and feed.delay_seconds == 0
    return False


def _live_supported(
    entitlement: ProviderEntitlement,
    instrument: object,
    capabilities: object,
    as_of_utc: int,
) -> bool:
    if entitlement.delivery_mode == "live" and entitlement.delay_seconds == 0:
        return True
    if entitlement.delivery_mode != "mixed":
        return False
    if not isinstance(instrument, str):
        return False
    # Authority is the trusted registry snapshot, never the caller's matrix.
    if not _matrix_feed_is_live(
        _trusted_capability_snapshot(), entitlement, instrument, as_of_utc
    ):
        return False
    # A caller-supplied matrix may only narrow the trusted result.
    if capabilities is not None and not _matrix_feed_is_live(
        capabilities, entitlement, instrument, as_of_utc
    ):
        return False
    return True


def _v1_right_reason(entitlement: ProviderEntitlement, purpose: str) -> str | None:
    if purpose == "display":
        rights = (entitlement.display_right,)
    elif purpose == "store_retain":
        rights = (entitlement.storage_right, entitlement.retention_right)
    elif purpose == "redistribution":
        rights = (entitlement.redistribution_right,)
    else:
        return None
    # Report the first non-allowed right in field order (deterministic).
    for right in rights:
        if right == "denied":
            return "purpose-right-denied"
        if right != "allowed":
            return "purpose-right-unknown"
    return None


_GRANT_REASON_ORDER = (
    "entitlement-revoked",
    "entitlement-expired",
    "entitlement-not-yet-effective",
    "entitlement-unverified",
    "purpose-right-denied",
    "purpose-right-unknown",
    "artifact-class-not-granted",
)


def _grant_reason(
    entitlement: ProviderEntitlement,
    purpose: str,
    artifact_class: str,
    as_of_utc: int,
    policy: PurposePolicyExtension,
) -> str | None:
    grants = [
        grant
        for grant in policy.grants
        if grant.entitlement_policy == entitlement.entitlement_policy
        and grant.source == entitlement.source
        and grant.purpose == purpose
    ]
    if not grants:
        if purpose in _GRANT_ONLY_PURPOSES:
            return "purpose-right-missing"
        return None
    # Most restrictive grant wins.
    reasons: list[str] = []
    for grant in grants:
        if grant.revoked_at_utc is not None and grant.revoked_at_utc <= as_of_utc:
            reasons.append("entitlement-revoked")
        elif as_of_utc < grant.reviewed_at_utc:
            reasons.append("entitlement-not-yet-effective")
        elif as_of_utc >= grant.expires_at_utc:
            reasons.append("entitlement-expired")
        elif grant.verification_status not in APPROVED_VERIFICATION_STATUSES or (
            not grant.evidence_refs
        ):
            reasons.append("entitlement-unverified")
        elif grant.decision == "denied":
            reasons.append("purpose-right-denied")
        elif grant.decision != "allowed":
            reasons.append("purpose-right-unknown")
        elif artifact_class not in grant.artifact_classes:
            reasons.append("artifact-class-not-granted")
    if reasons:
        return min(reasons, key=_GRANT_REASON_ORDER.index)
    return None


def authorize_use(
    entitlement: object,
    purpose: object,
    as_of_utc: object,
    artifact_class: object,
    *,
    purpose_policy: object = None,
    requested_freshness: object = None,
    instrument: object = None,
    capabilities: object = None,
) -> UseDecision:
    """Decide whether one entitlement permits one purpose (fail closed)."""
    purpose_text = purpose if isinstance(purpose, str) else None
    artifact_text = artifact_class if isinstance(artifact_class, str) else None

    def decide(reason: str, sources: tuple[str, ...] = ()) -> UseDecision:
        return UseDecision(
            allowed=reason == "allowed",
            reason_code=reason,
            purpose=purpose_text,
            artifact_class=artifact_text,
            sources=sources,
            blocking_sources=() if reason == "allowed" else sources,
        )

    if not _valid_as_of(as_of_utc):
        return decide("as-of-invalid")
    if purpose_text is None or purpose_text not in PURPOSES:
        return decide("purpose-unknown")
    if artifact_text is None or artifact_text not in ARTIFACT_CLASSES:
        return decide("artifact-class-unknown")
    if requested_freshness is not None and (
        not isinstance(requested_freshness, str)
        or requested_freshness not in _REQUESTED_FRESHNESS
    ):
        return decide("freshness-unknown")
    if entitlement is None:
        return decide("entitlement-missing")
    if not isinstance(entitlement, ProviderEntitlement):
        return decide("entitlement-invalid")
    sources = (entitlement.source,)
    if purpose_policy is None:
        policy = PurposePolicyExtension(schema_version=PURPOSE_GOVERNANCE_VERSION)
    elif isinstance(purpose_policy, PurposePolicyExtension):
        policy = purpose_policy
    else:
        return decide("purpose-policy-invalid", sources)
    assert isinstance(as_of_utc, int)

    if purpose_text in _DERIVED_ONLY_PURPOSES:
        if artifact_text != "derived":
            return decide("artifact-class-mismatch", sources)
    elif (
        artifact_text in _RAW_ARTIFACT_CLASSES
        and artifact_text != entitlement.data_classification
    ):
        return decide("artifact-class-mismatch", sources)

    if entitlement.entitlement_policy in policy.revoked_entitlement_policies:
        return decide("entitlement-revoked", sources)
    if as_of_utc < entitlement.reviewed_at_utc:
        return decide("entitlement-not-yet-effective", sources)
    if as_of_utc >= entitlement.expires_at_utc:
        return decide("entitlement-expired", sources)
    if entitlement.verification_status not in APPROVED_VERIFICATION_STATUSES:
        return decide("entitlement-unverified", sources)
    if not entitlement.evidence_refs:
        return decide("entitlement-unverified", sources)
    if requested_freshness == "live" and not _live_supported(
        entitlement, instrument, capabilities, as_of_utc
    ):
        return decide("delayed-as-live", sources)

    if _is_inactive(entitlement):
        return decide("source-inactive", sources)
    if purpose_text in _GRANT_ONLY_PURPOSES and (
        entitlement.storage_right != "allowed"
    ):
        # Non-display purposes presuppose permitted local storage of inputs.
        return decide(
            "purpose-right-denied"
            if entitlement.storage_right == "denied"
            else "purpose-right-unknown",
            sources,
        )
    v1_reason = _v1_right_reason(entitlement, purpose_text)
    if v1_reason is not None:
        return decide(v1_reason, sources)
    if purpose_text == "redistribution" and (
        entitlement.data_classification.startswith("raw-")
    ):
        return decide("purpose-right-denied", sources)
    grant_reason = _grant_reason(
        entitlement, purpose_text, artifact_text, as_of_utc, policy
    )
    if grant_reason is not None:
        return decide(grant_reason, sources)
    return decide("allowed", sources)


def authorize_join(
    entitlements: object,
    purpose: object,
    as_of_utc: object,
    artifact_class: object,
    *,
    purpose_policy: object = None,
    requested_freshness: object = None,
    instruments: object = None,
    capabilities: object = None,
) -> UseDecision:
    """Authorize a combined artifact; the most restrictive source wins."""
    members: tuple[object, ...] = (
        tuple(entitlements) if isinstance(entitlements, (tuple, list)) else ()
    )
    decisions: list[UseDecision] = []
    for index, member in enumerate(members):
        instrument = None
        if isinstance(instruments, (tuple, list)) and index < len(instruments):
            instrument = instruments[index]
        decisions.append(
            authorize_use(
                member,
                purpose,
                as_of_utc,
                artifact_class,
                purpose_policy=purpose_policy,
                requested_freshness=requested_freshness,
                instrument=instrument,
                capabilities=capabilities,
            )
        )
    sources = tuple(
        decision.sources[0] if decision.sources else "<missing>"
        for decision in decisions
    )
    purpose_text = purpose if isinstance(purpose, str) else None
    artifact_text = artifact_class if isinstance(artifact_class, str) else None
    if len(members) < 2:
        reason = "join-too-few-sources"
        for decision in decisions:
            if decision.reason_code in {
                "as-of-invalid",
                "purpose-unknown",
                "artifact-class-unknown",
                "freshness-unknown",
            }:
                reason = decision.reason_code
        return UseDecision(
            allowed=False,
            reason_code=reason,
            purpose=purpose_text,
            artifact_class=artifact_text,
            sources=sources,
            blocking_sources=sources,
        )
    distinct_sources = {
        member.source for member in members if isinstance(member, ProviderEntitlement)
    }
    if len(distinct_sources) < 2 and all(
        isinstance(member, ProviderEntitlement) for member in members
    ):
        return UseDecision(
            allowed=False,
            reason_code="join-too-few-sources",
            purpose=purpose_text,
            artifact_class=artifact_text,
            sources=sources,
            blocking_sources=sources,
        )
    refused = [decision for decision in decisions if not decision.allowed]
    if refused:
        blocking = tuple(
            decision.sources[0] if decision.sources else "<missing>"
            for decision in refused
        )
        return UseDecision(
            allowed=False,
            reason_code=refused[0].reason_code,
            purpose=purpose_text,
            artifact_class=artifact_text,
            sources=sources,
            blocking_sources=blocking,
        )
    return UseDecision(
        allowed=True,
        reason_code="allowed",
        purpose=purpose_text,
        artifact_class=artifact_text,
        sources=sources,
    )


def require_authorized_use(decision: UseDecision) -> UseDecision:
    """Raise ``PermissionError`` unless the decision explicitly allows use."""
    if (
        not isinstance(decision, UseDecision)
        or decision.allowed is not True
        or decision.reason_code != "allowed"
    ):
        reason = getattr(decision, "reason_code", "entitlement-invalid")
        raise PermissionError(f"use refused: {reason}")
    return decision

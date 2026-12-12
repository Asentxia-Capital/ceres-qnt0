"""Pydantic v2 canonical contracts and versioned subordinate records."""

from __future__ import annotations

import re
from decimal import MAX_EMAX, MIN_EMIN, Decimal, InvalidOperation, localcontext
from types import MappingProxyType
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    PlainValidator,
    WithJsonSchema,
    field_serializer,
    model_validator,
)

SCHEMA_VERSION = "1.0.0"
MAX_INT64 = 2**63 - 1
MAX_REMAINDER_PRECISION = 1000
EXACT_DECIMAL_PATTERN = re.compile(
    r"^(?=(?:[^0-9]*[0-9]){0,28}[^0-9]*(?:[eE]|(?![\s\S])))"
    r"[+-]?[0-9]+(?:\.[0-9]+)?"
    r"(?:[eE](?:\+?(?:[0-9]{1,2}|[0-2][0-9]{2}|30[0-8])"
    r"|-[0-9]{1,18}))?(?![\s\S])"
)


def parse_exact_decimal(value: object) -> Decimal:
    """Accept Decimal objects and canonical decimal strings."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("exact decimal must be finite")
        if EXACT_DECIMAL_PATTERN.fullmatch(str(value)) is None:
            raise ValueError("exact decimal object exceeds wire bounds")
        return value
    if isinstance(value, str):
        if EXACT_DECIMAL_PATTERN.fullmatch(value) is None:
            raise ValueError("exact decimal string has invalid syntax")
        try:
            return Decimal(value)
        except InvalidOperation as error:
            raise ValueError("exact decimal string is not representable") from error
    raise ValueError("exact decimal input must be Decimal or string")


def serialize_exact_decimal(value: Decimal) -> str:
    rendered = str(value)
    if EXACT_DECIMAL_PATTERN.fullmatch(rendered):
        return rendered
    parts = value.as_tuple()
    coefficient = "".join(str(digit) for digit in parts.digits)
    return f"{'-' if parts.sign else ''}{coefficient}e{parts.exponent}"


def exact_remainder(value: Decimal, tick_size: Decimal) -> Decimal:
    """Compute modulo with enough precision and translate arithmetic failures."""
    try:
        with localcontext() as context:
            precision = (
                max(
                    len(value.as_tuple().digits),
                    len(tick_size.as_tuple().digits),
                )
                + abs(value.adjusted() - tick_size.adjusted())
                + 4
            )
            if precision > MAX_REMAINDER_PRECISION:
                raise ValueError("exact decimal modulo exceeds precision limit")
            if value.adjusted() + 1 > MAX_EMAX or tick_size.adjusted() - 1 < MIN_EMIN:
                raise ValueError("exact decimal modulo exceeds exponent limit")
            context.prec = precision
            context.Emax = max(context.Emax, value.adjusted() + 1)
            context.Emin = min(context.Emin, tick_size.adjusted() - 1)
            return value % tick_size
    except InvalidOperation as error:
        raise ValueError("exact decimal modulo is not computable") from error


def absolute_end_json_schema(pattern: str) -> WithJsonSchema:
    """Render a Pydantic pattern as an ECMA-compatible absolute-end schema."""
    core = pattern.removeprefix("^").removesuffix(r"\z")
    return WithJsonSchema(
        {
            "type": "string",
            "pattern": rf"^(?:{core})(?![\s\S])",
        }
    )


ExactDecimal = Annotated[
    Decimal,
    PlainValidator(parse_exact_decimal),
    PlainSerializer(serialize_exact_decimal, return_type=str),
    WithJsonSchema(
        {
            "type": "string",
            "pattern": EXACT_DECIMAL_PATTERN.pattern,
        }
    ),
]
NanosecondTimestamp = Annotated[
    int,
    Field(strict=True, ge=0, le=MAX_INT64),
]
VersionedIdentifier = Annotated[
    str,
    Field(pattern=r"^[a-z0-9][a-z0-9._-]*:[A-Za-z0-9._-]+\z"),
    absolute_end_json_schema(r"^[a-z0-9][a-z0-9._-]*:[A-Za-z0-9._-]+\z"),
]
NonNegativeInteger = Annotated[
    int,
    Field(strict=True, ge=0),
]
OwnerConfigReference = Annotated[
    str,
    Field(pattern=r"^owner-config:[0-9]+\z"),
    absolute_end_json_schema(r"^owner-config:[0-9]+\z"),
]
CodeVersion = Annotated[
    str,
    Field(pattern=r"^[0-9a-f]{40}\z"),
    absolute_end_json_schema(r"^[0-9a-f]{40}\z"),
]
PolicyVersion = Annotated[
    str,
    Field(pattern=r"^policy:[0-9]+\z"),
    absolute_end_json_schema(r"^policy:[0-9]+\z"),
]
FeatureVersion = Annotated[
    str,
    Field(pattern=r"^feature:[0-9]+\z"),
    absolute_end_json_schema(r"^feature:[0-9]+\z"),
]
EntitlementPolicy = Annotated[
    str,
    Field(pattern=r"^entitlement:[a-z0-9._-]+\z"),
    absolute_end_json_schema(r"^entitlement:[a-z0-9._-]+\z"),
]


class CeresBaseModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        validate_assignment=True,
    )

    schema_version: Literal["1.0.0"]


class PriceValue(CeresBaseModel):
    value: ExactDecimal
    tick_size: ExactDecimal
    multiplier: ExactDecimal
    currency: Literal["USD"]

    @model_validator(mode="after")
    def validate_exact_price(self) -> PriceValue:
        if self.tick_size <= 0:
            raise ValueError("tick_size must be positive")
        if self.multiplier <= 0:
            raise ValueError("multiplier must be positive")
        if self.value < 0:
            raise ValueError("value cannot be negative")
        if exact_remainder(self.value, self.tick_size) != 0:
            raise ValueError("value must be an exact multiple of tick_size")
        return self


class PriceRange(CeresBaseModel):
    lower: PriceValue
    upper: PriceValue

    @model_validator(mode="after")
    def validate_range(self) -> PriceRange:
        if self.lower.value > self.upper.value:
            raise ValueError("lower must not exceed upper")
        if (
            self.lower.tick_size != self.upper.tick_size
            or self.lower.multiplier != self.upper.multiplier
            or self.lower.currency != self.upper.currency
        ):
            raise ValueError("range endpoints must share exact price metadata")
        return self


class MoneyValue(CeresBaseModel):
    amount: ExactDecimal
    currency: Literal["USD"]


class InvalidationRule(CeresBaseModel):
    reason: str = Field(min_length=1)
    expires_at_utc: NanosecondTimestamp


class InstrumentDefinition(CeresBaseModel):
    instrument_id: VersionedIdentifier
    canonical_symbol: str = Field(min_length=1)
    source_symbol: str = Field(min_length=1)
    product_type: Literal["option", "underlying", "index", "future"]
    multiplier: ExactDecimal
    tick_size: ExactDecimal
    currency: Literal["USD"]
    settlement_style: Literal["cash", "physical"]
    expiration_utc: NanosecondTimestamp | None = None
    effective_from_utc: NanosecondTimestamp
    effective_to_utc: NanosecondTimestamp
    source: str = Field(min_length=1)

    @model_validator(mode="after")
    def validate_definition(self) -> InstrumentDefinition:
        if self.multiplier <= 0 or self.tick_size <= 0:
            raise ValueError("multiplier and tick_size must be positive")
        if self.effective_from_utc >= self.effective_to_utc:
            raise ValueError("effective_from_utc must precede effective_to_utc")
        if (
            self.expiration_utc is not None
            and self.expiration_utc < self.effective_from_utc
        ):
            raise ValueError("expiration_utc cannot precede effective_from_utc")
        return self


class Bar(CeresBaseModel):
    bar_id: VersionedIdentifier
    instrument_id: VersionedIdentifier
    start_time_utc: NanosecondTimestamp
    end_time_utc: NanosecondTimestamp
    event_time_utc: NanosecondTimestamp
    received_time_utc: NanosecondTimestamp
    available_time_utc: NanosecondTimestamp
    open: PriceValue
    high: PriceValue
    low: PriceValue
    close: PriceValue
    volume: ExactDecimal
    source: str = Field(min_length=1)
    sequence_number: int = Field(strict=True, ge=0)

    @model_validator(mode="after")
    def validate_bar(self) -> Bar:
        if self.start_time_utc >= self.end_time_utc:
            raise ValueError("start_time_utc must precede end_time_utc")
        if not (
            self.end_time_utc
            <= self.event_time_utc
            <= self.received_time_utc
            <= self.available_time_utc
        ):
            raise ValueError("bar timestamp ordering is invalid")
        prices = (self.open, self.high, self.low, self.close)
        metadata = (prices[0].tick_size, prices[0].multiplier, prices[0].currency)
        if any((p.tick_size, p.multiplier, p.currency) != metadata for p in prices):
            raise ValueError("bar prices must share exact metadata")
        if not (
            self.low.value <= self.open.value
            and self.low.value <= self.close.value
            and self.high.value >= self.open.value
            and self.high.value >= self.close.value
            and self.low.value <= self.high.value
        ):
            raise ValueError("bar OHLC ordering is invalid")
        if self.volume < 0:
            raise ValueError("volume cannot be negative")
        return self


class Zone(CeresBaseModel):
    zone_id: VersionedIdentifier
    snapshot_id: VersionedIdentifier
    zone_type: Literal["support", "resistance", "liquidity", "volatility"]
    lower: PriceValue
    upper: PriceValue
    confidence: ExactDecimal
    invalidation: InvalidationRule
    created_time_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_zone(self) -> Zone:
        if not (0 <= self.confidence <= 1):
            raise ValueError("confidence must be between zero and one")
        if self.lower.value > self.upper.value:
            raise ValueError("lower must not exceed upper")
        if (
            self.lower.tick_size != self.upper.tick_size
            or self.lower.multiplier != self.upper.multiplier
            or self.lower.currency != self.upper.currency
        ):
            raise ValueError("zone endpoints must share exact price metadata")
        return self


class StructureState(CeresBaseModel):
    state_id: VersionedIdentifier
    snapshot_id: VersionedIdentifier
    state: Literal["trend", "range", "transition", "unknown"]
    confidence: ExactDecimal
    invalidation: InvalidationRule
    created_time_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_confidence(self) -> StructureState:
        if not (0 <= self.confidence <= 1):
            raise ValueError("confidence must be between zero and one")
        return self


class FlowState(CeresBaseModel):
    state_id: VersionedIdentifier
    snapshot_id: VersionedIdentifier
    state: Literal["buying", "selling", "balanced", "unknown"]
    confidence: ExactDecimal
    invalidation: InvalidationRule
    created_time_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_confidence(self) -> FlowState:
        if not (0 <= self.confidence <= 1):
            raise ValueError("confidence must be between zero and one")
        return self


class Scenario(CeresBaseModel):
    scenario_id: VersionedIdentifier
    snapshot_id: VersionedIdentifier
    description: str = Field(min_length=1)
    probability: ExactDecimal
    evidence_ids: tuple[VersionedIdentifier, ...]
    invalidation: InvalidationRule
    expires_at_utc: NanosecondTimestamp
    created_time_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_scenario(self) -> Scenario:
        if not (0 <= self.probability <= 1):
            raise ValueError("probability must be between zero and one")
        if self.created_time_utc >= self.expires_at_utc:
            raise ValueError("expires_at_utc must follow created_time_utc")
        return self


class PositionObservation(CeresBaseModel):
    observation_id: VersionedIdentifier
    instrument_id: VersionedIdentifier
    quantity: ExactDecimal
    average_cost: MoneyValue
    source: Literal["owner-confirmed", "statement-import", "read-only-sync"]
    observed_at_utc: NanosecondTimestamp
    reconciled: bool
    correlation_id: str = Field(min_length=1)


class ChartDelta(CeresBaseModel):
    delta_id: VersionedIdentifier
    base_snapshot_id: VersionedIdentifier
    new_snapshot_id: VersionedIdentifier
    upserts: tuple[VersionedIdentifier, ...]
    tombstones: tuple[VersionedIdentifier, ...]
    created_time_utc: NanosecondTimestamp


class PolicyDecision(CeresBaseModel):
    decision_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    snapshot_id: VersionedIdentifier
    decision: Literal["allow", "deny", "abstain"]
    reason_codes: tuple[str, ...]
    owner_config_version: OwnerConfigReference
    policy_version: PolicyVersion
    bounded_maximum_loss: MoneyValue | None = None
    created_time_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_policy(self) -> PolicyDecision:
        if self.decision == "allow":
            if self.bounded_maximum_loss is None:
                raise ValueError("allow requires bounded_maximum_loss")
            if self.bounded_maximum_loss.amount <= 0:
                raise ValueError("bounded_maximum_loss must be positive")
        elif self.bounded_maximum_loss is not None:
            raise ValueError("deny or abstain cannot carry bounded_maximum_loss")
        return self


class AuditRecord(CeresBaseModel):
    audit_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    publication_action: Literal["published", "suppressed", "expired", "superseded"]
    record_id: VersionedIdentifier
    record_type: Literal["TradeSuggestion", "AnalysisResult", "MarketSnapshot"]
    policy_decision_id: VersionedIdentifier
    snapshot_id: VersionedIdentifier
    actor: Literal["deterministic-publisher", "owner"]
    reason_codes: tuple[str, ...]
    code_version: CodeVersion
    created_time_utc: NanosecondTimestamp


class ReplayManifest(CeresBaseModel):
    manifest_id: VersionedIdentifier
    replay_id: VersionedIdentifier
    seed: int = Field(strict=True, ge=0)
    source_watermarks: dict[str, NonNegativeInteger]
    event_ids: tuple[VersionedIdentifier, ...]
    start_time_utc: NanosecondTimestamp
    end_time_utc: NanosecondTimestamp
    created_time_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_manifest(self) -> ReplayManifest:
        if self.start_time_utc >= self.end_time_utc:
            raise ValueError("start_time_utc must precede end_time_utc")
        if self.created_time_utc < self.end_time_utc:
            raise ValueError("created_time_utc must follow replay end")
        object.__setattr__(
            self,
            "source_watermarks",
            MappingProxyType(dict(self.source_watermarks)),
        )
        return self

    @field_serializer("source_watermarks")
    def serialize_source_watermarks(self, value: MappingProxyType) -> dict[str, int]:
        return dict(value)


class MarketEvent(CeresBaseModel):
    event_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    event_type: Literal[
        "quote",
        "trade",
        "flow",
        "news",
        "filing",
        "macro",
        "position",
        "fill",
        "bar",
        "instrument-definition",
    ]
    source: str = Field(min_length=1)
    source_symbol: str = Field(min_length=1)
    canonical_symbol: str = Field(min_length=1)
    event_time_utc: NanosecondTimestamp
    provider_time_utc: NanosecondTimestamp
    received_time_utc: NanosecondTimestamp
    available_time_utc: NanosecondTimestamp
    sequence_number: int = Field(strict=True, ge=0)
    quality_state: Literal["green", "amber", "red", "unknown"]
    entitlement_policy: EntitlementPolicy
    raw_payload_ref: str | None = None

    @model_validator(mode="after")
    def validate_event(self) -> MarketEvent:
        if not (
            self.event_time_utc
            <= self.provider_time_utc
            <= self.received_time_utc
            <= self.available_time_utc
        ):
            raise ValueError("event timestamp ordering is invalid")
        return self


class MarketSnapshot(CeresBaseModel):
    snapshot_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    canonical_symbol: str = Field(min_length=1)
    source_watermarks: dict[str, NonNegativeInteger]
    creation_time_utc: NanosecondTimestamp
    valid_from_utc: NanosecondTimestamp
    valid_until_utc: NanosecondTimestamp
    expiration_time_utc: NanosecondTimestamp
    feature_versions: tuple[str, ...]
    model_versions: tuple[str, ...]
    uncertainty: ExactDecimal
    invalidation: InvalidationRule
    missing_data_state: Literal["none", "missing", "partial", "unknown"]
    actionability: Literal["informational-only", "suggestion-owner-manual"]
    quality_state: Literal["green", "amber", "red", "unknown"]
    entitlement_policy: EntitlementPolicy
    market_event_ids: tuple[VersionedIdentifier, ...]

    @model_validator(mode="after")
    def validate_snapshot(self) -> MarketSnapshot:
        if not (
            self.creation_time_utc
            <= self.valid_from_utc
            <= self.valid_until_utc
            <= self.expiration_time_utc
        ):
            raise ValueError("snapshot timestamp ordering is invalid")
        if not (0 <= self.uncertainty <= 1):
            raise ValueError("uncertainty must be between zero and one")
        if (
            self.quality_state in {"red", "unknown"}
            and self.actionability == "suggestion-owner-manual"
        ):
            raise ValueError("red or unknown quality cannot permit a suggestion")
        object.__setattr__(
            self,
            "source_watermarks",
            MappingProxyType(dict(self.source_watermarks)),
        )
        return self

    @field_serializer("source_watermarks")
    def serialize_source_watermarks(self, value: MappingProxyType) -> dict[str, int]:
        return dict(value)


class FeatureSet(CeresBaseModel):
    feature_set_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    snapshot_id: VersionedIdentifier
    feature_version: FeatureVersion
    feature_values: dict[str, ExactDecimal]
    created_time_utc: NanosecondTimestamp
    valid_from_utc: NanosecondTimestamp
    valid_until_utc: NanosecondTimestamp
    missing_data_state: Literal["none", "missing", "partial", "unknown"]
    quality_state: Literal["green", "amber", "red", "unknown"]
    entitlement_policy: EntitlementPolicy
    uncertainty: ExactDecimal

    @model_validator(mode="after")
    def validate_feature_set(self) -> FeatureSet:
        if not (self.created_time_utc <= self.valid_from_utc <= self.valid_until_utc):
            raise ValueError("feature timestamp ordering is invalid")
        if not (0 <= self.uncertainty <= 1):
            raise ValueError("uncertainty must be between zero and one")
        return self


class EvidenceClaim(CeresBaseModel):
    claim_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    claim_type: Literal[
        "observation",
        "inference",
        "contradiction",
        "suggestion",
    ]
    actionability: Literal["informational-only", "suggestion-owner-manual"]
    metric: str = Field(min_length=1)
    unit: str = Field(min_length=1)
    relation: Literal["gte", "lte", "gt", "lt", "eq", "neq"]
    observed_value: ExactDecimal
    snapshot_id: VersionedIdentifier
    freshness: Literal["fresh", "stale", "unknown"]
    uncertainty: ExactDecimal
    evidence_ids: tuple[VersionedIdentifier, ...]
    invalidation: InvalidationRule
    expires_at_utc: NanosecondTimestamp
    created_time_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_claim(self) -> EvidenceClaim:
        if not (0 <= self.uncertainty <= 1):
            raise ValueError("uncertainty must be between zero and one")
        if self.created_time_utc >= self.expires_at_utc:
            raise ValueError("expires_at_utc must follow created_time_utc")
        if (
            self.claim_type == "suggestion"
            and self.actionability != "suggestion-owner-manual"
        ):
            raise ValueError("suggestion claims require suggestion actionability")
        return self


class TradeSuggestion(CeresBaseModel):
    suggestion_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    ticker: str = Field(min_length=1)
    instrument_id: VersionedIdentifier
    contract_id: VersionedIdentifier
    alternative_contract_ids: tuple[VersionedIdentifier, ...]
    direction: Literal["long", "short", "neutral"]
    entry_range: PriceRange
    stop: PriceValue
    underlying_invalidation: InvalidationRule
    contract_invalidation: InvalidationRule
    target_ladder: tuple[PriceValue, ...] = Field(min_length=1)
    fees: MoneyValue
    maximum_loss: MoneyValue
    whole_contract_size: int = Field(strict=True, ge=1)
    evidence_ids: tuple[VersionedIdentifier, ...] = Field(min_length=1)
    expiry_time_utc: NanosecondTimestamp
    rejection_reasons: tuple[str, ...]
    owner_config_version: OwnerConfigReference
    policy_decision_id: VersionedIdentifier
    snapshot_id: VersionedIdentifier
    model_ids: tuple[str, ...] = Field(min_length=1)
    code_version: CodeVersion
    actionability: Literal["suggestion-owner-manual"]
    created_time_utc: NanosecondTimestamp
    quality_state: Literal["green", "amber", "red", "unknown"]
    uncertainty: ExactDecimal

    @model_validator(mode="after")
    def validate_suggestion(self) -> TradeSuggestion:
        if self.created_time_utc >= self.expiry_time_utc:
            raise ValueError("expiry_time_utc must follow created_time_utc")
        if self.maximum_loss.amount <= 0:
            raise ValueError("maximum_loss must be positive and bounded")
        if self.fees.amount < 0:
            raise ValueError("fees cannot be negative")
        if not (0 <= self.uncertainty <= 1):
            raise ValueError("uncertainty must be between zero and one")
        if self.quality_state in {"red", "unknown"}:
            raise ValueError("red or unknown quality cannot publish a suggestion")
        metadata = (
            self.entry_range.lower.tick_size,
            self.entry_range.lower.multiplier,
            self.entry_range.lower.currency,
        )
        if (
            self.stop.tick_size,
            self.stop.multiplier,
            self.stop.currency,
        ) != metadata or any(
            (target.tick_size, target.multiplier, target.currency) != metadata
            for target in self.target_ladder
        ):
            raise ValueError("suggestion prices must share exact metadata")
        return self


class AnalysisResult(CeresBaseModel):
    analysis_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    snapshot_id: VersionedIdentifier
    owner_config_version: OwnerConfigReference
    abstention: bool
    abstention_reasons: tuple[str, ...]
    suggestions: tuple[TradeSuggestion, ...]
    policy_decision_ids: tuple[VersionedIdentifier, ...]
    model_ids: tuple[str, ...]
    code_version: CodeVersion
    created_time_utc: NanosecondTimestamp
    quality_state: Literal["green", "amber", "red", "unknown"]
    uncertainty: ExactDecimal

    @model_validator(mode="after")
    def validate_analysis(self) -> AnalysisResult:
        if not (0 <= self.uncertainty <= 1):
            raise ValueError("uncertainty must be between zero and one")
        if self.abstention and self.suggestions:
            raise ValueError("abstention cannot carry suggestions")
        if not self.abstention and not self.suggestions:
            raise ValueError("non-abstention requires at least one suggestion")
        if self.quality_state in {"red", "unknown"} and not self.abstention:
            raise ValueError("red or unknown analysis must abstain")
        return self


CANONICAL_CONTRACT_NAMES = (
    "MarketEvent",
    "MarketSnapshot",
    "FeatureSet",
    "EvidenceClaim",
    "AnalysisResult",
    "TradeSuggestion",
)
FORBIDDEN_ALIAS_NAMES = (
    "MarketData",
    "CurrentMarket",
    "SnapshotData",
    "MarketContext",
)

CANONICAL_CONTRACT_MODELS = {
    "MarketEvent": MarketEvent,
    "MarketSnapshot": MarketSnapshot,
    "FeatureSet": FeatureSet,
    "EvidenceClaim": EvidenceClaim,
    "AnalysisResult": AnalysisResult,
    "TradeSuggestion": TradeSuggestion,
}

SUBORDINATE_RECORD_MODELS = {
    "InstrumentDefinition": InstrumentDefinition,
    "Bar": Bar,
    "Zone": Zone,
    "StructureState": StructureState,
    "FlowState": FlowState,
    "Scenario": Scenario,
    "PositionObservation": PositionObservation,
    "ChartDelta": ChartDelta,
    "PolicyDecision": PolicyDecision,
    "AuditRecord": AuditRecord,
    "ReplayManifest": ReplayManifest,
}

MODEL_TYPES = tuple(CANONICAL_CONTRACT_MODELS.values()) + tuple(
    SUBORDINATE_RECORD_MODELS.values()
)

MARKET_EVENT = MarketEvent
MARKET_SNAPSHOT = MarketSnapshot
FEATURE_SET = FeatureSet
EVIDENCE_CLAIM = EvidenceClaim
ANALYSIS_RESULT = AnalysisResult
TRADE_SUGGESTION = TradeSuggestion
INSTRUMENT_DEFINITION = InstrumentDefinition
BAR = Bar
ZONE = Zone
STRUCTURE_STATE = StructureState
FLOW_STATE = FlowState
SCENARIO = Scenario
POSITION_OBSERVATION = PositionObservation
CHART_DELTA = ChartDelta
POLICY_DECISION = PolicyDecision
AUDIT_RECORD = AuditRecord
REPLAY_MANIFEST = ReplayManifest

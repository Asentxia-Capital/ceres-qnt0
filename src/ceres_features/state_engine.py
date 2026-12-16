"""MarketState and FeatureSet assembly for admitted feature values.

PROPOSAL: the precedence table is first-match. FeatureSet values omit any
feature without a number. Mixed input entitlements publish nothing until the
caller supplies a derived-data entitlement row. Freshness uses each feature's
fresh_until, which producers set from the newest contributing bar.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Literal

from pydantic import Field, model_validator

from ceres_contracts.contracts import (
    Bar,
    CeresBaseModel,
    EntitlementPolicy,
    ExactDecimal,
    FeatureSet,
    FeatureVersion,
    NanosecondTimestamp,
    VersionedIdentifier,
)
from ceres_contracts.storage_contracts import Sha256Checksum
from ceres_features.bindings import FeatureBindings, sentinel_permits_analysis
from ceres_features.canonical import inputs_sha256, model_sha256
from ceres_features.config import StreamCapability
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    FeatureStatus,
    FeatureValue,
    FeatureWatermark,
    MarketState,
    StreamKey,
    StreamWatermark,
    build_market_state,
)
from ceres_features.ood import (
    BarPoint,
    NoveltyConfig,
    NoveltyDecision,
    evaluate_novelty,
)
from ceres_features.price_structure import (
    PriceInputs,
    PriceStructureConfig,
    evaluate_price_structure,
)
from ceres_replay.models import canonical_payload_bytes
from ceres_sentinel.models import SentinelStatus

SessionName = Literal[
    "rth",
    "gth",
    "curb",
    "overnight",
    "globex",
    "maintenance",
    "midday-halt",
    "closed",
    "unknown",
]
MissingDataState = Literal["none", "missing", "partial", "unknown"]
QualityState = Literal["green", "amber", "red", "unknown"]
Tradability = Literal["active", "degraded", "abstain"]

INTEGRITY_STATUSES = (
    "SENTINEL_ABSTAIN",
    "SEQUENCE_GAP",
    "STALE_INPUT",
    "UNSUPPORTED_INSTRUMENT",
    "ARBITRAGE_VIOLATION",
    "OOD_ABSTAIN",
)
UNKNOWN_ASSESSMENT = (
    "SENTINEL_UNKNOWN",
    "NOVELTY_UNKNOWN",
    "MIXED_ENTITLEMENT",
    "ENTITLEMENT_ABSENT",
    "SYMBOL_MISMATCH",
    "STREAM_MISMATCH",
)
REFUSAL_CODES = (
    "SYMBOL_MISMATCH",
    "STREAM_MISMATCH",
    "MIXED_ENTITLEMENT",
    "ENTITLEMENT_ABSENT",
)
NOVELTY_FEATURE = "ood.modified_z"


class PrecedenceRule(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    rank: int = Field(strict=True, ge=1)
    code: str = Field(min_length=1)
    tradability: Tradability
    quality_state: QualityState


def _rule(
    rank: int, code: str, tradability: Tradability, quality: QualityState
) -> PrecedenceRule:
    return PrecedenceRule(
        rank=rank, code=code, tradability=tradability, quality_state=quality
    )


# First matching code wins. ACTIVE is the fallback when nothing else matched.
PRECEDENCE_TABLE: tuple[PrecedenceRule, ...] = (
    _rule(1, "SENTINEL_RED", "abstain", "red"),
    _rule(2, "SENTINEL_UNKNOWN", "abstain", "unknown"),
    _rule(3, "SENTINEL_ABSTAIN", "abstain", "red"),
    _rule(4, "SYMBOL_MISMATCH", "abstain", "unknown"),
    _rule(5, "STREAM_MISMATCH", "abstain", "unknown"),
    _rule(6, "NOVELTY_UNKNOWN", "abstain", "unknown"),
    _rule(7, "OOD_ABSTAIN", "abstain", "unknown"),
    _rule(8, "MIXED_ENTITLEMENT", "abstain", "unknown"),
    _rule(9, "ENTITLEMENT_ABSENT", "abstain", "unknown"),
    _rule(10, "SEQUENCE_GAP", "abstain", "red"),
    _rule(11, "STALE_INPUT", "abstain", "red"),
    _rule(12, "UNSUPPORTED_INSTRUMENT", "abstain", "red"),
    _rule(13, "ARBITRAGE_VIOLATION", "abstain", "red"),
    _rule(14, "INSUFFICIENT_DATA", "abstain", "unknown"),
    _rule(15, "DEGRADED", "degraded", "amber"),
    _rule(16, "SENTINEL_AMBER", "degraded", "amber"),
    _rule(17, "ACTIVE", "active", "green"),
)
_KNOWN_CODES = {rule.code for rule in PRECEDENCE_TABLE}


class DerivedDataEntitlement(CeresBaseModel):
    """Caller-supplied derived-data row. This package does not add one."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    entitlement_policy: EntitlementPolicy
    data_classification: Literal[
        "raw-provider",
        "raw-opra",
        "normalized",
        "derived",
        "reference",
    ]


class PreparedFeature(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    feature: FeatureValue
    entitlement_policies: tuple[EntitlementPolicy, ...] = ()
    required: bool = False
    oldest_input_event_time_utc: NanosecondTimestamp | None = None


class PreparedState(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    feature_version: FeatureVersion = "feature:1"
    config_sha256: Sha256Checksum
    as_of_utc: NanosecondTimestamp
    primary_symbol: str = Field(min_length=1)
    session: SessionName
    watermark: FeatureWatermark
    sentinel_status: SentinelStatus
    analysis_permitted: bool = True
    certainty_multiplier: ExactDecimal
    uncertainty: ExactDecimal
    features: tuple[PreparedFeature, ...] = ()
    novelty: NoveltyDecision
    inputs_sha256: Sha256Checksum
    registry_revisions: tuple[str, ...] = ()
    snapshot_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    derived_entitlement: DerivedDataEntitlement | None = None
    blocking_codes: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_prepared(self) -> PreparedState:
        if not (Decimal(0) <= self.uncertainty <= Decimal(1)):
            raise ValueError("uncertainty must be between zero and one")
        if not (Decimal(0) <= self.certainty_multiplier <= Decimal(1)):
            raise ValueError("certainty multiplier must be in range [0, 1]")
        return self


class StateEngineConfig(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    feature_version: FeatureVersion = "feature:1"
    primary_symbol: str = Field(min_length=1)
    session: SessionName
    novelty: NoveltyConfig
    price: PriceStructureConfig


class EngineIdentity(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    config: StateEngineConfig
    capability: StreamCapability


class StateRequest(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    as_of_utc: NanosecondTimestamp
    config: StateEngineConfig
    capability: StreamCapability
    observations: tuple[AdmittedObservation, ...] = ()
    sentinel_status: SentinelStatus = "GREEN"
    analysis_permitted: bool = True
    certainty_multiplier: ExactDecimal
    uncertainty: ExactDecimal
    snapshot_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    registry_revisions: tuple[str, ...] = ()
    derived_entitlement: DerivedDataEntitlement | None = None

    @model_validator(mode="after")
    def validate_request(self) -> StateRequest:
        if not (Decimal(0) <= self.uncertainty <= Decimal(1)):
            raise ValueError("uncertainty must be between zero and one")
        if not (Decimal(0) <= self.certainty_multiplier <= Decimal(1)):
            raise ValueError("certainty multiplier must be in range [0, 1]")
        return self


class StateAssembly(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    market_state: MarketState
    feature_set: FeatureSet | None = None
    missing_data_state: MissingDataState
    refusal_reasons: tuple[str, ...] = ()
    precedence_code: str = Field(min_length=1)
    snapshot_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)

    @model_validator(mode="after")
    def validate_assembly(self) -> StateAssembly:
        if self.refusal_reasons != _unique(self.refusal_reasons):
            raise ValueError("refusal reasons must be sorted and unique")
        rule = select_precedence((self.precedence_code,))
        if rule.code != self.precedence_code:
            raise ValueError("precedence code is not a table rule")
        if self.market_state.tradability != rule.tradability:
            raise ValueError("tradability does not match the winning rule")
        if (self.feature_set is None) != bool(self.refusal_reasons):
            raise ValueError("a missing feature set requires refusal reasons")
        if self.feature_set is None:
            return self
        if self.feature_set.snapshot_id != self.snapshot_id:
            raise ValueError("feature set snapshot_id drifted")
        if self.feature_set.correlation_id != self.correlation_id:
            raise ValueError("feature set correlation_id drifted")
        if self.feature_set.missing_data_state != self.missing_data_state:
            raise ValueError("feature set missing_data_state drifted")
        if self.feature_set.quality_state != rule.quality_state:
            raise ValueError("feature set quality does not match the winning rule")
        return self


def _unique(items: Sequence[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(sorted(items)))


def select_precedence(active_codes: Sequence[str]) -> PrecedenceRule:
    """Return the earliest table rule whose code is active."""
    unknown = [code for code in sorted(active_codes) if code not in _KNOWN_CODES]
    if unknown:
        raise FeatureIntegrityError("unknown precedence codes: " + ", ".join(unknown))
    for rule in PRECEDENCE_TABLE:
        if rule.code == "ACTIVE" or rule.code in active_codes:
            return rule
    raise FeatureIntegrityError("precedence table has no fallback")


def engine_sha256(config: StateEngineConfig, capability: StreamCapability) -> str:
    """Checksum the engine configuration and the stream capability together."""
    return model_sha256(EngineIdentity(config=config, capability=capability))


def bound_inputs_sha256(
    observations: Sequence[AdmittedObservation],
    snapshot_id: str,
    correlation_id: str,
) -> str:
    """Bind observation bytes to the snapshot and correlation being propagated."""
    payload = [inputs_sha256(tuple(observations)), snapshot_id, correlation_id]
    return hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()


def _at_clock(feature: FeatureValue, as_of: int, oldest: int | None) -> FeatureValue:
    """Keep a valued feature while its own fresh_until still covers as_of.

    N2: ``oldest`` is the earliest bar in a rolling window. It is not a
    staleness input. ATR stays accepted while newer bars keep fresh_until
    at or after the injected clock.
    """
    del oldest
    if feature.value is None:
        return feature
    fresh = feature.fresh_until_utc
    if fresh is not None and fresh >= as_of:
        return feature
    return feature.model_copy(
        update={
            "status": "STALE_INPUT",
            "value": None,
            "reason_codes": _unique((*feature.reason_codes, "STALE_INPUT")),
        }
    )


def _blank(feature: FeatureValue, reason: str) -> FeatureValue:
    return feature.model_copy(
        update={
            "status": "INSUFFICIENT_DATA",
            "value": None,
            "reason_codes": _unique((*feature.reason_codes, reason)),
            "fresh_until_utc": None,
        }
    )


def _sentinel_code(spec: PreparedState) -> str | None:
    status = spec.sentinel_status
    if status == "RED":
        return "SENTINEL_RED"
    permitted = spec.analysis_permitted and sentinel_permits_analysis(
        status, spec.certainty_multiplier
    )
    if status == "UNKNOWN" or not permitted:
        return "SENTINEL_UNKNOWN"
    if status == "AMBER":
        return "SENTINEL_AMBER"
    return None


def _novelty_code(decision: NoveltyDecision) -> str | None:
    reasons = decision.reason_codes
    if "NOVELTY_UNKNOWN" in reasons or "BAR_INDEX_GAP" in reasons:
        return "NOVELTY_UNKNOWN"
    if decision.status == "OOD_ABSTAIN":
        return "OOD_ABSTAIN"
    return None


def _policy_codes(
    features: Sequence[PreparedFeature], derived: DerivedDataEntitlement | None
) -> tuple[tuple[str, ...], EntitlementPolicy | None]:
    groups = tuple(
        tuple(dict.fromkeys(sorted(item.entitlement_policies))) for item in features
    )
    flat = tuple(dict.fromkeys(sorted(policy for group in groups for policy in group)))
    mixed = len(flat) > 1 or any(len(group) > 1 for group in groups)
    absent = not features or not flat or any(not group for group in groups)
    if absent:
        return ("ENTITLEMENT_ABSENT",), None
    if mixed and (derived is None or derived.data_classification != "derived"):
        return ("MIXED_ENTITLEMENT",), None
    if mixed and derived is not None:
        return (), derived.entitlement_policy
    return (), flat[0]


def _feature_codes(features: Sequence[PreparedFeature]) -> tuple[str, ...]:
    codes: list[str] = []
    for item in features:
        status: FeatureStatus = item.feature.status
        if status in INTEGRITY_STATUSES:
            codes.append(status)
        elif status == "INSUFFICIENT_DATA" and item.required:
            codes.append("INSUFFICIENT_DATA")
        elif status == "DEGRADED":
            codes.append("DEGRADED")
    return tuple(codes)


def _missing_data(
    codes: Sequence[str], features: Sequence[FeatureValue]
) -> MissingDataState:
    if any(code in UNKNOWN_ASSESSMENT for code in codes):
        return "unknown"
    valued = [feature for feature in features if feature.value is not None]
    if not valued:
        return "missing"
    omitted = any(feature.value is None for feature in features)
    degraded = any(feature.status == "DEGRADED" for feature in features)
    if omitted or degraded:
        return "partial"
    return "none"


def _feature_set_id(body: dict[str, object]) -> str:
    digest = hashlib.sha256(canonical_payload_bytes(body)).hexdigest()
    return f"feature-set:{digest}"


def _build_feature_set(
    spec: PreparedState,
    features: Sequence[FeatureValue],
    *,
    policy: EntitlementPolicy,
    missing: MissingDataState,
    quality: QualityState,
    valid_until: int,
) -> FeatureSet:
    values = {
        feature.name: feature.value
        for feature in sorted(features, key=lambda item: item.name)
        if feature.value is not None
    }
    body: dict[str, object] = {
        "schema_version": "1.0.0",
        "correlation_id": spec.correlation_id,
        "snapshot_id": spec.snapshot_id,
        "feature_version": spec.feature_version,
        "feature_values": {key: str(values[key]) for key in sorted(values)},
        "created_time_utc": spec.as_of_utc,
        "valid_from_utc": spec.as_of_utc,
        "valid_until_utc": valid_until,
        "missing_data_state": missing,
        "quality_state": quality,
        "entitlement_policy": policy,
        "uncertainty": str(spec.uncertainty),
    }
    return FeatureSet(
        schema_version="1.0.0",
        feature_set_id=_feature_set_id(body),
        correlation_id=spec.correlation_id,
        snapshot_id=spec.snapshot_id,
        feature_version=spec.feature_version,
        feature_values=values,
        created_time_utc=spec.as_of_utc,
        valid_from_utc=spec.as_of_utc,
        valid_until_utc=valid_until,
        missing_data_state=missing,
        quality_state=quality,
        entitlement_policy=policy,
        uncertainty=spec.uncertainty,
    )


def assemble_prepared(spec: PreparedState) -> StateAssembly:
    """Apply freshness, precedence, and FeatureSet mapping to prepared features."""
    adjusted = tuple(
        item.model_copy(
            update={
                "feature": _at_clock(
                    item.feature, spec.as_of_utc, item.oldest_input_event_time_utc
                )
            }
        )
        for item in spec.features
    )
    names = sorted(item.feature.name for item in adjusted)
    if any(left == right for left, right in zip(names, names[1:], strict=False)):
        raise FeatureIntegrityError("feature names must be unique")
    policy_codes, policy = _policy_codes(adjusted, spec.derived_entitlement)
    codes = _unique(
        (
            *(
                code
                for code in (
                    _sentinel_code(spec),
                    _novelty_code(spec.novelty),
                    *spec.blocking_codes,
                    *policy_codes,
                    *_feature_codes(adjusted),
                )
                if code is not None
            ),
        )
    )
    rule = select_precedence(codes)
    refusal = _unique(code for code in codes if code in REFUSAL_CODES)
    published = adjusted
    if refusal:
        published = tuple(
            item.model_copy(update={"feature": _blank(item.feature, refusal[0])})
            for item in adjusted
        )
    features = tuple(item.feature for item in published)
    stored = tuple(sorted(features, key=lambda feature: feature.name))
    valued_fresh = [
        feature.fresh_until_utc
        for feature in stored
        if feature.value is not None and feature.fresh_until_utc is not None
    ]
    valid_until = min(valued_fresh) if valued_fresh else spec.as_of_utc
    missing = _missing_data(codes, stored)
    abstain_reasons = codes if rule.tradability == "abstain" else ()
    state = build_market_state(
        feature_version=spec.feature_version,
        config_sha256=spec.config_sha256,
        as_of_utc=spec.as_of_utc,
        primary_symbol=spec.primary_symbol,
        session=spec.session,
        watermark=spec.watermark,
        sentinel_status=spec.sentinel_status,
        tradability=rule.tradability,
        abstain_reasons=abstain_reasons,
        features=stored,
        valid_until_utc=valid_until,
        registry_revisions=_unique(spec.registry_revisions),
        inputs_sha256=spec.inputs_sha256,
    )
    feature_set = None
    if policy is not None and not refusal:
        feature_set = _build_feature_set(
            spec,
            stored,
            policy=policy,
            missing=missing,
            quality=rule.quality_state,
            valid_until=valid_until,
        )
    return StateAssembly(
        market_state=state,
        feature_set=feature_set,
        missing_data_state=missing,
        refusal_reasons=refusal,
        precedence_code=rule.code,
        snapshot_id=spec.snapshot_id,
        correlation_id=spec.correlation_id,
    )


def _visible(request: StateRequest) -> tuple[AdmittedObservation, ...]:
    visible = tuple(
        observation
        for observation in request.observations
        if observation.available_time_utc <= request.as_of_utc
        and observation.event_time_utc <= request.as_of_utc
    )
    return tuple(
        sorted(visible, key=lambda item: (item.slot, item.record_id, item.revision))
    )


def _dominant_sentinel(
    request: StateRequest, observations: Sequence[AdmittedObservation]
) -> tuple[SentinelStatus, bool]:
    statuses = (
        request.sentinel_status,
        *(item.sentinel_status for item in observations),
    )
    status: SentinelStatus = request.sentinel_status
    for candidate in ("RED", "UNKNOWN", "AMBER", "GREEN"):
        if candidate in statuses:
            status = candidate
            break
    permitted = request.analysis_permitted and all(
        item.analysis_permitted for item in observations
    )
    return status, permitted


def _watermark(
    observations: Sequence[AdmittedObservation], as_of: int
) -> FeatureWatermark:
    grouped: dict[StreamKey, list[AdmittedObservation]] = {}
    for observation in observations:
        grouped.setdefault(observation.stream, []).append(observation)
    streams: list[StreamWatermark] = []
    for stream in sorted(grouped):
        items = grouped[stream]
        last = max(
            items,
            key=lambda item: (item.available_time_utc, item.sequence_number, item.slot),
        )
        reasons = ("INGEST_GAP",) if any(item.ingest_gap for item in items) else ()
        streams.append(
            StreamWatermark(
                stream=stream,
                last_available_time_utc=last.available_time_utc,
                last_sequence_number=last.sequence_number,
                observation_count=len(items),
                log_revision=0,
                degraded_reasons=reasons,
                missing_body_count=0,
                dropped_correction_count=0,
                dropped_unadmitted_correction_count=0,
            )
        )
    sources = tuple(dict.fromkeys(sorted(item.stream.source for item in observations)))
    marks = {
        source: max(
            item.available_time_utc
            for item in observations
            if item.stream.source == source
        )
        for source in sources
    }
    return FeatureWatermark(
        as_of_utc=as_of, source_watermarks=marks, streams=tuple(streams)
    )


def _blocking(
    request: StateRequest, visible: Sequence[AdmittedObservation]
) -> tuple[str, ...]:
    if not visible:
        return ()
    if any(item.stream != request.capability.stream for item in visible):
        return ("STREAM_MISMATCH",)
    symbol = request.config.primary_symbol
    if request.capability.stream.canonical_symbol != symbol or any(
        item.stream.canonical_symbol != symbol for item in visible
    ):
        return ("SYMBOL_MISMATCH",)
    return ()


def _not_scored(reason: str) -> NoveltyDecision:
    return NoveltyDecision(
        status="INSUFFICIENT_DATA",
        reason_codes=(reason,),
        reference_count=0,
        current_bar_index=None,
        current_excluded=False,
    )


def _novelty_feature(
    decision: NoveltyDecision,
    observations: Sequence[AdmittedObservation],
    capability: StreamCapability,
) -> FeatureValue:
    newest = max((item.event_time_utc for item in observations), default=None)
    fresh = None
    if newest is not None:
        fresh = newest + capability.declared_delay_ns + capability.max_age_ns
    reasons = list(decision.reason_codes)
    status = decision.status
    value = decision.modified_z if status == "OK" else None
    if status == "OK" and (
        capability.declared_delay_ns
        or any(item.sentinel_status == "AMBER" for item in observations)
    ):
        status = "DEGRADED"
        if capability.declared_delay_ns:
            reasons.append("DELAYED_SOURCE")
        if any(item.sentinel_status == "AMBER" for item in observations):
            reasons.append("SENTINEL_AMBER")
    return FeatureValue(
        name=NOVELTY_FEATURE,
        status=status,
        value=value,
        reason_codes=_unique(reasons),
        newest_input_event_time_utc=newest,
        input_watermark_utc=max(
            (item.available_time_utc for item in observations), default=None
        ),
        fresh_until_utc=fresh if value is not None else None,
        inputs_sha256=inputs_sha256(tuple(observations)) if observations else None,
    )


def _policies(observations: Sequence[AdmittedObservation]) -> tuple[str, ...]:
    return tuple(
        dict.fromkeys(sorted(item.entitlement_policy for item in observations))
    )


def assemble_replay(request: StateRequest, bindings: FeatureBindings) -> StateAssembly:
    """Replay visible bars through price structure, novelty, and assembly.

    Observations later than ``as_of_utc`` are ignored. The same visible prefix
    produces the same state whether it arrives alone or inside a longer tuple.
    """
    visible = _visible(request)
    status, permitted = _dominant_sentinel(request, visible)
    blocking = _blocking(request, visible)
    watermark = _watermark(visible, request.as_of_utc)
    identity = dict(
        feature_version=request.config.feature_version,
        config_sha256=engine_sha256(request.config, request.capability),
        as_of_utc=request.as_of_utc,
        primary_symbol=request.config.primary_symbol,
        session=request.config.session,
        watermark=watermark,
        sentinel_status=status,
        analysis_permitted=permitted,
        certainty_multiplier=request.certainty_multiplier,
        uncertainty=request.uncertainty,
        inputs_sha256=bound_inputs_sha256(
            visible, request.snapshot_id, request.correlation_id
        ),
        registry_revisions=request.registry_revisions,
        snapshot_id=request.snapshot_id,
        correlation_id=request.correlation_id,
        derived_entitlement=request.derived_entitlement,
        blocking_codes=blocking,
    )
    if blocking or not visible:
        decision = (
            evaluate_novelty((), request.config.novelty)
            if not visible
            else _not_scored("NOT_EVALUATED")
        )
        return assemble_prepared(
            PreparedState(features=(), novelty=decision, **identity)
        )
    price = evaluate_price_structure(
        PriceInputs(
            as_of_utc=request.as_of_utc,
            capability=request.capability,
            config=request.config.price,
            observations=visible,
        ),
        bindings,
    )
    points = tuple(
        BarPoint(bar_index=item.slot, value=item.body.close.value)
        for item in visible
        if isinstance(item.body, Bar)
    )
    decision = evaluate_novelty(points, request.config.novelty)
    policies = _policies(visible)
    oldest = min(item.event_time_utc for item in visible)
    required_name = f"price.atr_{request.config.price.atr_period}"
    prepared = tuple(
        PreparedFeature(
            feature=feature,
            entitlement_policies=policies,
            required=feature.name == required_name,
            oldest_input_event_time_utc=oldest
            if feature.name == required_name
            else None,
        )
        for feature in price.features
    )
    prepared = (
        *prepared,
        PreparedFeature(
            feature=_novelty_feature(decision, visible, request.capability),
            entitlement_policies=policies,
            required=False,
            oldest_input_event_time_utc=oldest,
        ),
    )
    return assemble_prepared(
        PreparedState(features=prepared, novelty=decision, **identity)
    )


@dataclass(frozen=True)
class StateAssemblyNode:
    """Pure replay node. The caller supplies the clock inside the request."""

    bindings: FeatureBindings
    node_id: str = "state_assembly"
    dependencies: tuple[str, ...] = ("state_request",)

    def evaluate(self, inputs: Mapping[str, CeresBaseModel]) -> StateAssembly:
        request = inputs["state_request"]
        if not isinstance(request, StateRequest):
            raise FeatureIntegrityError("state_request has an invalid model")
        return assemble_replay(request, self.bindings)

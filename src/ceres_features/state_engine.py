"""MarketState and FeatureSet assembly.

Precedence is the six-rule table in blueprint section 9. FeatureSet fields
follow blueprint section 3.2. A caller-supplied derived-data row cannot
authorize mixed entitlements; no derived row is registered in this package.

Two fail-closed defaults the owner can revisit: quality is amber, not green,
when tradability is degraded, and a single entitlement that is not in the
configured registry abstains instead of publishing. The registry path is
explicit. The checkout default is ``config/entitlements.yaml``. A missing
or empty file raises ``entitlement-registry-missing``.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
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
from ceres_contracts.provider_governance import EntitlementRegistry, load_yaml_model
from ceres_contracts.storage_contracts import Sha256Checksum
from ceres_features.bindings import FeatureBindings, sentinel_permits_analysis
from ceres_features.canonical import inputs_sha256, model_sha256
from ceres_features.catalog import FEATURE_CATALOG
from ceres_features.config import StreamCapability, fresh_until
from ceres_features.models import (
    STREAM_REASON_CODES,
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
from ceres_features.watermark import require_committed_provenance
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

CORE_FEATURES = ("price.true_range", "price.atr_14")
NOVELTY_FEATURE = "ood.modified_z"
CATALOG_NAMES = tuple(spec.name for spec in FEATURE_CATALOG)
DEGRADED_REASONS = (
    "ARBITRAGE_VIOLATION",
    "BODY_MISSING",
    "CORRECTION_BEYOND_RETENTION",
    "CORRECTION_TARGET_NEVER_ADMITTED",
    "DELAYED_SOURCE",
    "INGEST_GAP",
)
INPUT_GATES = (
    "ENTITLEMENT_ABSENT",
    "ENTITLEMENT_MIXED",
    "ENTITLEMENT_UNREGISTERED",
    "STREAM_MISMATCH",
    "SYMBOL_MISMATCH",
)


class PrecedenceRule(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    rank: int = Field(strict=True, ge=1)
    code: str = Field(min_length=1)
    tradability: Tradability


def _rule(rank: int, code: str, tradability: Tradability) -> PrecedenceRule:
    return PrecedenceRule(rank=rank, code=code, tradability=tradability)


# Blueprint section 9. First matching code wins. ACTIVE is the fallback.
PRECEDENCE_TABLE: tuple[PrecedenceRule, ...] = (
    _rule(1, "SENTINEL_RED_OR_UNKNOWN", "abstain"),
    _rule(2, "STALE_PRIMARY", "abstain"),
    _rule(3, "CORE_INPUT_UNAVAILABLE", "abstain"),
    _rule(4, "OOD_ABSTAIN", "abstain"),
    _rule(5, "DEGRADED", "degraded"),
    _rule(6, "ACTIVE", "active"),
)
_TABLE_CODES = {rule.code for rule in PRECEDENCE_TABLE}
_GATE_TRADABILITY: dict[str, Tradability] = {
    "ENTITLEMENT_ABSENT": "abstain",
    "ENTITLEMENT_MIXED": "abstain",
    "ENTITLEMENT_UNREGISTERED": "abstain",
    "STREAM_MISMATCH": "abstain",
    "SYMBOL_MISMATCH": "abstain",
}


class DerivedDataEntitlement(CeresBaseModel):
    """Caller row. Ignored until the owner registers a derived-data policy."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    entitlement_policy: EntitlementPolicy
    data_classification: Literal[
        "raw-provider",
        "raw-opra",
        "normalized",
        "derived",
        "reference",
    ]


class StreamAdmissionFacts(CeresBaseModel):
    """StreamLog counters the admission layer already computed."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    stream: StreamKey
    log_revision: int = Field(default=0, strict=True, ge=0)
    degraded_reasons: tuple[str, ...] = ()
    missing_body_count: int = Field(default=0, strict=True, ge=0)
    dropped_correction_count: int = Field(default=0, strict=True, ge=0)
    dropped_unadmitted_correction_count: int = Field(default=0, strict=True, ge=0)

    @model_validator(mode="after")
    def validate_facts(self) -> StreamAdmissionFacts:
        if self.degraded_reasons != tuple(sorted(set(self.degraded_reasons))):
            raise ValueError("degraded reasons must be sorted and unique")
        for reason in self.degraded_reasons:
            if reason not in STREAM_REASON_CODES:
                raise ValueError(f"unknown degraded reason: {reason}")
        if ("BODY_MISSING" in self.degraded_reasons) != (self.missing_body_count > 0):
            raise ValueError("BODY_MISSING must match missing_body_count > 0")
        return self


class PreparedFeature(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    feature: FeatureValue
    entitlement_policies: tuple[EntitlementPolicy, ...] = ()


class PreparedState(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    feature_version: FeatureVersion = "feature:1"
    config_sha256: Sha256Checksum
    as_of_utc: NanosecondTimestamp
    primary_symbol: str = Field(min_length=1)
    session: SessionName
    watermark: FeatureWatermark
    sentinel_status: SentinelStatus
    analysis_permitted: bool = Field(strict=True)
    certainty_multiplier: ExactDecimal
    features: tuple[PreparedFeature, ...] = ()
    novelty: NoveltyDecision
    inputs_sha256: Sha256Checksum
    registry_revisions: tuple[str, ...] = ()
    snapshot_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    derived_entitlement: DerivedDataEntitlement | None = None
    primary_fresh_until_utc: NanosecondTimestamp | None = None
    blocking_codes: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_prepared(self) -> PreparedState:
        if not (Decimal(0) <= self.certainty_multiplier <= Decimal(1)):
            raise ValueError("certainty multiplier must be in range [0, 1]")
        _reject_blocking(self.blocking_codes)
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
    sentinel_status: SentinelStatus
    analysis_permitted: bool = Field(strict=True)
    certainty_multiplier: ExactDecimal
    snapshot_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    registry_revisions: tuple[str, ...] = ()
    admission_facts: tuple[StreamAdmissionFacts, ...] = ()
    derived_entitlement: DerivedDataEntitlement | None = None

    @model_validator(mode="after")
    def validate_request(self) -> StateRequest:
        if not (Decimal(0) <= self.certainty_multiplier <= Decimal(1)):
            raise ValueError("certainty multiplier must be in range [0, 1]")
        fact_streams = [item.stream for item in self.admission_facts]
        if fact_streams != sorted(fact_streams) or len(fact_streams) != len(
            set(fact_streams)
        ):
            raise ValueError("admission facts must be sorted by stream and unique")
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
    analysis_permitted: bool = Field(strict=True)
    certainty_multiplier: ExactDecimal

    @model_validator(mode="after")
    def validate_assembly(self) -> StateAssembly:
        if self.refusal_reasons != _unique(self.refusal_reasons):
            raise ValueError("refusal reasons must be sorted and unique")
        if tradability_for(self.precedence_code) != self.market_state.tradability:
            raise ValueError("tradability does not match the winning rule")
        if (self.feature_set is None) != bool(self.refusal_reasons):
            raise ValueError("a missing feature set requires refusal reasons")
        if self.feature_set is None:
            return self
        expected_id = f"feature-set:{self.market_state.state_sha256}"
        if self.feature_set.feature_set_id != expected_id:
            raise ValueError("feature_set_id must be the market-state checksum")
        if self.feature_set.snapshot_id != self.snapshot_id:
            raise ValueError("feature set snapshot_id drifted")
        if self.feature_set.correlation_id != self.correlation_id:
            raise ValueError("feature set correlation_id drifted")
        if self.feature_set.missing_data_state != self.missing_data_state:
            raise ValueError("feature set missing_data_state drifted")
        expected_quality = quality_for(
            self.market_state.sentinel_status,
            self.analysis_permitted,
            self.market_state.tradability,
            self.market_state.features,
        )
        if self.feature_set.quality_state != expected_quality:
            raise ValueError("feature set quality does not match section 3.2")
        expected_uncertainty = _published_uncertainty(
            self.market_state.tradability, self.certainty_multiplier
        )
        if self.feature_set.uncertainty != expected_uncertainty:
            raise ValueError("feature set uncertainty does not match section 3.2")
        return self


def _unique(items: Sequence[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(sorted(items)))


def _reject_blocking(codes: tuple[str, ...]) -> None:
    sorted_unique = codes == tuple(sorted(codes)) and len(codes) == len(
        dict.fromkeys(codes)
    )
    if not sorted_unique or any(code not in INPUT_GATES for code in codes):
        raise FeatureIntegrityError("blocking codes must be sorted input gates")


def tradability_for(code: str) -> Tradability:
    """Tradability of one section 9 rule or one input gate."""
    if code in _GATE_TRADABILITY:
        return _GATE_TRADABILITY[code]
    return select_precedence((code,)).tradability


def select_precedence(active_codes: Sequence[str]) -> PrecedenceRule:
    """Return the earliest section 9 rule whose code is active."""
    unknown = [code for code in sorted(active_codes) if code not in _TABLE_CODES]
    if unknown:
        raise FeatureIntegrityError("unknown precedence codes: " + ", ".join(unknown))
    for rule in PRECEDENCE_TABLE:
        if rule.code == "ACTIVE" or rule.code in active_codes:
            return rule
    raise FeatureIntegrityError("precedence table has no fallback")


def quality_for(
    sentinel: SentinelStatus,
    analysis_permitted: bool,
    tradability: Tradability,
    features: Sequence[FeatureValue],
) -> QualityState:
    """Section 3.2 quality. RED abstain is red; unknown or missing is unknown."""
    if sentinel == "RED" and tradability == "abstain":
        return "red"
    if sentinel == "UNKNOWN" or not analysis_permitted:
        return "unknown"
    # Degraded tradability is not green. Amber is the caution step. The
    # owner can revisit this default.
    if tradability == "degraded":
        return "amber"
    delayed = any("DELAYED_SOURCE" in feature.reason_codes for feature in features)
    degraded = sentinel == "AMBER" or any(
        feature.status == "DEGRADED" for feature in features
    )
    if delayed or degraded:
        return "amber"
    return "green"


def missing_for(
    sentinel: SentinelStatus,
    analysis_permitted: bool,
    features: Sequence[FeatureValue],
) -> MissingDataState:
    """Blueprint section 3.2 missing-data state, measured against the catalog."""
    if sentinel == "UNKNOWN" or not analysis_permitted:
        return "unknown"
    if not any(feature.value is not None for feature in features):
        return "missing"
    valued = {feature.name for feature in features if feature.value is not None}
    catalog_complete = all(name in valued for name in CATALOG_NAMES)
    omitted = any(feature.value is None for feature in features)
    if catalog_complete and not omitted:
        return "none"
    return "partial"


def engine_sha256(config: StateEngineConfig, capability: StreamCapability) -> str:
    """Checksum the engine configuration and the stream capability together."""
    return model_sha256(EngineIdentity(config=config, capability=capability))


def bound_inputs_sha256(
    observations: Sequence[AdmittedObservation],
    snapshot_id: str,
    correlation_id: str,
) -> str:
    """Bind observation bytes to lineage that the body hash does not cover."""
    ranked = tuple(
        sorted(
            observations,
            key=lambda item: (item.stream, item.slot, item.revision, item.record_id),
        )
    )
    lineage = [
        [
            item.stream.source,
            item.stream.canonical_symbol,
            item.stream.record_type,
            item.slot,
            item.revision,
            item.entitlement_policy,
            item.sequence_number,
            str(item.certainty_multiplier),
            item.available_time_utc,
        ]
        for item in ranked
    ]
    payload = [
        inputs_sha256(ranked),
        snapshot_id,
        correlation_id,
        lineage,
    ]
    return hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()


def _at_clock(feature: FeatureValue, as_of: int) -> FeatureValue:
    """Keep a valued feature while its own fresh_until still covers as_of.

    N2: staleness uses that fresh_until, which producers set from the newest
    contributing bar. An older bar in the same window does not stale ATR.
    """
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
            "fresh_until_utc": None,
        }
    )


def _blank_sentinel(feature: FeatureValue) -> FeatureValue:
    return feature.model_copy(
        update={
            "status": "SENTINEL_ABSTAIN",
            "value": None,
            "reason_codes": ("SENTINEL_RED_OR_UNKNOWN",),
            "fresh_until_utc": None,
        }
    )


def _annotate(feature: FeatureValue, code: str) -> FeatureValue:
    return feature.model_copy(
        update={"reason_codes": _unique((*feature.reason_codes, code))}
    )


def repo_entitlement_registry_path() -> Path:
    """Checkout default. An installed copy has no ``config/`` beside it."""
    return Path(__file__).resolve().parents[2] / "config" / "entitlements.yaml"


_registry_path: Path | None = None


def set_entitlement_registry_path(path: Path) -> None:
    """Use this registry until another path is set. Clears the load cache."""
    global _registry_path
    _registry_path = Path(path)
    _load_registered_policies.cache_clear()


def resolve_entitlement_registry_path(path: Path | None = None) -> Path:
    """Explicit argument, then the settings path, then the checkout default."""
    if path is not None:
        return Path(path)
    if _registry_path is not None:
        return _registry_path
    return repo_entitlement_registry_path()


def registered_entitlement_policies(path: Path | None = None) -> frozenset[str]:
    """Policies in the registry file. Missing or empty is an error."""
    return _load_registered_policies(str(resolve_entitlement_registry_path(path)))


@lru_cache(maxsize=8)
def _load_registered_policies(path_str: str) -> frozenset[str]:
    registry_path = Path(path_str)
    if not registry_path.is_file():
        raise FeatureIntegrityError("entitlement-registry-missing")
    text = registry_path.read_text(encoding="utf-8").strip()
    if not text:
        raise FeatureIntegrityError("entitlement-registry-missing")
    registry = load_yaml_model(registry_path, EntitlementRegistry)
    policies = frozenset(record.entitlement_policy for record in registry.records)
    if not policies:
        raise FeatureIntegrityError("entitlement-registry-missing")
    return policies


def _sentinel_block(spec: PreparedState) -> bool:
    if not spec.analysis_permitted or spec.sentinel_status in {"RED", "UNKNOWN"}:
        return True
    return not sentinel_permits_analysis(
        spec.sentinel_status, spec.certainty_multiplier
    )


def _novelty_agrees(decision: NoveltyDecision, feature: FeatureValue | None) -> bool:
    """A missing score abstains. OOD may be recorded without a feature row."""
    if feature is None:
        return decision.status == "OOD_ABSTAIN"
    if decision.status == "OK":
        return feature.value == decision.modified_z and feature.status in {
            "OK",
            "DEGRADED",
        }
    if decision.status == "OOD_ABSTAIN":
        return feature.status == "OOD_ABSTAIN" and feature.value is None
    return False


def _core_available(spec: PreparedState, features: Sequence[FeatureValue]) -> bool:
    if spec.session in {"unknown", "closed"}:
        return False
    by_name = {feature.name: feature for feature in features}
    for name in CORE_FEATURES:
        feature = by_name.get(name)
        if feature is None or not _delayed_core_ok(feature):
            return False
    return _novelty_agrees(spec.novelty, by_name.get(NOVELTY_FEATURE))


def _delayed_core_ok(feature: FeatureValue) -> bool:
    """Rule 3 accepts OK, or DEGRADED whose only reason is a delayed source."""
    if feature.status == "OK":
        return True
    return feature.status == "DEGRADED" and feature.reason_codes == ("DELAYED_SOURCE",)


def _degraded(spec: PreparedState, features: Sequence[FeatureValue]) -> bool:
    if spec.sentinel_status == "AMBER" and not _sentinel_block(spec):
        return True
    for stream in spec.watermark.streams:
        if any(reason in DEGRADED_REASONS for reason in stream.degraded_reasons):
            return True
    for feature in features:
        if feature.status == "DEGRADED":
            return True
        if any(reason in DEGRADED_REASONS for reason in feature.reason_codes):
            return True
        if feature.name not in CORE_FEATURES and feature.status not in {
            "OK",
            "OOD_ABSTAIN",
        }:
            return True
    return False


def _rule_codes(
    spec: PreparedState, features: Sequence[FeatureValue]
) -> tuple[str, ...]:
    codes: list[str] = []
    if _sentinel_block(spec):
        codes.append("SENTINEL_RED_OR_UNKNOWN")
    fresh = spec.primary_fresh_until_utc
    if fresh is None or fresh < spec.as_of_utc:
        codes.append("STALE_PRIMARY")
    if not _core_available(spec, features):
        codes.append("CORE_INPUT_UNAVAILABLE")
    if spec.novelty.status == "OOD_ABSTAIN":
        codes.append("OOD_ABSTAIN")
    if _degraded(spec, features):
        codes.append("DEGRADED")
    return tuple(codes)


def _entitlement(
    features: Sequence[PreparedFeature],
    registry_path: Path | None = None,
) -> tuple[str | None, EntitlementPolicy | None]:
    if not features:
        return None, None
    groups = tuple(
        tuple(dict.fromkeys(sorted(item.entitlement_policies))) for item in features
    )
    if any(not group for group in groups):
        return "ENTITLEMENT_ABSENT", None
    flat = tuple(dict.fromkeys(sorted(policy for group in groups for policy in group)))
    if len(flat) != 1 or any(len(group) != 1 for group in groups):
        return "ENTITLEMENT_MIXED", None
    policy = flat[0]
    if policy not in registered_entitlement_policies(registry_path):
        return "ENTITLEMENT_UNREGISTERED", None
    return None, policy


def _feature_set(
    spec: PreparedState,
    state: MarketState,
    *,
    policy: EntitlementPolicy,
    missing: MissingDataState,
    quality: QualityState,
    uncertainty: Decimal,
) -> FeatureSet:
    values = {
        feature.name: feature.value
        for feature in state.features
        if feature.value is not None and "ENTITLEMENT_MIXED" not in feature.reason_codes
    }
    return FeatureSet(
        schema_version="1.0.0",
        feature_set_id=f"feature-set:{state.state_sha256}",
        correlation_id=spec.correlation_id,
        snapshot_id=spec.snapshot_id,
        feature_version=spec.feature_version,
        feature_values=values,
        created_time_utc=spec.as_of_utc,
        valid_from_utc=spec.as_of_utc,
        valid_until_utc=state.valid_until_utc,
        missing_data_state=missing,
        quality_state=quality,
        entitlement_policy=policy,
        uncertainty=uncertainty,
    )


def _published_uncertainty(tradability: Tradability, certainty: Decimal) -> Decimal:
    if tradability == "abstain":
        return Decimal("1")
    return Decimal("1") - certainty


def assemble_prepared(
    spec: PreparedState, *, entitlement_registry: Path | None = None
) -> StateAssembly:
    """Apply freshness, section 9 precedence, and the section 3.2 FeatureSet map.

    ``derived_entitlement`` is not read. Mixed policies never publish.
    One policy that is not in the configured registry abstains the same way.
    ``entitlement_registry`` overrides the settings path and the checkout default.
    """
    _reject_blocking(spec.blocking_codes)
    adjusted = tuple(
        item.model_copy(update={"feature": _at_clock(item.feature, spec.as_of_utc)})
        for item in spec.features
    )
    names = sorted(item.feature.name for item in adjusted)
    if any(left == right for left, right in zip(names, names[1:], strict=False)):
        raise FeatureIntegrityError("feature names must be unique")
    entitlement_code, policy = _entitlement(adjusted, entitlement_registry)
    blocked = _sentinel_block(spec)
    if blocked:
        published = tuple(
            item.model_copy(update={"feature": _blank_sentinel(item.feature)})
            for item in adjusted
        )
    elif entitlement_code in {"ENTITLEMENT_MIXED", "ENTITLEMENT_UNREGISTERED"}:
        published = tuple(
            item.model_copy(
                update={"feature": _annotate(item.feature, entitlement_code)}
            )
            for item in adjusted
        )
    else:
        published = adjusted
    if spec.blocking_codes and not blocked:
        precedence = spec.blocking_codes[0]
        tradability = tradability_for(precedence)
    else:
        rule = select_precedence(
            _rule_codes(spec, tuple(item.feature for item in published))
        )
        precedence = rule.code
        tradability = rule.tradability
        if entitlement_code is not None and not blocked:
            precedence = entitlement_code
            tradability = tradability_for(entitlement_code)
    features = tuple(sorted((item.feature for item in published), key=lambda f: f.name))
    valued_fresh = [
        feature.fresh_until_utc
        for feature in features
        if feature.value is not None and feature.fresh_until_utc is not None
    ]
    valid_until = min(valued_fresh) if valued_fresh else spec.as_of_utc
    missing = missing_for(spec.sentinel_status, spec.analysis_permitted, features)
    uncertainty = _published_uncertainty(tradability, spec.certainty_multiplier)
    quality = quality_for(
        spec.sentinel_status, spec.analysis_permitted, tradability, features
    )
    state = build_market_state(
        feature_version=spec.feature_version,
        config_sha256=spec.config_sha256,
        as_of_utc=spec.as_of_utc,
        primary_symbol=spec.primary_symbol,
        session=spec.session,
        watermark=spec.watermark,
        sentinel_status=spec.sentinel_status,
        tradability=tradability,
        abstain_reasons=(precedence,) if tradability == "abstain" else (),
        features=features,
        valid_until_utc=valid_until,
        registry_revisions=_unique(spec.registry_revisions),
        inputs_sha256=spec.inputs_sha256,
    )
    publish = (
        policy is not None and entitlement_code is None and not spec.blocking_codes
    )
    feature_set = None
    if publish:
        feature_set = _feature_set(
            spec,
            state,
            policy=policy,
            missing=missing,
            quality=quality,
            uncertainty=uncertainty,
        )
        refusal: tuple[str, ...] = ()
    else:
        refusal = _unique((entitlement_code or precedence,))
    return StateAssembly(
        market_state=state,
        feature_set=feature_set,
        missing_data_state=missing,
        refusal_reasons=refusal,
        precedence_code=precedence,
        snapshot_id=spec.snapshot_id,
        correlation_id=spec.correlation_id,
        analysis_permitted=spec.analysis_permitted,
        certainty_multiplier=spec.certainty_multiplier,
    )


def _visible(request: StateRequest) -> tuple[AdmittedObservation, ...]:
    visible = tuple(
        observation
        for observation in request.observations
        if observation.available_time_utc <= request.as_of_utc
        and observation.event_time_utc <= request.as_of_utc
    )
    return tuple(
        sorted(
            visible,
            key=lambda item: (item.slot, item.revision, item.record_id),
        )
    )


def _live(
    observations: Sequence[AdmittedObservation],
) -> tuple[AdmittedObservation, ...]:
    """Keep one body per slot. A later revision replaces the earlier body."""
    grouped: dict[tuple[StreamKey, int], list[AdmittedObservation]] = {}
    for observation in observations:
        grouped.setdefault((observation.stream, observation.slot), []).append(
            observation
        )
    chosen: list[AdmittedObservation] = []
    for key in sorted(grouped):
        group = grouped[key]
        if len(group) == 1:
            chosen.append(group[0])
            continue
        bars = [item.body for item in group if isinstance(item.body, Bar)]
        if len(bars) == len(group):
            intervals = {(bar.start_time_utc, bar.end_time_utc) for bar in bars}
            if len(intervals) != 1:
                raise FeatureIntegrityError(
                    "corrected bar must preserve start/end interval"
                )
        ranked = sorted(
            group,
            key=lambda item: (
                item.revision,
                item.available_time_utc,
                item.sequence_number,
                item.record_id,
            ),
        )
        winner = ranked[-1]
        if "correction" not in winner.classifications:
            raise FeatureIntegrityError("duplicate slot without a correction")
        chosen.append(winner)
    return tuple(chosen)


def _dominant_sentinel(
    request: StateRequest, observations: Sequence[AdmittedObservation]
) -> tuple[SentinelStatus, bool, Decimal]:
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
    certainties = [
        request.certainty_multiplier,
        *(item.certainty_multiplier for item in observations),
    ]
    return status, permitted, min(certainties)


def _watermark(
    observations: Sequence[AdmittedObservation],
    as_of: int,
    facts: Sequence[StreamAdmissionFacts],
) -> FeatureWatermark:
    grouped: dict[StreamKey, list[AdmittedObservation]] = {}
    for observation in observations:
        grouped.setdefault(observation.stream, []).append(observation)
    known = {item.stream: item for item in facts}
    streams: list[StreamWatermark] = []
    stream_keys = tuple(dict.fromkeys(sorted((*grouped, *known))))
    for stream in stream_keys:
        items = grouped.get(stream, [])
        fact = known.get(stream)
        reasons = list(fact.degraded_reasons) if fact is not None else []
        if any(item.ingest_gap for item in items) and "INGEST_GAP" not in reasons:
            reasons.append("INGEST_GAP")
        if items:
            last = max(
                items,
                key=lambda item: (
                    item.available_time_utc,
                    item.sequence_number,
                    item.slot,
                ),
            )
            last_available: int | None = last.available_time_utc
            last_sequence: int | None = last.sequence_number
            count = len(items)
        else:
            last_available = None
            last_sequence = None
            count = 0
        streams.append(
            StreamWatermark(
                stream=stream,
                last_available_time_utc=last_available,
                last_sequence_number=last_sequence,
                observation_count=count,
                log_revision=0 if fact is None else fact.log_revision,
                degraded_reasons=_unique(reasons),
                missing_body_count=0 if fact is None else fact.missing_body_count,
                dropped_correction_count=(
                    0 if fact is None else fact.dropped_correction_count
                ),
                dropped_unadmitted_correction_count=(
                    0 if fact is None else fact.dropped_unadmitted_correction_count
                ),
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
) -> str | None:
    if request.capability.stream.record_type != "bar":
        return "STREAM_MISMATCH"
    if not visible:
        return None
    if any(item.stream != request.capability.stream for item in visible):
        return "STREAM_MISMATCH"
    if any(not isinstance(item.body, Bar) for item in visible):
        return "STREAM_MISMATCH"
    symbol = request.config.primary_symbol
    if request.capability.stream.canonical_symbol != symbol or any(
        item.stream.canonical_symbol != symbol for item in visible
    ):
        return "SYMBOL_MISMATCH"
    return None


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
    fresh = None if newest is None else fresh_until(newest, capability)
    reasons = list(decision.reason_codes)
    status: FeatureStatus = decision.status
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


def _newest(observations: Sequence[AdmittedObservation]) -> AdmittedObservation | None:
    if not observations:
        return None
    return max(
        observations,
        key=lambda item: (
            item.available_time_utc,
            item.event_time_utc,
            item.sequence_number,
            item.slot,
            item.revision,
            item.record_id,
        ),
    )


def assemble_replay(
    request: StateRequest,
    bindings: FeatureBindings,
    *,
    entitlement_registry: Path | None = None,
    diagnostic: bool = False,
) -> StateAssembly:
    """Replay visible bars through price structure, novelty, and assembly.

    Observations later than ``as_of_utc`` are ignored. A correction replaces
    its slot once its availability is reached. The same visible prefix matches
    whether it arrives alone or inside a longer tuple. Diagnostic replay can
    inspect legacy bodies. Its output is for offline inspection only.
    """
    visible = _visible(request)
    if not diagnostic:
        visible = require_committed_provenance(visible)
    visible = _live(visible)
    status, permitted, certainty = _dominant_sentinel(request, visible)
    watermark = _watermark(visible, request.as_of_utc, request.admission_facts)
    newest = _newest(visible)
    snapshot_id = request.snapshot_id if newest is None else newest.snapshot_id
    correlation_id = request.correlation_id if newest is None else newest.correlation_id
    identity = dict(
        feature_version=request.config.feature_version,
        config_sha256=engine_sha256(request.config, request.capability),
        as_of_utc=request.as_of_utc,
        primary_symbol=request.config.primary_symbol,
        session=request.config.session,
        watermark=watermark,
        sentinel_status=status,
        analysis_permitted=permitted,
        certainty_multiplier=certainty,
        inputs_sha256=bound_inputs_sha256(visible, snapshot_id, correlation_id),
        registry_revisions=request.registry_revisions,
        snapshot_id=snapshot_id,
        correlation_id=correlation_id,
        derived_entitlement=request.derived_entitlement,
    )
    blocking = _blocking(request, visible)
    if blocking is not None or not visible:
        decision = (
            evaluate_novelty((), request.config.novelty)
            if not visible
            else _not_scored("NOT_EVALUATED")
        )
        primary_fresh = None
        if visible:
            primary_fresh = fresh_until(
                max(item.event_time_utc for item in visible), request.capability
            )
        return assemble_prepared(
            PreparedState(
                features=(),
                novelty=decision,
                primary_fresh_until_utc=primary_fresh,
                blocking_codes=() if blocking is None else (blocking,),
                **identity,
            ),
            entitlement_registry=entitlement_registry,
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
    prepared = tuple(
        PreparedFeature(feature=feature, entitlement_policies=policies)
        for feature in price.features
    )
    prepared = (
        *prepared,
        PreparedFeature(
            feature=_novelty_feature(decision, visible, request.capability),
            entitlement_policies=policies,
        ),
    )
    primary_fresh = fresh_until(
        max(item.event_time_utc for item in visible), request.capability
    )
    return assemble_prepared(
        PreparedState(
            features=prepared,
            novelty=decision,
            primary_fresh_until_utc=primary_fresh,
            **identity,
        ),
        entitlement_registry=entitlement_registry,
    )


@dataclass(frozen=True)
class StateAssemblyNode:
    """Pure replay node. Only offline diagnostics may use legacy bodies."""

    bindings: FeatureBindings
    node_id: str = "state_assembly"
    dependencies: tuple[str, ...] = ("state_request",)
    entitlement_registry: Path | None = None
    diagnostic: bool = False

    def evaluate(self, inputs: Mapping[str, CeresBaseModel]) -> StateAssembly:
        request = inputs["state_request"]
        if not isinstance(request, StateRequest):
            raise FeatureIntegrityError("state_request has an invalid model")
        return assemble_replay(
            request,
            self.bindings,
            entitlement_registry=self.entitlement_registry,
            diagnostic=self.diagnostic,
        )

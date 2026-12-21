"""Synthetic OOD novelty and MarketState/FeatureSet assembly regressions."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from functools import partial
from pathlib import Path

import pytest
from p2_features_fixtures import make_config, make_disposition, make_storage_record
from pydantic import ValidationError

from ceres_contracts.contracts import Bar, PriceValue
from ceres_contracts.storage_contracts import value_body_digest
from ceres_features.bindings import FeatureBindings
from ceres_features.catalog import FEATURE_CATALOG, validate_catalog
from ceres_features.config import StreamCapability
from ceres_features.dag import FeatureDAG, RootNode
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    FeatureValue,
    FeatureWatermark,
    QuoteObservation,
    StreamKey,
)
from ceres_features.ood import (
    MODIFIED_Z_CONSISTENCY,
    OOD_FEATURE_SPEC,
    PUBLISHED_QUANTUM,
    BarPoint,
    NoveltyConfig,
    NoveltyDecision,
    evaluate_novelty,
    modified_z_score,
    publish_score,
    sample_median,
)
from ceres_features.price_structure import (
    PriceInputs,
    PriceStructureConfig,
    evaluate_price_structure,
)
from ceres_features.state_engine import (
    PRECEDENCE_TABLE,
    DerivedDataEntitlement,
    PreparedFeature,
    PreparedState,
    StateAssemblyNode,
    StateEngineConfig,
    StateRequest,
    StreamAdmissionFacts,
    assemble_prepared,
    engine_sha256,
    select_precedence,
)
from ceres_features.state_engine import assemble_replay as assemble_verified_replay
from ceres_features.watermark import admit
from ceres_registry import load_registry

# Legacy synthetic histories exercise offline diagnostics.
assemble_replay = partial(assemble_verified_replay, diagnostic=True)

pytestmark = [
    pytest.mark.__getattr__("P2-FEATURES-11"),
    pytest.mark.__getattr__("P2-FEATURES-12"),
]
ROOT = Path(__file__).parents[1]
NS = 1_000_000_000
STEP = 300 * NS
KEY = StreamKey(source="synthetic", canonical_symbol="SPY", record_type="bar")
POLICY = "entitlement:fred-risk-free"
OTHER = "entitlement:benzinga-human-only"
DERIVED = "entitlement:synthetic-derived"
UNREGISTERED = "entitlement:does-not-exist"


def at(day: str, clock: str) -> int:
    from zoneinfo import ZoneInfo

    from ceres_registry.timeutil import local_to_utc_ns

    return local_to_utc_ns(
        dt.date.fromisoformat(day), clock, ZoneInfo("America/New_York")
    )


def novelty_config(limit: str = "0.6745", minimum: int = 5) -> NoveltyConfig:
    return NoveltyConfig(minimum_samples=minimum, abs_modified_z_limit=Decimal(limit))


def points(values: tuple[int, ...], start: int = 0) -> tuple[BarPoint, ...]:
    return tuple(
        BarPoint(bar_index=start + index, value=Decimal(value))
        for index, value in enumerate(values)
    )


def test_spec_records_the_novelty_definition() -> None:
    validate_catalog((OOD_FEATURE_SPEC,))
    assert OOD_FEATURE_SPEC.name == "ood.modified_z"
    assert OOD_FEATURE_SPEC.group == "ood"


def test_current_bar_is_excluded_from_the_reference() -> None:
    config = novelty_config()
    series = points((1, 2, 3, 4, 5, 4))
    decision = evaluate_novelty(series, config)
    reference = tuple(point.value for point in series[:-1])
    expected = (
        MODIFIED_Z_CONSISTENCY
        * (series[-1].value - sample_median(reference))
        / sample_median(
            tuple(abs(value - sample_median(reference)) for value in reference)
        )
    )
    assert decision.status == "OK"
    assert decision.current_excluded is True
    assert decision.current_bar_index == 5
    assert decision.reference_count == 5
    assert decision.modified_z == expected.quantize(PUBLISHED_QUANTUM)
    inclusive = modified_z_score(
        series[-1].value, tuple(point.value for point in series)
    )
    assert inclusive != decision.modified_z
    assert evaluate_novelty(tuple(reversed(series)), config) == decision


def test_minimum_sample_uses_prior_bars_only() -> None:
    config = novelty_config(minimum=5)
    short = evaluate_novelty(points((1, 2, 3, 4, 5)), config)
    assert short.status == "INSUFFICIENT_DATA"
    assert short.reason_codes == ("INSUFFICIENT_HISTORY",)
    assert short.modified_z is None
    assert short.reference_count == 4
    assert short.current_excluded is True
    ready = evaluate_novelty(points((1, 2, 3, 4, 5, 3)), config)
    assert ready.status == "OK"
    assert ready.reference_count == 5


def test_unknown_novelty_has_no_score_for_gaps_and_empty_input() -> None:
    empty = evaluate_novelty((), novelty_config(minimum=1))
    assert empty.reason_codes == ("INSUFFICIENT_HISTORY",)
    assert empty.current_bar_index is None
    assert empty.current_excluded is False
    gapped = evaluate_novelty(
        (
            BarPoint(bar_index=0, value=Decimal(1)),
            BarPoint(bar_index=2, value=Decimal(1)),
        ),
        novelty_config(minimum=1, limit="1"),
    )
    assert gapped.reason_codes == ("BAR_INDEX_GAP",)
    assert gapped.modified_z is None
    with pytest.raises(FeatureIntegrityError):
        evaluate_novelty(
            (
                BarPoint(bar_index=1, value=Decimal(1)),
                BarPoint(bar_index=1, value=Decimal(2)),
            ),
            novelty_config(minimum=1),
        )


def test_zero_dispersion_and_limit_boundary() -> None:
    inside = evaluate_novelty(points((1, 1, 1, 1)), novelty_config(minimum=3))
    assert inside.status == "OK"
    assert inside.modified_z == Decimal("0")
    assert inside.reason_codes == ("ZERO_MAD_EXACT_MATCH",)
    outside = evaluate_novelty(points((1, 1, 1, 2)), novelty_config(minimum=3))
    assert outside.status == "OOD_ABSTAIN"
    assert outside.reason_codes == ("OOD_ZERO_DISPERSION_SHIFT",)
    assert outside.modified_z is None
    on_limit = evaluate_novelty(points((1, 2, 3, 4, 5, 4)), novelty_config())
    assert on_limit.status == "OK"
    assert on_limit.modified_z == Decimal("0.6745")
    beyond = evaluate_novelty(
        points((1, 2, 3, 4, 5, 4)), novelty_config(limit="0.6744")
    )
    assert beyond.status == "OOD_ABSTAIN"
    assert beyond.reason_codes == ("OUT_OF_DISTRIBUTION",)
    assert beyond.modified_z == Decimal("0.6745")


def test_precedence_table_is_total_and_earlier_rules_win() -> None:
    assert [rule.rank for rule in PRECEDENCE_TABLE] == list(
        range(1, len(PRECEDENCE_TABLE) + 1)
    )
    assert len({rule.code for rule in PRECEDENCE_TABLE}) == len(PRECEDENCE_TABLE)
    assert select_precedence(()).code == "ACTIVE"
    codes = [rule.code for rule in PRECEDENCE_TABLE if rule.code != "ACTIVE"]
    for higher, lower in zip(codes, codes[1:], strict=False):
        assert select_precedence((lower, higher)).code == higher
        assert select_precedence((lower, higher)).tradability == (
            select_precedence((higher,)).tradability
        )
    with pytest.raises(FeatureIntegrityError):
        select_precedence(("NOT_A_RULE",))


def watermark(as_of: int = 100) -> FeatureWatermark:
    return FeatureWatermark(
        as_of_utc=as_of,
        source_watermarks={"synthetic": as_of},
        streams=(),
    )


def feature(
    name: str,
    number: str | None,
    status: str = "OK",
    fresh: int | None = 1_000,
    reasons: tuple[str, ...] = (),
) -> FeatureValue:
    return FeatureValue(
        name=name,
        status=status,
        value=None if number is None else Decimal(number),
        reason_codes=reasons,
        fresh_until_utc=None if number is None else fresh,
    )


def accepted_novelty() -> NoveltyDecision:
    return NoveltyDecision(
        status="OK",
        modified_z=Decimal("0"),
        reference_count=8,
        current_bar_index=8,
        current_excluded=True,
    )


def carried(
    name: str,
    number: str | None,
    *,
    status: str = "OK",
    policies: tuple[str, ...] = (POLICY,),
    fresh: int | None = 1_000,
    reasons: tuple[str, ...] = (),
    required: bool = False,
    oldest: int | None = None,
) -> PreparedFeature:
    del required, oldest
    return PreparedFeature(
        feature=feature(name, number, status, fresh, reasons),
        entitlement_policies=policies,
    )


def prepared(**updates: object) -> PreparedState:
    spec = PreparedState(
        config_sha256="a" * 64,
        as_of_utc=100,
        primary_symbol="SPY",
        session="rth",
        watermark=watermark(),
        sentinel_status="GREEN",
        analysis_permitted=True,
        certainty_multiplier=Decimal("1"),
        features=(
            carried("ood.modified_z", "0"),
            carried("price.atr_14", "1.5"),
            carried("price.true_range", "1"),
        ),
        novelty=accepted_novelty(),
        inputs_sha256="b" * 64,
        registry_revisions=("calendar:b",),
        snapshot_id="snapshot:test",
        correlation_id="corr:test",
        primary_fresh_until_utc=1_000,
    )
    if not updates:
        return spec
    return spec.model_copy(update=updates)


def test_feature_set_propagates_ids_and_omits_valueless_features() -> None:
    result = assemble_prepared(prepared())
    assert result.precedence_code == "ACTIVE"
    assert result.market_state.tradability == "active"
    assert result.feature_set is not None
    assert result.feature_set.snapshot_id == "snapshot:test"
    assert result.feature_set.correlation_id == "corr:test"
    assert result.snapshot_id == result.feature_set.snapshot_id
    assert result.feature_set.feature_set_id == (
        f"feature-set:{result.market_state.state_sha256}"
    )
    assert result.feature_set.uncertainty == Decimal("0")
    assert result.missing_data_state == "partial"
    assert set(result.feature_set.feature_values) == {
        "ood.modified_z",
        "price.atr_14",
        "price.true_range",
    }
    again = assemble_prepared(prepared())
    assert again.market_state.state_sha256 == result.market_state.state_sha256
    assert again.feature_set is not None
    assert again.feature_set.feature_set_id == result.feature_set.feature_set_id
    optional = carried(
        "price.yz_sigma_ann",
        None,
        status="INSUFFICIENT_DATA",
        fresh=None,
        reasons=("WARM_UP",),
    )
    partial = assemble_prepared(prepared(features=(*prepared().features, optional)))
    assert partial.precedence_code == "DEGRADED"
    assert partial.missing_data_state == "partial"
    assert partial.feature_set is not None
    assert partial.market_state.tradability == "degraded"
    assert partial.feature_set.quality_state == "amber"
    assert "price.yz_sigma_ann" not in partial.feature_set.feature_values
    moved = assemble_prepared(
        prepared(snapshot_id="snapshot:other", correlation_id="corr:other")
    )
    assert moved.feature_set is not None
    assert moved.feature_set.snapshot_id == "snapshot:other"
    assert moved.feature_set.correlation_id == "corr:other"
    assert moved.market_state.state_sha256 == result.market_state.state_sha256
    assert moved.feature_set.feature_set_id == result.feature_set.feature_set_id


def test_state_checksum_is_stable_under_input_sequence() -> None:
    forward = prepared()
    backward = prepared(
        features=tuple(reversed(forward.features)),
        registry_revisions=("calendar:b", "calendar:a"),
    )
    other = prepared(registry_revisions=("calendar:a", "calendar:b"))
    left = assemble_prepared(backward)
    right = assemble_prepared(other)
    assert left.market_state.registry_revisions == ("calendar:a", "calendar:b")
    assert left.market_state.state_sha256 == right.market_state.state_sha256
    changed = assemble_prepared(prepared(session="gth"))
    assert changed.market_state.state_sha256 != left.market_state.state_sha256


def test_atr_stays_accepted_when_only_the_oldest_bar_is_old() -> None:
    as_of = 1_000_000
    fresh = carried(
        "price.atr_14",
        "1.25",
        required=True,
        oldest=1,
        fresh=as_of + 5,
    )
    score = carried("ood.modified_z", "0", fresh=as_of + 5)
    span = carried("price.true_range", "1", fresh=as_of + 5)
    result = assemble_prepared(
        prepared(
            as_of_utc=as_of,
            watermark=watermark(as_of),
            primary_fresh_until_utc=as_of + 5,
            features=(fresh, score, span),
        )
    )
    atr = next(
        item for item in result.market_state.features if item.name == "price.atr_14"
    )
    assert atr.status == "OK"
    assert atr.value == Decimal("1.25")
    assert result.precedence_code == "ACTIVE"
    assert result.feature_set is not None
    assert result.feature_set.feature_values["price.atr_14"] == Decimal("1.25")
    stale = assemble_prepared(
        prepared(
            features=(
                carried("price.atr_14", "1.25", required=True, fresh=50),
                carried("ood.modified_z", "0"),
                carried("price.true_range", "1"),
            )
        )
    )
    assert stale.precedence_code == "CORE_INPUT_UNAVAILABLE"
    assert stale.feature_set is not None
    assert "price.atr_14" not in stale.feature_set.feature_values


def test_unknown_and_extreme_novelty_abstain_without_dropping_other_values() -> None:
    unknown = assemble_prepared(
        prepared(
            novelty=NoveltyDecision(
                status="INSUFFICIENT_DATA",
                reason_codes=("NOVELTY_UNKNOWN",),
                reference_count=1,
                current_bar_index=1,
                current_excluded=True,
            ),
            features=(
                carried(
                    "ood.modified_z",
                    None,
                    status="INSUFFICIENT_DATA",
                    fresh=None,
                    reasons=("NOVELTY_UNKNOWN",),
                ),
                carried("price.atr_14", "1.5", required=True),
                carried("price.true_range", "1"),
            ),
        )
    )
    assert unknown.precedence_code == "CORE_INPUT_UNAVAILABLE"
    assert unknown.market_state.tradability == "abstain"
    assert unknown.missing_data_state == "partial"
    assert unknown.feature_set is not None
    assert unknown.feature_set.feature_values["price.atr_14"] == Decimal("1.5")
    assert "ood.modified_z" not in unknown.feature_set.feature_values
    extreme = assemble_prepared(
        prepared(
            novelty=NoveltyDecision(
                status="OOD_ABSTAIN",
                modified_z=Decimal("4"),
                reason_codes=("OUT_OF_DISTRIBUTION",),
                reference_count=8,
                current_bar_index=8,
                current_excluded=True,
            ),
            features=(
                carried(
                    "ood.modified_z",
                    None,
                    status="OOD_ABSTAIN",
                    fresh=None,
                    reasons=("OUT_OF_DISTRIBUTION",),
                ),
                carried("price.atr_14", "1.5", required=True),
                carried("price.true_range", "1"),
            ),
        )
    )
    assert extreme.precedence_code == "OOD_ABSTAIN"
    assert extreme.market_state.sentinel_status == "GREEN"
    assert extreme.feature_set is not None
    assert extreme.feature_set.quality_state == "green"
    assert extreme.feature_set.uncertainty == Decimal("1")
    assert "ood.modified_z" not in extreme.feature_set.feature_values


def test_required_warm_up_abstains_and_optional_warm_up_does_not() -> None:
    required = assemble_prepared(
        prepared(
            features=(
                carried("ood.modified_z", "0"),
                carried(
                    "price.atr_14",
                    None,
                    status="INSUFFICIENT_DATA",
                    required=True,
                    fresh=None,
                    reasons=("WARM_UP",),
                ),
            )
        )
    )
    assert required.precedence_code == "CORE_INPUT_UNAVAILABLE"
    assert required.market_state.tradability == "abstain"
    optional = assemble_prepared(prepared())
    assert optional.precedence_code == "ACTIVE"
    gap = assemble_prepared(
        prepared(
            features=(
                *prepared().features,
                carried(
                    "price.yz_sigma_ann",
                    None,
                    status="SEQUENCE_GAP",
                    fresh=None,
                    reasons=("INGEST_GAP",),
                ),
            )
        )
    )
    assert gap.precedence_code == "DEGRADED"
    assert gap.market_state.tradability == "degraded"
    degraded = assemble_prepared(
        prepared(
            features=(
                carried(
                    "ood.modified_z",
                    "0",
                    status="DEGRADED",
                    reasons=("DELAYED_SOURCE",),
                ),
                carried("price.atr_14", "1.5", required=True),
                carried("price.true_range", "1"),
            )
        )
    )
    assert degraded.precedence_code == "DEGRADED"
    assert degraded.feature_set is not None
    assert degraded.feature_set.quality_state == "amber"
    assert degraded.missing_data_state == "partial"
    red = assemble_prepared(
        prepared(sentinel_status="RED", certainty_multiplier=Decimal("0"))
    )
    assert red.precedence_code == "SENTINEL_RED_OR_UNKNOWN"
    assert red.feature_set is not None
    assert red.feature_set.quality_state == "red"
    assert red.feature_set.uncertainty == Decimal("1")
    assert red.feature_set.feature_values == {}
    assert all(
        item.status == "SENTINEL_ABSTAIN"
        and item.value is None
        and item.reason_codes == ("SENTINEL_RED_OR_UNKNOWN",)
        for item in red.market_state.features
    )


def test_mixed_entitlements_stay_refused_when_a_derived_row_is_supplied() -> None:
    mixed = prepared(
        features=(
            carried("ood.modified_z", "0", policies=(POLICY, OTHER)),
            carried("price.atr_14", "1.5", required=True, policies=(POLICY,)),
        )
    )
    refused = assemble_prepared(mixed)
    assert refused.feature_set is None
    assert refused.precedence_code == "ENTITLEMENT_MIXED"
    assert refused.refusal_reasons == ("ENTITLEMENT_MIXED",)
    assert refused.market_state.tradability == "abstain"
    atr = next(
        item for item in refused.market_state.features if item.name == "price.atr_14"
    )
    assert atr.value == Decimal("1.5")
    assert "ENTITLEMENT_MIXED" in atr.reason_codes
    for row in (
        DerivedDataEntitlement(
            entitlement_policy="entitlement:does-not-exist",
            data_classification="derived",
        ),
        DerivedDataEntitlement(
            entitlement_policy=POLICY, data_classification="derived"
        ),
        DerivedDataEntitlement(
            entitlement_policy=DERIVED, data_classification="normalized"
        ),
    ):
        still_refused = assemble_prepared(
            mixed.model_copy(update={"derived_entitlement": row})
        )
        assert still_refused.feature_set is None
        assert still_refused.market_state.state_sha256 == (
            refused.market_state.state_sha256
        )
    single = assemble_prepared(
        prepared(
            derived_entitlement=DerivedDataEntitlement(
                entitlement_policy=DERIVED, data_classification="derived"
            )
        )
    )
    assert single.feature_set is not None
    assert single.feature_set.entitlement_policy == POLICY


def test_unregistered_entitlement_abstains_like_mixed() -> None:
    refused = assemble_prepared(
        prepared(
            features=tuple(
                carried(item.feature.name, _number(item), policies=(UNREGISTERED,))
                for item in prepared().features
            )
        )
    )
    assert refused.feature_set is None
    assert refused.precedence_code == "ENTITLEMENT_UNREGISTERED"
    assert refused.refusal_reasons == ("ENTITLEMENT_UNREGISTERED",)
    assert refused.market_state.tradability == "abstain"
    assert "ENTITLEMENT_UNREGISTERED" in refused.market_state.features[0].reason_codes


def _number(item: PreparedFeature) -> str | None:
    if item.feature.value is None:
        return None
    return format(item.feature.value, "f")


def test_absent_entitlement_and_duplicate_names_are_refused() -> None:
    absent = assemble_prepared(
        prepared(features=(carried("price.atr_14", "1.5", required=True, policies=()),))
    )
    assert absent.feature_set is None
    assert "ENTITLEMENT_ABSENT" in absent.refusal_reasons
    with pytest.raises(FeatureIntegrityError):
        assemble_prepared(
            prepared(
                features=(
                    carried("price.atr_14", "1.5", required=True),
                    carried("price.atr_14", "2"),
                )
            )
        )
    with pytest.raises(ValidationError):
        NoveltyConfig(minimum_samples=1, abs_modified_z_limit=Decimal("0"))


def price_config() -> PriceStructureConfig:
    return PriceStructureConfig(
        atr_fast_period=2,
        atr_slow_period=14,
        orb_bars=1,
        bar_duration_ns=STEP,
        buffer_atr_mult=Decimal("0.1"),
    )


def bar(index: int, start: int) -> Bar:
    end = start + STEP
    prices = []
    for number in (100, 102 + index, 99, 100):
        prices.append(
            PriceValue(
                schema_version="1.0.0",
                value=Decimal(number),
                tick_size=Decimal("0.01"),
                multiplier=Decimal("1"),
                currency="USD",
            )
        )
    return Bar(
        schema_version="1.0.0",
        bar_id=f"bar:{index}",
        instrument_id="synthetic:1",
        start_time_utc=start,
        end_time_utc=end,
        event_time_utc=end,
        received_time_utc=end,
        available_time_utc=end,
        open=prices[0],
        high=prices[1],
        low=prices[2],
        close=prices[3],
        volume=Decimal("0"),
        source=KEY.source,
        sequence_number=index + 1,
    )


def observation(index: int, body: Bar, **changes: object) -> AdmittedObservation:
    data: dict[str, object] = dict(
        stream=KEY,
        slot=index,
        record_id=body.bar_id,
        revision=0,
        sequence_number=index + 1,
        event_time_utc=body.event_time_utc,
        available_time_utc=body.available_time_utc,
        correlation_id="corr:bar",
        entitlement_policy=POLICY,
        snapshot_id=f"snapshot:{index}",
        classifications=("accepted",),
        certainty_multiplier=Decimal("1"),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=body,
    )
    data.update(changes)
    return AdmittedObservation(**data)


def entries(count: int = 16) -> tuple[AdmittedObservation, ...]:
    start = at("2027-03-08", "09:30")
    return tuple(
        observation(index, bar(index, start + index * STEP)) for index in range(count)
    )


@pytest.fixture(scope="module")
def bindings() -> FeatureBindings:
    return FeatureBindings(load_registry())


def request_for(
    observations: tuple[AdmittedObservation, ...],
    as_of: int,
    bindings: FeatureBindings,
    *,
    max_age_ns: int = 1,
    **changes: object,
) -> StateRequest:
    session = bindings.session_at("SPY", as_of).value
    calendar = bindings.calendar("SPY", as_of).value
    assert session is not None
    assert calendar is not None
    capability = StreamCapability(stream=KEY, max_age_ns=max_age_ns)
    config = StateEngineConfig(
        primary_symbol="SPY",
        session=session,
        novelty=novelty_config(limit="3", minimum=10),
        price=price_config(),
    )
    data: dict[str, object] = dict(
        as_of_utc=as_of,
        config=config,
        capability=capability,
        observations=observations,
        sentinel_status="GREEN",
        analysis_permitted=True,
        certainty_multiplier=Decimal("1"),
        snapshot_id="snapshot:replay",
        correlation_id="corr:replay",
        registry_revisions=(calendar.document.revision_id,),
    )
    data.update(changes)
    return StateRequest(**data)


def test_replay_keeps_atr_14_fresh_and_matches_direct_price(
    bindings: FeatureBindings,
) -> None:
    observed = entries()
    moment = observed[-1].available_time_utc
    result = assemble_replay(request_for(observed, moment, bindings), bindings)
    direct = evaluate_price_structure(
        PriceInputs(
            as_of_utc=moment,
            capability=StreamCapability(stream=KEY, max_age_ns=1),
            config=price_config(),
            observations=observed,
        ),
        bindings,
    )
    atr = next(
        item for item in result.market_state.features if item.name == "price.atr_14"
    )
    direct_atr = next(item for item in direct.features if item.name == "price.atr_14")
    oldest = min(item.event_time_utc for item in observed)
    assert oldest + 1 < moment
    assert atr.status == "OK"
    assert atr.value == direct_atr.value
    assert atr.fresh_until_utc == observed[-1].event_time_utc + 1
    # Opening-range features age from their own newest bar. ATR does not.
    assert result.precedence_code == "DEGRADED"
    aged = {
        item.name
        for item in result.market_state.features
        if item.status == "STALE_INPUT"
    }
    assert "price.orb_high" in aged
    assert "price.atr_14" not in aged
    assert result.feature_set is not None
    assert result.feature_set.snapshot_id == observed[-1].snapshot_id
    assert result.feature_set.correlation_id == observed[-1].correlation_id
    assert result.feature_set.feature_set_id == (
        f"feature-set:{result.market_state.state_sha256}"
    )
    assert result.feature_set.valid_until_utc >= moment
    assert result.feature_set.feature_values["price.atr_14"] == atr.value
    assert result.feature_set.feature_values["ood.modified_z"] == Decimal("0")
    assert result.feature_set.entitlement_policy == POLICY
    longer = request_for(observed, moment, bindings)
    wider = longer.model_copy(
        update={"capability": StreamCapability(stream=KEY, max_age_ns=5)}
    )
    # Capability is also inside the hashed identity via engine_sha256.
    assert engine_sha256(longer.config, longer.capability) != engine_sha256(
        wider.config, wider.capability
    )
    widened = assemble_replay(wider, bindings)
    widened_atr = next(
        item for item in widened.market_state.features if item.name == "price.atr_14"
    )
    assert widened_atr.status == "OK"
    assert widened.market_state.state_sha256 != result.market_state.state_sha256
    covered = assemble_replay(
        request_for(observed, moment, bindings, max_age_ns=16 * STEP), bindings
    )
    assert covered.precedence_code == "DEGRADED"
    assert covered.missing_data_state == "partial"
    covered_atr = next(
        item for item in covered.market_state.features if item.name == "price.atr_14"
    )
    assert covered_atr.status == "OK"
    assert covered_atr.value == atr.value


def test_incremental_replay_matches_batch_and_ignores_future_bars(
    bindings: FeatureBindings,
) -> None:
    observed = entries()
    fast = FeatureDAG(
        [RootNode("state_request"), StateAssemblyNode(bindings, diagnostic=True)]
    )
    for count in range(1, len(observed) + 1):
        prefix = observed[:count]
        moment = prefix[-1].available_time_utc
        alone = request_for(prefix, moment, bindings)
        hidden_future = request_for(observed, moment, bindings)
        shuffled = request_for(tuple(reversed(prefix)), moment, bindings)
        direct = assemble_replay(alone, bindings)
        assert assemble_replay(hidden_future, bindings) == direct
        assert assemble_replay(shuffled, bindings).market_state.state_sha256 == (
            direct.market_state.state_sha256
        )
        incremental = fast.stabilize(
            {"state_request": alone}, as_of_utc=alone.as_of_utc
        )
        cold = FeatureDAG(
            [RootNode("state_request"), StateAssemblyNode(bindings, diagnostic=True)]
        ).stabilize({"state_request": alone}, as_of_utc=alone.as_of_utc, cutoff=False)
        assert (
            incremental.canonical_bytes["state_assembly"]
            == (cold.canonical_bytes["state_assembly"])
        )
        assert incremental.outputs["state_assembly"] == direct
    final = assemble_replay(
        request_for(observed, observed[-1].available_time_utc, bindings), bindings
    )
    assert final.precedence_code == "DEGRADED"
    final_atr = next(
        item for item in final.market_state.features if item.name == "price.atr_14"
    )
    assert final_atr.status == "OK"
    later = observation(
        len(observed),
        bar(len(observed), observed[-1].body.end_time_utc),
    )
    # The extra bar is visible only after its own availability.
    assert later.available_time_utc > observed[-1].available_time_utc
    with_later = observed + (later,)
    assert assemble_replay(
        request_for(with_later, observed[-1].available_time_utc, bindings), bindings
    ) == assemble_replay(
        request_for(observed, observed[-1].available_time_utc, bindings), bindings
    )


def test_replay_entitlement_and_identity_failures(bindings: FeatureBindings) -> None:
    observed = entries()
    moment = observed[-1].available_time_utc
    mixed_obs = observed[:-1] + (
        observed[-1].model_copy(update={"entitlement_policy": OTHER}),
    )
    mixed = assemble_replay(request_for(mixed_obs, moment, bindings), bindings)
    assert mixed.feature_set is None
    assert mixed.precedence_code == "ENTITLEMENT_MIXED"
    mixed_atr = next(
        item for item in mixed.market_state.features if item.name == "price.atr_14"
    )
    assert mixed_atr.value is not None
    derived = DerivedDataEntitlement(
        entitlement_policy="entitlement:does-not-exist",
        data_classification="derived",
    )
    opened = assemble_replay(
        request_for(mixed_obs, moment, bindings, derived_entitlement=derived),
        bindings,
    )
    assert opened.feature_set is None
    assert opened.precedence_code == "ENTITLEMENT_MIXED"
    base = request_for(observed, moment, bindings)
    mismatched = assemble_replay(
        base.model_copy(
            update={"config": base.config.model_copy(update={"primary_symbol": "SPX"})}
        ),
        bindings,
    )
    assert mismatched.feature_set is None
    assert mismatched.precedence_code == "SYMBOL_MISMATCH"
    foreign = StreamKey(source="synthetic", canonical_symbol="QQQ", record_type="bar")
    streamed = assemble_replay(
        base.model_copy(
            update={"capability": StreamCapability(stream=foreign, max_age_ns=1)}
        ),
        bindings,
    )
    assert streamed.precedence_code == "STREAM_MISMATCH"
    assert streamed.feature_set is None


def test_publish_score_refuses_unrounded_and_unprintable_values() -> None:
    assert publish_score(Decimal("1E46")) is None
    current = Decimal("1") + (Decimal("4E-13") / MODIFIED_Z_CONSISTENCY)
    series = (
        BarPoint(bar_index=0, value=Decimal("-1")),
        BarPoint(bar_index=1, value=Decimal("0")),
        BarPoint(bar_index=2, value=Decimal("1")),
        BarPoint(bar_index=3, value=current),
    )
    decision = evaluate_novelty(series, novelty_config(minimum=3, limit="0.6745"))
    raw = modified_z_score(current, (Decimal("-1"), Decimal("0"), Decimal("1")))
    assert raw is not None
    assert abs(raw) > Decimal("0.6745")
    assert publish_score(raw) == Decimal("0.6745")
    assert decision.status == "OOD_ABSTAIN"
    assert decision.reason_codes == ("OUT_OF_DISTRIBUTION",)
    huge = evaluate_novelty(
        (
            BarPoint(bar_index=0, value=Decimal("1")),
            BarPoint(bar_index=1, value=Decimal("2")),
            BarPoint(bar_index=2, value=Decimal("3")),
            BarPoint(bar_index=3, value=Decimal("1E46")),
        ),
        novelty_config(minimum=3, limit="3.5"),
    )
    assert huge.status == "OOD_ABSTAIN"
    assert huge.modified_z is None
    assert huge.reason_codes == ("OUT_OF_DISTRIBUTION",)


def test_g11_modified_z_matches_the_blueprint_window() -> None:
    history = (12, 13, 13, 14, 15, 15, 16, 17, 18, 15)
    reference = tuple(Decimal(value) for value in history)
    center = sample_median(reference)
    assert center == Decimal("15")
    assert sample_median(tuple(abs(value - center) for value in reference)) == Decimal(
        "1.5"
    )
    config = novelty_config(minimum=10, limit="3.5")
    accepted = evaluate_novelty(points(history + (16,)), config)
    breached = evaluate_novelty(points(history + (41,)), config)
    assert accepted.status == "OK"
    assert accepted.reference_count == 10
    assert accepted.current_excluded is True
    assert abs(accepted.modified_z - Decimal("0.4496666667")) < Decimal("1e-9")
    assert breached.status == "OOD_ABSTAIN"
    assert abs(breached.modified_z - Decimal("11.6913333333")) < Decimal("1e-9")
    flat = evaluate_novelty(points((10,) * 10 + (10,)), config)
    shifted = evaluate_novelty(points((10,) * 10 + (11,)), config)
    assert flat.status == "OK"
    assert flat.modified_z == Decimal("0")
    assert flat.reason_codes == ("ZERO_MAD_EXACT_MATCH",)
    assert shifted.status == "OOD_ABSTAIN"
    assert shifted.modified_z is None
    assert shifted.reason_codes == ("OOD_ZERO_DISPERSION_SHIFT",)


def test_session_unknown_or_closed_abstains(bindings: FeatureBindings) -> None:
    observed = entries()
    moment = observed[-1].available_time_utc
    base = request_for(observed, moment, bindings, max_age_ns=16 * STEP)
    for session in ("unknown", "closed"):
        result = assemble_replay(
            base.model_copy(
                update={"config": base.config.model_copy(update={"session": session})}
            ),
            bindings,
        )
        assert result.precedence_code == "CORE_INPUT_UNAVAILABLE"
        assert result.market_state.tradability == "abstain"
        assert result.feature_set is not None
        assert result.feature_set.uncertainty == Decimal("1")
        assert "price.atr_14" in result.feature_set.feature_values


def test_sentinel_red_unknown_and_amber(bindings: FeatureBindings) -> None:
    observed = entries()
    moment = observed[-1].available_time_utc
    base = request_for(observed, moment, bindings, max_age_ns=16 * STEP)
    red_obs = tuple(
        item.model_copy(update={"sentinel_status": "RED"}) for item in observed
    )
    red = assemble_replay(
        request_for(
            red_obs,
            moment,
            bindings,
            max_age_ns=16 * STEP,
            sentinel_status="RED",
            certainty_multiplier=Decimal("0"),
        ),
        bindings,
    )
    assert red.precedence_code == "SENTINEL_RED_OR_UNKNOWN"
    assert red.feature_set is not None
    assert red.feature_set.quality_state == "red"
    assert red.feature_set.missing_data_state == "missing"
    assert red.feature_set.feature_values == {}
    assert all(
        item.status == "SENTINEL_ABSTAIN" and item.value is None
        for item in red.market_state.features
    )
    unknown = assemble_replay(
        base.model_copy(update={"sentinel_status": "UNKNOWN"}), bindings
    )
    assert unknown.precedence_code == "SENTINEL_RED_OR_UNKNOWN"
    assert unknown.feature_set is not None
    assert unknown.feature_set.quality_state == "unknown"
    assert unknown.feature_set.missing_data_state == "unknown"
    assert unknown.feature_set.feature_values == {}
    disabled = assemble_replay(
        base.model_copy(update={"analysis_permitted": False}), bindings
    )
    assert disabled.precedence_code == "SENTINEL_RED_OR_UNKNOWN"
    assert disabled.feature_set is not None
    assert disabled.feature_set.quality_state == "unknown"
    amber = assemble_replay(
        base.model_copy(
            update={
                "sentinel_status": "AMBER",
                "certainty_multiplier": Decimal("0.5"),
            }
        ),
        bindings,
    )
    assert amber.precedence_code == "DEGRADED"
    assert amber.feature_set is not None
    assert amber.feature_set.quality_state == "amber"
    assert amber.feature_set.feature_values["price.atr_14"]
    certain_amber = assemble_replay(
        base.model_copy(
            update={
                "sentinel_status": "AMBER",
                "certainty_multiplier": Decimal("1"),
            }
        ),
        bindings,
    )
    assert certain_amber.precedence_code == "SENTINEL_RED_OR_UNKNOWN"
    assert certain_amber.feature_set is not None
    assert certain_amber.feature_set.feature_values == {}


def test_inconsistent_inputs_and_primary_staleness_abstain() -> None:
    mismatched = assemble_prepared(
        prepared(
            features=(
                carried(
                    "ood.modified_z",
                    None,
                    status="INSUFFICIENT_DATA",
                    fresh=None,
                    reasons=("INSUFFICIENT_HISTORY",),
                ),
                carried("price.atr_14", "1.5"),
                carried("price.true_range", "1"),
            )
        )
    )
    assert mismatched.precedence_code == "CORE_INPUT_UNAVAILABLE"
    assert mismatched.market_state.tradability == "abstain"
    missing_atr = assemble_prepared(
        prepared(
            features=(
                carried("ood.modified_z", "0"),
                carried("price.true_range", "1"),
            )
        )
    )
    assert missing_atr.precedence_code == "CORE_INPUT_UNAVAILABLE"
    stale_primary = assemble_prepared(
        prepared(primary_fresh_until_utc=prepared().as_of_utc - 1)
    )
    assert stale_primary.precedence_code == "STALE_PRIMARY"
    assert stale_primary.feature_set is not None
    assert "price.atr_14" in stale_primary.feature_set.feature_values


def test_catalog_complete_feature_set_is_not_missing() -> None:
    features = tuple(carried(spec.name, "1") for spec in FEATURE_CATALOG) + (
        carried("ood.modified_z", "0"),
    )
    result = assemble_prepared(prepared(features=features))
    assert result.precedence_code == "ACTIVE"
    assert result.missing_data_state == "none"
    assert result.feature_set is not None
    assert result.feature_set.feature_set_id == (
        f"feature-set:{result.market_state.state_sha256}"
    )


def test_non_bar_stream_is_a_refusal(bindings: FeatureBindings) -> None:
    start = at("2027-03-08", "09:30")
    quote_key = StreamKey(
        source="synthetic", canonical_symbol="SPY", record_type="quote"
    )
    quote = observation(0, bar(0, start)).model_copy(
        update={
            "stream": quote_key,
            "body": QuoteObservation(
                record_id="quote:1",
                revision=0,
                canonical_symbol="SPY",
                bid=Decimal("100"),
                ask=Decimal("101"),
                bid_size=Decimal("1"),
                ask_size=Decimal("1"),
            ),
        }
    )
    moment = quote.available_time_utc
    result = assemble_replay(
        request_for((), moment, bindings).model_copy(
            update={
                "observations": (quote,),
                "capability": StreamCapability(stream=quote_key, max_age_ns=STEP),
            }
        ),
        bindings,
    )
    assert result.precedence_code == "STREAM_MISMATCH"
    assert result.feature_set is None
    assert result.market_state.features == ()


def test_correction_replaces_the_slot_only_after_it_is_visible(
    bindings: FeatureBindings,
) -> None:
    start = at("2027-03-08", "09:30")
    highs = ("100", "101", "102", "103", "105", "104", "103")
    original = tuple(
        observation(index, with_high(index, start + index * STEP, high))
        for index, high in enumerate(highs)
    )
    corrected_body = with_high(4, start + 4 * STEP, "102")
    corrected = original[4].model_copy(
        update={
            "revision": 1,
            "sequence_number": 40,
            "available_time_utc": original[-1].available_time_utc + STEP,
            "event_time_utc": original[4].event_time_utc,
            "classifications": ("accepted", "correction"),
            "body": corrected_body.model_copy(
                update={
                    "available_time_utc": original[-1].available_time_utc + STEP,
                    "sequence_number": 40,
                }
            ),
        }
    )
    before_clock = original[-1].available_time_utc
    after_clock = corrected.available_time_utc
    before = assemble_replay(
        request_for(original, before_clock, bindings, max_age_ns=16 * STEP), bindings
    )
    after = assemble_replay(
        request_for(
            original + (corrected,), after_clock, bindings, max_age_ns=16 * STEP
        ),
        bindings,
    )
    hidden = assemble_replay(
        request_for(
            original + (corrected,), before_clock, bindings, max_age_ns=16 * STEP
        ),
        bindings,
    )
    before_swing = next(
        item
        for item in before.market_state.features
        if item.name == "price.swing_high_last"
    )
    after_swing = next(
        item
        for item in after.market_state.features
        if item.name == "price.swing_high_last"
    )
    assert before_swing.value == Decimal("105")
    assert after_swing.value is None
    assert hidden.market_state.state_sha256 == before.market_state.state_sha256
    replay = request_for(
        original + (corrected,), after_clock, bindings, max_age_ns=16 * STEP
    )
    node = StateAssemblyNode(bindings, diagnostic=True)
    assert (
        node.evaluate({"state_request": replay}).market_state.state_sha256
        == after.market_state.state_sha256
    )


def test_g17_budget_keeps_then_omits_the_feature(bindings: FeatureBindings) -> None:
    observed = entries()
    moment = observed[-1].available_time_utc + NS
    fresh = assemble_replay(
        request_for(observed, moment, bindings, max_age_ns=5 * NS), bindings
    )
    stale = assemble_replay(
        request_for(observed, moment, bindings, max_age_ns=NS // 2), bindings
    )
    assert fresh.feature_set is not None
    assert fresh.feature_set.valid_until_utc >= moment
    assert "price.atr_14" in fresh.feature_set.feature_values
    assert stale.precedence_code == "STALE_PRIMARY"
    assert stale.feature_set is not None
    assert "price.atr_14" not in stale.feature_set.feature_values
    stale_atr = next(
        item for item in stale.market_state.features if item.name == "price.atr_14"
    )
    assert stale_atr.status == "STALE_INPUT"
    assert stale_atr.value is None


def test_delayed_source_and_lineage_hash(bindings: FeatureBindings) -> None:
    observed = entries()
    moment = observed[-1].available_time_utc
    base = request_for(observed, moment, bindings, max_age_ns=16 * STEP)
    delayed = assemble_replay(
        base.model_copy(
            update={
                "capability": StreamCapability(
                    stream=KEY, max_age_ns=16 * STEP, declared_delay_ns=1
                )
            }
        ),
        bindings,
    )
    delayed_atr = next(
        item for item in delayed.market_state.features if item.name == "price.atr_14"
    )
    assert "DELAYED_SOURCE" in delayed_atr.reason_codes
    assert delayed_atr.status == "DEGRADED"
    assert delayed.precedence_code == "DEGRADED"
    assert delayed.market_state.tradability == "degraded"
    assert delayed.feature_set is not None
    assert delayed.feature_set.quality_state == "amber"
    assert delayed_atr.value is not None
    original = assemble_replay(base, bindings)
    renumbered = observed[:-1] + (
        observed[-1].model_copy(update={"sequence_number": 90}),
    )
    moved = assemble_replay(
        request_for(renumbered, moment, bindings, max_age_ns=16 * STEP), bindings
    )
    moved_atr = next(
        item.value
        for item in moved.market_state.features
        if item.name == "price.atr_14"
    )
    original_atr = next(
        item.value
        for item in original.market_state.features
        if item.name == "price.atr_14"
    )
    assert moved_atr == original_atr
    assert moved.market_state.state_sha256 != original.market_state.state_sha256
    retitled = tuple(
        item.model_copy(update={"entitlement_policy": OTHER}) for item in observed
    )
    other = assemble_replay(
        request_for(retitled, moment, bindings, max_age_ns=16 * STEP), bindings
    )
    assert other.feature_set is not None
    assert other.feature_set.entitlement_policy == OTHER
    assert other.market_state.state_sha256 != original.market_state.state_sha256


def test_admission_facts_reach_the_watermark(bindings: FeatureBindings) -> None:
    observed = entries()
    moment = observed[-1].available_time_utc
    facts = StreamAdmissionFacts(
        stream=KEY,
        log_revision=4,
        dropped_correction_count=2,
    )
    result = assemble_replay(
        request_for(observed, moment, bindings, max_age_ns=16 * STEP).model_copy(
            update={"admission_facts": (facts,)}
        ),
        bindings,
    )
    stream = result.market_state.watermark.streams[0]
    assert stream.log_revision == 4
    assert stream.dropped_correction_count == 2
    later = assemble_replay(
        request_for(observed, moment, bindings, max_age_ns=16 * STEP).model_copy(
            update={"admission_facts": (facts.model_copy(update={"log_revision": 5}),)}
        ),
        bindings,
    )
    assert later.market_state.state_sha256 != result.market_state.state_sha256


def test_request_requires_the_sentinel_fields(bindings: FeatureBindings) -> None:
    observed = entries(1)
    moment = observed[-1].available_time_utc
    base = request_for(observed, moment, bindings)
    with pytest.raises(ValidationError):
        StateRequest(
            as_of_utc=base.as_of_utc,
            config=base.config,
            capability=base.capability,
            certainty_multiplier=Decimal("1"),
            snapshot_id="snapshot:test",
            correlation_id="corr:test",
        )


def with_high(index: int, start: int, high: str) -> Bar:
    body = bar(index, start)
    return body.model_copy(
        update={"high": body.high.model_copy(update={"value": Decimal(high)})}
    )


def test_blocking_codes_cannot_hide_a_red_sentinel() -> None:
    active = prepared().model_dump()
    active["blocking_codes"] = ["ACTIVE"]
    with pytest.raises(ValidationError):
        PreparedState.model_validate(active)
    unsorted = prepared().model_dump()
    unsorted["blocking_codes"] = ["SYMBOL_MISMATCH", "STREAM_MISMATCH"]
    with pytest.raises(ValidationError):
        PreparedState.model_validate(unsorted)
    smuggled = prepared().model_copy(update={"blocking_codes": ("ACTIVE",)})
    with pytest.raises(FeatureIntegrityError):
        assemble_prepared(smuggled)
    red = assemble_prepared(
        prepared(
            sentinel_status="RED",
            certainty_multiplier=Decimal("0"),
            blocking_codes=("STREAM_MISMATCH",),
        )
    )
    assert red.precedence_code == "SENTINEL_RED_OR_UNKNOWN"
    assert red.market_state.tradability == "abstain"
    assert all(
        item.status == "SENTINEL_ABSTAIN" and item.value is None
        for item in red.market_state.features
    )


def test_missing_novelty_feature_abstains_when_the_score_is_unknown() -> None:
    result = assemble_prepared(
        prepared(
            novelty=NoveltyDecision(
                status="INSUFFICIENT_DATA",
                reason_codes=("INSUFFICIENT_HISTORY",),
                reference_count=0,
                current_bar_index=None,
                current_excluded=False,
            ),
            features=(
                carried("price.atr_14", "1.5"),
                carried("price.true_range", "1"),
            ),
        )
    )
    assert result.precedence_code == "CORE_INPUT_UNAVAILABLE"
    assert result.market_state.tradability == "abstain"
    assert result.feature_set is not None
    assert result.feature_set.feature_values["price.atr_14"] == Decimal("1.5")


def test_missing_primary_freshness_is_stale() -> None:
    result = assemble_prepared(prepared(primary_fresh_until_utc=None))
    assert result.precedence_code == "STALE_PRIMARY"
    assert result.market_state.tradability == "abstain"


def test_minimum_sample_cannot_exceed_the_window() -> None:
    with pytest.raises(ValidationError):
        NoveltyConfig(minimum_samples=10, window=5, abs_modified_z_limit=Decimal("3.5"))


def test_empty_stream_log_stays_in_the_watermark(bindings: FeatureBindings) -> None:
    observed = entries()
    moment = observed[-1].available_time_utc
    quiet_key = StreamKey(
        source="synthetic", canonical_symbol="SPY", record_type="quote"
    )
    facts = StreamAdmissionFacts(
        stream=quiet_key,
        log_revision=2,
        degraded_reasons=("BODY_MISSING",),
        missing_body_count=1,
    )
    result = assemble_replay(
        request_for(observed, moment, bindings, max_age_ns=16 * STEP).model_copy(
            update={"admission_facts": (facts,)}
        ),
        bindings,
    )
    streams = result.market_state.watermark.streams
    assert [item.stream.record_type for item in streams] == ["bar", "quote"]
    quiet = streams[1]
    assert quiet.observation_count == 0
    assert quiet.last_available_time_utc is None
    assert quiet.last_sequence_number is None
    assert quiet.log_revision == 2
    assert quiet.missing_body_count == 1
    assert result.precedence_code == "DEGRADED"


def test_empty_non_bar_capability_is_a_stream_mismatch(
    bindings: FeatureBindings,
) -> None:
    moment = at("2027-03-08", "09:30")
    quote_key = StreamKey(
        source="synthetic", canonical_symbol="SPY", record_type="quote"
    )
    result = assemble_replay(
        request_for((), moment, bindings).model_copy(
            update={"capability": StreamCapability(stream=quote_key, max_age_ns=STEP)}
        ),
        bindings,
    )
    assert result.precedence_code == "STREAM_MISMATCH"
    assert result.feature_set is None
    assert result.market_state.tradability == "abstain"


def test_installed_layout_rejects_a_missing_registry(tmp_path: Path) -> None:
    import os
    import shutil
    import subprocess
    import sys

    site = tmp_path / "site-packages"
    shutil.copytree(
        ROOT / "src" / "ceres_features",
        site / "ceres_features",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )
    empty = tmp_path / "empty.yaml"
    empty.write_text("schema_version: '1.0.0'\nrecords: []\n", encoding="utf-8")
    blank = tmp_path / "blank.yaml"
    blank.write_text(" \n", encoding="utf-8")
    script = tmp_path / "check_registry.py"
    script.write_text(
        "\n".join(
            (
                "import inspect",
                "import os",
                "from pathlib import Path",
                "from ceres_features.models import FeatureIntegrityError",
                "from ceres_features.state_engine import (",
                "    assemble_prepared,",
                "    registered_entitlement_policies,",
                "    repo_entitlement_registry_path,",
                "    set_entitlement_registry_path,",
                ")",
                "import test_p2_features_state as tests",
                "anchor = repo_entitlement_registry_path",
                "here = Path(inspect.getfile(anchor)).resolve()",
                "assert 'site-packages' in here.parts, here",
                "try:",
                "    assemble_prepared(tests.prepared())",
                "except FeatureIntegrityError as exc:",
                "    assert str(exc) == 'entitlement-registry-missing'",
                "else:",
                "    raise SystemExit('missing registry published')",
                "for label in ('CERES_EMPTY', 'CERES_BLANK'):",
                "    try:",
                "        registered_entitlement_policies(Path(os.environ[label]))",
                "    except FeatureIntegrityError as exc:",
                "        assert str(exc) == 'entitlement-registry-missing', label",
                "    else:",
                "        raise SystemExit(label)",
                "set_entitlement_registry_path(Path(os.environ['CERES_REGISTRY']))",
                "policies = registered_entitlement_policies()",
                "assert 'entitlement:fred-risk-free' in policies",
                "opened = assemble_prepared(tests.prepared())",
                "assert opened.feature_set is not None",
            )
        ),
        encoding="utf-8",
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(
        (str(site), str(ROOT / "src"), str(ROOT / "tests"))
    )
    env["CERES_EMPTY"] = str(empty)
    env["CERES_BLANK"] = str(blank)
    env["CERES_REGISTRY"] = str(ROOT / "config" / "entitlements.yaml")
    completed = subprocess.run(
        [sys.executable, str(script)],
        check=False,
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr + completed.stdout


def test_deterministic_modules_do_not_read_the_wall_clock() -> None:
    for name in ("ood.py", "state_engine.py"):
        source = (ROOT / "src" / "ceres_features" / name).read_text(encoding="utf-8")
        assert "datetime.now" not in source
        assert "time.time" not in source


def test_default_state_node_requires_committed_input(bindings: FeatureBindings) -> None:
    legacy = entries(1)[0]
    body = legacy.body
    record = make_storage_record(
        source=KEY.source,
        record_type="bar",
        event_type="bar",
        record_id=legacy.record_id,
        canonical_symbol=KEY.canonical_symbol,
        event_time_utc=legacy.event_time_utc,
        available_time_utc=legacy.available_time_utc + 2,
        entitlement_policy=POLICY,
    )
    body = body.model_copy(update={"available_time_utc": record.available_time_utc})
    raw = body.model_dump_json()
    stored = record.model_copy(
        update={"value_body_json": raw, "value_body_sha256": value_body_digest(raw)}
    )
    now = record.available_time_utc
    config = make_config()
    batch = admit([[make_disposition(stored)]], as_of_utc=now, config=config)
    legacy_batch = admit(
        [[make_disposition(record)]],
        {(record.source, record.record_type, record.record_id, 0): body},
        as_of_utc=now,
        config=config,
    )
    (legacy,) = legacy_batch.logs[0].observations
    (verified,) = batch.logs[0].observations
    node = StateAssemblyNode(bindings)
    request = request_for((verified,), now, bindings, max_age_ns=10)
    allowed = node.evaluate({"state_request": request})
    assert allowed.feature_set is not None

    future = entries(2)[1]
    assert (
        node.evaluate(
            {
                "state_request": request.model_copy(
                    update={"observations": (verified, future)}
                )
            }
        )
        == allowed
    )
    refused = request_for((legacy,), now, bindings)
    with pytest.raises(FeatureIntegrityError, match="unverified provenance"):
        node.evaluate({"state_request": refused})
    with pytest.raises(FeatureIntegrityError, match="unverified provenance"):
        assemble_verified_replay(refused, bindings)

    correction = legacy.model_copy(
        update={"revision": 1, "classifications": ("accepted", "correction")}
    )
    with pytest.raises(FeatureIntegrityError, match="unverified provenance"):
        node.evaluate(
            {
                "state_request": request.model_copy(
                    update={"observations": (verified, correction)}
                )
            }
        )

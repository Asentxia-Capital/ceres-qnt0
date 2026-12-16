"""Synthetic OOD novelty and MarketState/FeatureSet assembly regressions."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from ceres_contracts.contracts import Bar, PriceValue
from ceres_features.bindings import FeatureBindings
from ceres_features.catalog import validate_catalog
from ceres_features.config import StreamCapability
from ceres_features.dag import FeatureDAG, RootNode
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    FeatureValue,
    FeatureWatermark,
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
    assemble_prepared,
    assemble_replay,
    engine_sha256,
    select_precedence,
)
from ceres_registry import load_registry

pytestmark = [
    pytest.mark.__getattr__("P2-FEATURES-11"),
    pytest.mark.__getattr__("P2-FEATURES-12"),
]
ROOT = Path(__file__).parents[1]
NS = 1_000_000_000
STEP = 300 * NS
KEY = StreamKey(source="synthetic", canonical_symbol="SPY", record_type="bar")
POLICY = "entitlement:synthetic-price"
OTHER = "entitlement:synthetic-other"
DERIVED = "entitlement:synthetic-derived"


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
    assert short.reason_codes == ("NOVELTY_UNKNOWN",)
    assert short.modified_z is None
    assert short.reference_count == 4
    assert short.current_excluded is True
    ready = evaluate_novelty(points((1, 2, 3, 4, 5, 3)), config)
    assert ready.status == "OK"
    assert ready.reference_count == 5


def test_unknown_novelty_has_no_score_for_gaps_and_empty_input() -> None:
    empty = evaluate_novelty((), novelty_config(minimum=1))
    assert empty.reason_codes == ("NOVELTY_UNKNOWN",)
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
    outside = evaluate_novelty(points((1, 1, 1, 2)), novelty_config(minimum=3))
    assert outside.status == "OOD_ABSTAIN"
    assert outside.reason_codes == ("ZERO_MAD_OUTSIDE",)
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
    required: bool = False,
    policies: tuple[str, ...] = (POLICY,),
    oldest: int | None = None,
    fresh: int | None = 1_000,
    reasons: tuple[str, ...] = (),
) -> PreparedFeature:
    return PreparedFeature(
        feature=feature(name, number, status, fresh, reasons),
        entitlement_policies=policies,
        required=required,
        oldest_input_event_time_utc=oldest,
    )


def prepared(**updates: object) -> PreparedState:
    spec = PreparedState(
        config_sha256="a" * 64,
        as_of_utc=100,
        primary_symbol="SPY",
        session="rth",
        watermark=watermark(),
        sentinel_status="GREEN",
        certainty_multiplier=Decimal("1"),
        uncertainty=Decimal("0"),
        features=(
            carried("ood.modified_z", "0"),
            carried("price.atr_14", "1.5", required=True),
        ),
        novelty=accepted_novelty(),
        inputs_sha256="b" * 64,
        registry_revisions=("calendar:b",),
        snapshot_id="snapshot:test",
        correlation_id="corr:test",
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
    assert result.missing_data_state == "none"
    assert set(result.feature_set.feature_values) == {
        "ood.modified_z",
        "price.atr_14",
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
    assert partial.precedence_code == "ACTIVE"
    assert partial.missing_data_state == "partial"
    assert partial.feature_set is not None
    assert "price.yz_sigma_ann" not in partial.feature_set.feature_values
    moved = assemble_prepared(
        prepared(snapshot_id="snapshot:other", correlation_id="corr:other")
    )
    assert moved.feature_set is not None
    assert moved.feature_set.snapshot_id == "snapshot:other"
    assert moved.feature_set.correlation_id == "corr:other"
    assert moved.market_state.state_sha256 == result.market_state.state_sha256
    assert moved.feature_set.feature_set_id != result.feature_set.feature_set_id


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
    result = assemble_prepared(
        prepared(
            as_of_utc=as_of,
            watermark=watermark(as_of),
            features=(fresh, score),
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
            )
        )
    )
    assert stale.precedence_code == "STALE_INPUT"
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
            ),
        )
    )
    assert unknown.precedence_code == "NOVELTY_UNKNOWN"
    assert unknown.market_state.tradability == "abstain"
    assert unknown.missing_data_state == "unknown"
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
            ),
        )
    )
    assert extreme.precedence_code == "OOD_ABSTAIN"
    assert extreme.market_state.sentinel_status == "GREEN"
    assert extreme.feature_set is not None
    assert extreme.feature_set.quality_state == "unknown"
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
    assert required.precedence_code == "INSUFFICIENT_DATA"
    assert required.market_state.tradability == "abstain"
    optional = assemble_prepared(prepared())
    assert optional.precedence_code == "ACTIVE"
    gap = assemble_prepared(
        prepared(
            features=(
                *prepared().features,
                carried(
                    "price.true_range",
                    None,
                    status="SEQUENCE_GAP",
                    fresh=None,
                    reasons=("INGEST_GAP",),
                ),
            )
        )
    )
    assert gap.precedence_code == "SEQUENCE_GAP"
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
    assert red.precedence_code == "SENTINEL_RED"
    assert red.feature_set is not None
    assert red.feature_set.quality_state == "red"


def test_mixed_entitlements_fail_closed_until_a_derived_row_is_supplied() -> None:
    mixed = prepared(
        features=(
            carried("ood.modified_z", "0", policies=(POLICY, OTHER)),
            carried("price.atr_14", "1.5", required=True, policies=(POLICY,)),
        )
    )
    refused = assemble_prepared(mixed)
    assert refused.feature_set is None
    assert refused.precedence_code == "MIXED_ENTITLEMENT"
    assert refused.refusal_reasons == ("MIXED_ENTITLEMENT",)
    assert all(item.value is None for item in refused.market_state.features)
    normalized = DerivedDataEntitlement(
        entitlement_policy=DERIVED, data_classification="normalized"
    )
    still_refused = assemble_prepared(
        mixed.model_copy(update={"derived_entitlement": normalized})
    )
    assert still_refused.feature_set is None
    derived = DerivedDataEntitlement(
        entitlement_policy=DERIVED, data_classification="derived"
    )
    opened = assemble_prepared(
        mixed.model_copy(update={"derived_entitlement": derived})
    )
    assert opened.feature_set is not None
    assert opened.feature_set.entitlement_policy == DERIVED
    assert opened.feature_set.feature_values["price.atr_14"] == Decimal("1.5")
    single = assemble_prepared(prepared(derived_entitlement=derived))
    assert single.feature_set is not None
    assert single.feature_set.entitlement_policy == POLICY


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
        certainty_multiplier=Decimal("1"),
        uncertainty=Decimal("0"),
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
    assert result.precedence_code == "STALE_INPUT"
    aged = {
        item.name
        for item in result.market_state.features
        if item.status == "STALE_INPUT"
    }
    assert "price.orb_high" in aged
    assert "price.atr_14" not in aged
    assert result.feature_set is not None
    assert result.feature_set.snapshot_id == "snapshot:replay"
    assert result.feature_set.correlation_id == "corr:replay"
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
    assert covered.precedence_code == "ACTIVE"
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
    fast = FeatureDAG([RootNode("state_request"), StateAssemblyNode(bindings)])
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
            [RootNode("state_request"), StateAssemblyNode(bindings)]
        ).stabilize({"state_request": alone}, as_of_utc=alone.as_of_utc, cutoff=False)
        assert (
            incremental.canonical_bytes["state_assembly"]
            == (cold.canonical_bytes["state_assembly"])
        )
        assert incremental.outputs["state_assembly"] == direct
    final = assemble_replay(
        request_for(observed, observed[-1].available_time_utc, bindings), bindings
    )
    assert final.precedence_code == "STALE_INPUT"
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
    assert mixed.precedence_code == "MIXED_ENTITLEMENT"
    assert all(item.value is None for item in mixed.market_state.features)
    derived = DerivedDataEntitlement(
        entitlement_policy=DERIVED, data_classification="derived"
    )
    opened = assemble_replay(
        request_for(mixed_obs, moment, bindings, derived_entitlement=derived),
        bindings,
    )
    assert opened.feature_set is not None
    assert opened.feature_set.entitlement_policy == DERIVED
    assert opened.feature_set.snapshot_id == "snapshot:replay"
    assert "price.atr_14" in opened.feature_set.feature_values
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


def test_deterministic_modules_do_not_read_the_wall_clock() -> None:
    for name in ("ood.py", "state_engine.py"):
        source = (ROOT / "src" / "ceres_features" / name).read_text(encoding="utf-8")
        assert "datetime.now" not in source
        assert "time.time" not in source

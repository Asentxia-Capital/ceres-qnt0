"""Tests for Phase 2 feature engine contracts, hashing, configuration, and catalog."""

from __future__ import annotations

from decimal import Decimal

import pytest
from p2_features_fixtures import (
    BASE_NS,
    make_bar_body,
    make_index_level_body,
    make_open_interest_body,
    make_option_quote_body,
    make_quote_body,
    make_rate_body,
    make_stream_key,
)
from pydantic import ValidationError

from ceres_features import (
    AdmittedObservation,
    FeatureEngineConfig,
    FeatureIntegrityError,
    FeatureSpec,
    FeatureValue,
    FeatureWatermark,
    MarketState,
    StreamCapability,
    StreamWatermark,
    build_market_state,
    config_sha256,
    feature_fresh_until,
    inputs_sha256,
    market_state_sha256,
    model_sha256,
    to_exact_decimal,
    validate_catalog,
)

P2_FEATURES_01 = pytest.mark.__getattr__("P2-FEATURES-01")
P2_FEATURES_02 = pytest.mark.__getattr__("P2-FEATURES-02")
P2_FEATURES_03 = pytest.mark.__getattr__("P2-FEATURES-03")
P2_FEATURES_04 = pytest.mark.__getattr__("P2-FEATURES-04")


@P2_FEATURES_01
def test_stream_key_ordering_and_immutability() -> None:
    k1 = make_stream_key(canonical_symbol="AAPL", record_type="quote")
    k2 = make_stream_key(canonical_symbol="SPX", record_type="bar")
    k3 = make_stream_key(canonical_symbol="SPX", record_type="quote")
    assert k1 < k2 < k3
    assert sorted([k3, k1, k2]) == [k1, k2, k3]
    with pytest.raises(ValidationError):
        k1.source = "other"  # frozen


@P2_FEATURES_01
def test_observation_bodies_and_no_greek_or_iv_fields() -> None:
    q = make_quote_body()
    oq = make_option_quote_body()
    idx = make_index_level_body()
    oi = make_open_interest_body()
    rate = make_rate_body()
    bar = make_bar_body()

    for body in (q, oq, idx, oi, rate, bar):
        fields = body.__class__.model_fields.keys()
        for field_name in fields:
            lower = field_name.lower()
            tokens = lower.split("_")
            assert "iv" not in tokens
            assert "implied_vol" not in lower
            assert "greek" not in lower
            assert "delta" not in lower
            assert "gamma" not in lower
            assert "theta" not in lower
            assert "vega" not in lower
            assert "rho" not in lower


@P2_FEATURES_01
def test_option_quote_validation_rules() -> None:
    valid = make_option_quote_body(strike="5000.00", expiration_date="2026-12-18")
    assert valid.strike == Decimal("5000.00")

    with pytest.raises(ValidationError):
        make_option_quote_body(strike="0")

    with pytest.raises(ValidationError):
        make_option_quote_body(strike="-10")

    with pytest.raises(ValidationError):
        make_option_quote_body(bid_size="-1")

    with pytest.raises(ValidationError):
        make_option_quote_body(session_volume="-5")

    with pytest.raises(ValidationError):
        make_option_quote_body(expiration_date="20261218")

    with pytest.raises(ValidationError):
        make_option_quote_body(expiration_date="2026-02-30")


@P2_FEATURES_01
def test_open_interest_validation_rules() -> None:
    valid = make_open_interest_body(strike="5000.00", open_interest="500")
    assert valid.open_interest == Decimal("500")

    with pytest.raises(ValidationError):
        make_open_interest_body(strike="-1")

    with pytest.raises(ValidationError):
        make_open_interest_body(open_interest="-10")

    with pytest.raises(ValidationError):
        make_open_interest_body(expiration_date="not-a-date")


@P2_FEATURES_01
def test_admitted_observation_validation() -> None:
    stream = make_stream_key()
    body = make_quote_body()
    admitted = AdmittedObservation(
        schema_version="1.0.0",
        stream=stream,
        slot=0,
        record_id="event:1",
        revision=0,
        sequence_number=1,
        event_time_utc=BASE_NS,
        available_time_utc=BASE_NS + 10,
        correlation_id="corr:1",
        entitlement_policy="entitlement:public",
        snapshot_id="snapshot:1",
        classifications=("accepted",),
        certainty_multiplier=Decimal("1.0"),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=body,
    )
    assert admitted.slot == 0
    assert admitted.analysis_permitted is True

    with pytest.raises(ValidationError):
        AdmittedObservation.model_validate(
            {**admitted.model_dump(), "classifications": ("out-of-order",)}
        )

    with pytest.raises(ValidationError):
        AdmittedObservation.model_validate(
            {**admitted.model_dump(), "available_time_utc": BASE_NS - 1}
        )

    with pytest.raises(ValidationError):
        AdmittedObservation.model_validate(
            {**admitted.model_dump(), "certainty_multiplier": Decimal("1.5")}
        )


@P2_FEATURES_01
def test_stream_watermark_degraded_reasons_invariants() -> None:
    stream = make_stream_key()
    swm_empty = StreamWatermark(
        schema_version="1.0.0",
        stream=stream,
        last_available_time_utc=None,
        last_sequence_number=None,
        observation_count=0,
        log_revision=0,
        degraded_reasons=(),
        missing_body_count=0,
        dropped_correction_count=0,
        dropped_unadmitted_correction_count=0,
    )
    assert swm_empty.observation_count == 0

    with pytest.raises(ValidationError):
        # Missing BODY_MISSING reason when missing_body_count > 0
        StreamWatermark.model_validate(
            {**swm_empty.model_dump(), "missing_body_count": 1}
        )

    with pytest.raises(ValidationError):
        # BODY_MISSING present when count is 0
        StreamWatermark.model_validate(
            {**swm_empty.model_dump(), "degraded_reasons": ("BODY_MISSING",)}
        )

    with pytest.raises(ValidationError):
        # Inconsistent last_available_time_utc and observation_count
        StreamWatermark.model_validate(
            {**swm_empty.model_dump(), "last_available_time_utc": BASE_NS}
        )

    swm_active = StreamWatermark(
        schema_version="1.0.0",
        stream=stream,
        last_available_time_utc=BASE_NS,
        last_sequence_number=1,
        observation_count=1,
        log_revision=0,
        degraded_reasons=("BODY_MISSING", "INGEST_GAP"),
        missing_body_count=1,
        dropped_correction_count=0,
        dropped_unadmitted_correction_count=0,
    )
    assert swm_active.observation_count == 1

    with pytest.raises(ValidationError):
        # Unsorted reasons
        StreamWatermark.model_validate(
            {
                **swm_active.model_dump(),
                "degraded_reasons": ("INGEST_GAP", "BODY_MISSING"),
            }
        )


@P2_FEATURES_01
def test_feature_watermark_validation() -> None:
    stream1 = make_stream_key(canonical_symbol="AAPL")
    stream2 = make_stream_key(canonical_symbol="SPX")
    swm1 = StreamWatermark(
        schema_version="1.0.0",
        stream=stream1,
        observation_count=0,
        log_revision=0,
        degraded_reasons=(),
        missing_body_count=0,
        dropped_correction_count=0,
        dropped_unadmitted_correction_count=0,
    )
    swm2 = StreamWatermark(
        schema_version="1.0.0",
        stream=stream2,
        last_available_time_utc=BASE_NS,
        last_sequence_number=1,
        observation_count=1,
        log_revision=0,
        degraded_reasons=(),
        missing_body_count=0,
        dropped_correction_count=0,
        dropped_unadmitted_correction_count=0,
    )
    fwm = FeatureWatermark(
        schema_version="1.0.0",
        as_of_utc=BASE_NS,
        source_watermarks={"synthetic-provider": BASE_NS},
        streams=(swm1, swm2),
    )
    assert fwm.source_watermarks["synthetic-provider"] == BASE_NS

    with pytest.raises(ValidationError):
        # Source watermark exceeds as_of_utc
        FeatureWatermark.model_validate({**fwm.model_dump(), "as_of_utc": BASE_NS - 1})

    with pytest.raises(ValidationError):
        # Streams unsorted
        FeatureWatermark.model_validate({**fwm.model_dump(), "streams": (swm2, swm1)})


@P2_FEATURES_01
def test_feature_value_anti_coercion_rules() -> None:
    # OK requires value
    v_ok = FeatureValue(
        schema_version="1.0.0",
        name="price.spx_mid",
        status="OK",
        value=Decimal("5000.25"),
        fresh_until_utc=BASE_NS + 60_000_000_000,
    )
    assert v_ok.value == Decimal("5000.25")

    with pytest.raises(ValidationError):
        FeatureValue(
            schema_version="1.0.0",
            name="price.spx_mid",
            status="OK",
            value=None,
        )

    # Signed zero normalized to unsigned zero
    v_zero = FeatureValue(
        schema_version="1.0.0",
        name="price.diff",
        status="OK",
        value=Decimal("-0.00"),
        fresh_until_utc=BASE_NS + 60_000_000_000,
    )
    assert v_zero.value == Decimal("0")

    # DEGRADED requires reasons
    with pytest.raises(ValidationError):
        FeatureValue(
            schema_version="1.0.0",
            name="price.spx_mid",
            status="DEGRADED",
            value=Decimal("5000.25"),
            reason_codes=(),
            fresh_until_utc=BASE_NS + 60_000_000_000,
        )

    # Non-OK requires value=None and non-empty reasons
    for non_ok_status in (
        "INSUFFICIENT_DATA",
        "UNSUPPORTED_INSTRUMENT",
        "SEQUENCE_GAP",
        "STALE_INPUT",
        "ARBITRAGE_VIOLATION",
        "OOD_ABSTAIN",
        "SENTINEL_ABSTAIN",
    ):
        with pytest.raises(ValidationError):
            FeatureValue(
                schema_version="1.0.0",
                name="price.spx_mid",
                status=non_ok_status,  # type: ignore[arg-type]
                value=Decimal("5000.25"),
                reason_codes=("some_reason",),
            )
        valid_non_ok = FeatureValue(
            schema_version="1.0.0",
            name="price.spx_mid",
            status=non_ok_status,  # type: ignore[arg-type]
            value=None,
            reason_codes=("some_reason",),
        )
        assert valid_non_ok.value is None


@P2_FEATURES_02
def test_to_exact_decimal_finite_and_normalization() -> None:
    assert to_exact_decimal(0.0) == Decimal("0.0")
    assert to_exact_decimal(-0.0) == Decimal("0.0")
    assert to_exact_decimal(123.45) == Decimal("123.45")

    with pytest.raises(ValueError):
        to_exact_decimal(float("nan"))

    with pytest.raises(ValueError):
        to_exact_decimal(float("inf"))

    with pytest.raises(ValueError):
        to_exact_decimal(True)  # type: ignore[arg-type]


@P2_FEATURES_02
def test_market_state_builder_and_hashing() -> None:
    stream = make_stream_key()
    swm = StreamWatermark(
        schema_version="1.0.0",
        stream=stream,
        observation_count=0,
        log_revision=0,
        degraded_reasons=(),
        missing_body_count=0,
        dropped_correction_count=0,
        dropped_unadmitted_correction_count=0,
    )
    fwm = FeatureWatermark(
        schema_version="1.0.0",
        as_of_utc=BASE_NS,
        source_watermarks={},
        streams=(swm,),
    )
    fv = FeatureValue(
        schema_version="1.0.0",
        name="price.spx_mid",
        status="OK",
        value=Decimal("5000.00"),
        fresh_until_utc=BASE_NS + 60_000_000_000,
    )
    state = build_market_state(
        schema_version="1.0.0",
        feature_version="feature:1",
        config_sha256="0" * 64,
        as_of_utc=BASE_NS,
        primary_symbol="SPX",
        session="rth",
        watermark=fwm,
        sentinel_status="GREEN",
        tradability="active",
        abstain_reasons=(),
        features=(fv,),
        valid_until_utc=BASE_NS + 60_000_000_000,
        registry_revisions=("rev:1",),
        inputs_sha256="1" * 64,
    )
    assert state.state_id.startswith("market-state:")
    assert state.state_id == f"market-state:{state.state_sha256}"
    assert market_state_sha256(state) == state.state_sha256

    # Tampered state_sha256 rejected
    with pytest.raises(ValidationError):
        MarketState.model_validate({**state.model_dump(), "state_sha256": "f" * 64})


@P2_FEATURES_02
def test_inputs_sha256_ordering_determinism() -> None:
    stream1 = make_stream_key(canonical_symbol="AAPL")
    stream2 = make_stream_key(canonical_symbol="SPX")
    b1 = make_quote_body(record_id="event:1")
    b2 = make_quote_body(record_id="event:2")
    obs1 = AdmittedObservation(
        schema_version="1.0.0",
        stream=stream1,
        slot=0,
        record_id="event:1",
        revision=0,
        sequence_number=1,
        event_time_utc=BASE_NS,
        available_time_utc=BASE_NS,
        correlation_id="c:1",
        entitlement_policy="entitlement:public",
        snapshot_id="snapshot:1",
        classifications=("accepted",),
        certainty_multiplier=Decimal("1.0"),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=b1,
    )
    obs2 = AdmittedObservation(
        schema_version="1.0.0",
        stream=stream2,
        slot=0,
        record_id="event:2",
        revision=0,
        sequence_number=2,
        event_time_utc=BASE_NS,
        available_time_utc=BASE_NS,
        correlation_id="c:2",
        entitlement_policy="entitlement:public",
        snapshot_id="snapshot:2",
        classifications=("accepted",),
        certainty_multiplier=Decimal("1.0"),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=b2,
    )

    h_forward = inputs_sha256([obs1, obs2])
    h_reverse = inputs_sha256([obs2, obs1])
    assert h_forward == h_reverse


@P2_FEATURES_03
def test_stream_capability_and_feature_fresh_until() -> None:
    stream_quote = make_stream_key(record_type="quote")
    stream_bar = make_stream_key(record_type="bar")
    cap_quote = StreamCapability(
        schema_version="1.0.0",
        stream=stream_quote,
        declared_delay_ns=100,
        max_age_ns=1_000,
    )
    cap_bar = StreamCapability(
        schema_version="1.0.0",
        stream=stream_bar,
        declared_delay_ns=200,
        max_age_ns=5_000,
    )
    cfg = FeatureEngineConfig(
        schema_version="1.0.0",
        feature_version="feature:1",
        primary_symbol="SPX",
        max_retained_observations_per_stream=10,
        reseed_after_observations=5,
        capabilities=(cap_bar, cap_quote),  # ordered by StreamKey
    )
    assert config_sha256(cfg) == model_sha256(cfg)

    obs_quote_old = AdmittedObservation(
        schema_version="1.0.0",
        stream=stream_quote,
        slot=0,
        record_id="event:1",
        revision=0,
        sequence_number=1,
        event_time_utc=BASE_NS,
        available_time_utc=BASE_NS,
        correlation_id="c:1",
        entitlement_policy="entitlement:public",
        snapshot_id="s:1",
        classifications=("accepted",),
        certainty_multiplier=Decimal("1.0"),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=make_quote_body(record_id="event:1"),
    )
    obs_quote_new = AdmittedObservation(
        schema_version="1.0.0",
        stream=stream_quote,
        slot=1,
        record_id="event:2",
        revision=0,
        sequence_number=2,
        event_time_utc=BASE_NS + 500,
        available_time_utc=BASE_NS + 500,
        correlation_id="c:2",
        entitlement_policy="entitlement:public",
        snapshot_id="s:2",
        classifications=("accepted",),
        certainty_multiplier=Decimal("1.0"),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=make_quote_body(record_id="event:2"),
    )
    # Quote newest fresh_until: BASE_NS + 500 + 100 + 1000 = BASE_NS + 1600
    fresh_bound = feature_fresh_until([obs_quote_old, obs_quote_new], cfg)
    assert fresh_bound == BASE_NS + 1600

    # Missing capability raises FeatureIntegrityError
    orphan_stream = make_stream_key(canonical_symbol="TSLA")
    orphan_obs = AdmittedObservation(
        schema_version="1.0.0",
        stream=orphan_stream,
        slot=0,
        record_id="event:orphan",
        revision=0,
        sequence_number=1,
        event_time_utc=BASE_NS,
        available_time_utc=BASE_NS,
        correlation_id="c:o",
        entitlement_policy="entitlement:public",
        snapshot_id="s:o",
        classifications=("accepted",),
        certainty_multiplier=Decimal("1.0"),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=make_quote_body(record_id="event:orphan"),
    )
    with pytest.raises(FeatureIntegrityError):
        feature_fresh_until([orphan_obs], cfg)


@P2_FEATURES_04
def test_feature_catalog_spec_and_validation() -> None:
    spec = FeatureSpec(
        schema_version="1.0.0",
        name="price.spx_mid",
        group="price",
        definition="Midpoint of current bid and ask quotes for SPX",
        inputs=("synthetic-provider.quote.spx",),
        event_time_rule="event_time of the latest contributing quote",
        warm_up="1 observation",
        missing_data_behavior="abstain with INSUFFICIENT_DATA",
        cadence="on_quote",
        version="feature:1",
        tests=("tests/test_p2_features_contracts.py",),
        owner="ceres-quant",
        rationale="Baseline reference price",
        limitations="Does not apply during quote lock or cross",
        expected_range="positive decimal",
    )
    assert spec.name == "price.spx_mid"
    validate_catalog((spec,))

    # Duplicate name rejected
    with pytest.raises(ValueError):
        validate_catalog((spec, spec))

    # Invalid name rejected
    with pytest.raises(ValidationError):
        FeatureSpec.model_validate({**spec.model_dump(), "name": "INVALID_NAME"})

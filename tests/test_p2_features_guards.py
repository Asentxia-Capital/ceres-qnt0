"""Synthetic WP-11c binding and stream refusal matrix."""

from __future__ import annotations

import datetime as dt
import json
import shutil
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

import pytest
from p2_features_fixtures import make_option_quote_body, make_quote_body
from pydantic import ValidationError

import ceres_features.bindings as binding_module
from ceres_features.bindings import (
    INDEX_LEVEL_SYMBOLS,
    PRICING_MODEL_BY_SYMBOL,
    BindingResult,
    FeatureBindings,
)
from ceres_features.config import StreamCapability
from ceres_features.dag import FeatureDAG, RootNode
from ceres_features.guards import guard_flow, guard_instrument, guard_quote
from ceres_features.models import AdmittedObservation, StreamKey
from ceres_quant import GreeksOutcome, PricingRejection, price_european
from ceres_registry import (
    AmbiguousScheduleError,
    CalendarCoverageError,
    DefinitionNotEffective,
    OpenValidityError,
    Registry,
    RegistryError,
    RevisionError,
    UnverifiedFactError,
    load_registry,
)
from ceres_sentinel.models import SentinelGate

pytestmark = pytest.mark.__getattr__("P2-FEATURES-06")
NOW = 1_797_346_800_000_000_000  # Synthetic evaluation instant: Dec 15, 2026 UTC.
ROOT = Path(__file__).resolve().parents[1]


def stream(symbol="SPX", kind="quote", source="synthetic"):
    return StreamKey(source=source, canonical_symbol=symbol, record_type=kind)


def capability(key, **changes):
    return StreamCapability(stream=key, max_age_ns=1000, **changes)


def observation(*, option=False, **changes):
    key = stream("SPXW", "option-quote") if option else stream()
    body = make_option_quote_body() if option else make_quote_body()
    values = dict(
        stream=key,
        slot=0,
        record_id=body.record_id,
        revision=0,
        sequence_number=1,
        event_time_utc=NOW - 100,
        available_time_utc=NOW - 50,
        correlation_id="corr:synthetic",
        entitlement_policy="entitlement:synthetic",
        snapshot_id="snapshot:synthetic",
        classifications=("accepted",),
        certainty_multiplier=Decimal(1),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=body,
    )
    values.update(changes)
    return AdmittedObservation(**values)


def gate(status="GREEN", **changes):
    values = dict(
        schema_version="1.0.0",
        status=status,
        effective_status=status if status in {"GREEN", "AMBER"} else "RED",
        analysis_permitted=status in {"GREEN", "AMBER"},
        new_advice_suppressed=status != "GREEN",
        certainty_multiplier=Decimal("0.5")
        if status == "AMBER"
        else Decimal(status == "GREEN"),
        limitation_codes=("synthetic-warning",) if status == "AMBER" else (),
        evidence_refs=("evidence:synthetic",),
    )
    values.update(changes)
    return SentinelGate(**values)


@pytest.fixture
def synthetic_bindings(tmp_path):
    # Fixture-only calendar choices are not claims about ETF or CME sessions.
    target = tmp_path / "synthetic-registry"
    shutil.copytree(ROOT / "src/ceres_registry/data", target)
    for symbol in ("spy", "qqq"):
        path = target / "instruments" / f"{symbol}.json"
        document = json.loads(path.read_text())
        document["session_calendar_series"] = "cboe-us-options"
        document["session"] = {
            "status": "verified",
            "fact_id": f"synthetic.{symbol}.session",
            "value": "synthetic session",
            "citations": [
                {
                    "url": "https://www.cboe.com/synthetic-test",
                    "accessed": "2026-12-15",
                    "quote": "Synthetic test fixture only.",
                }
            ],
        }
        path.write_text(json.dumps(document))
    path = target / "calendars/cme-globex-equity-index.json"
    document = json.loads(path.read_text())
    document["holiday_calendar_status"] = "verified"
    document["holiday_list"] = "complete"
    document["holiday_note"] = "Synthetic fixture only; not a production calendar."
    document["citations"] = [
        {
            "url": "https://www.cmegroup.com/synthetic-test",
            "accessed": "2026-12-15",
            "quote": "Synthetic test fixture only.",
        }
    ]
    path.write_text(json.dumps(document))
    return FeatureBindings(Registry.load(target))


def test_pricing_map_is_immutable_and_matches_registry_facts():
    registry = load_registry()
    assert dict(PRICING_MODEL_BY_SYMBOL) == {
        "SPX": "black76-forward",
        "SPXW": "black76-forward",
        "XSP": "black76-forward",
    }
    for symbol in PRICING_MODEL_BY_SYMBOL:
        fact = registry.select_instrument(symbol, NOW).document.exercise_style
        assert fact.status == "verified" and fact.value == "european"
    with pytest.raises(TypeError):
        PRICING_MODEL_BY_SYMBOL["SPY"] = "unsupported"
    assert INDEX_LEVEL_SYMBOLS == ("SPX", "XSP", "VIX", "VIX9D", "VIX3M")
    for symbol in sorted(set(INDEX_LEVEL_SYMBOLS) & set(registry.symbols())):
        assert registry.select_instrument(symbol, NOW).document.product_type not in {
            "future",
            "underlying",
        }


@pytest.mark.parametrize("symbol", ["SPX", "XSP", "VIX", "VIX9D", "VIX3M"])
@pytest.mark.parametrize("operation", ["volume", "vwap", "ofi", "cvd"])
def test_index_levels_refuse_native_volume_and_flow(symbol, operation):
    result = guard_instrument(
        stream(symbol, "index-level"),
        operation,
        FeatureBindings(load_registry()),
        as_of_utc=NOW,
    )
    assert result.status == "UNSUPPORTED_INSTRUMENT"
    assert result.reason_codes == ("INDEX_HAS_NO_NATIVE_VOLUME_OR_BOOK",)
    assert result.value is None


@pytest.mark.parametrize("kind", ["bar", "quote", "trade"])
def test_index_symbol_hint_does_not_use_its_option_document_as_native_volume(kind):
    result = guard_instrument(
        stream("SPX", kind), "volume", FeatureBindings(load_registry()), as_of_utc=NOW
    )
    assert result.reason_codes == ("INDEX_HAS_NO_NATIVE_VOLUME_OR_BOOK",)


@pytest.mark.parametrize("symbol", ["SPX", "SPXW", "XSP"])
@pytest.mark.parametrize("kind", ["option-quote", "open-interest"])
def test_explicit_option_series_volume_is_allowed(symbol, kind):
    result = guard_instrument(
        stream(symbol, kind), "volume", FeatureBindings(load_registry()), as_of_utc=NOW
    )
    assert result.status == "OK" and result.value is True


@pytest.mark.parametrize("operation", ["vwap", "ofi", "cvd"])
def test_option_series_are_not_misclassified_as_index_levels(operation):
    result = guard_instrument(
        stream("SPX", "option-quote"),
        operation,
        FeatureBindings(load_registry()),
        as_of_utc=NOW,
    )
    assert result.reason_codes == ("UNDERLYING_OR_FUTURE_REQUIRED",)


# R1 revisions start 2026-12-15 00:00 local time. One minute before ET
# midnight, the prior still-unverified revisions are in effect
# (23:59 ET is 22:59 CT).
BEFORE_R1 = 1_797_310_740_000_000_000  # Dec 14, 2026 23:59 America/New_York.


@pytest.mark.parametrize("symbol", ["ES", "NQ", "SPY", "QQQ"])
def test_real_unverified_calendars_remain_insufficient(symbol):
    result = guard_instrument(
        stream(symbol, "bar"),
        "vwap",
        FeatureBindings(load_registry()),
        as_of_utc=BEFORE_R1,
    )
    assert result.status == "INSUFFICIENT_DATA"


@pytest.mark.parametrize(
    ("symbol", "calendar_id"),
    [
        ("ES", "cme-globex-equity-index:2026-12-15"),
        ("NQ", "cme-globex-equity-index:2026-12-15"),
        ("SPY", "nyse-arca-core:2026-12-15"),
        ("QQQ", "nasdaq-core:2026-12-15"),
    ],
)
def test_r1_verified_calendars_resolve_and_pass_instrument_guard(symbol, calendar_id):
    bindings = FeatureBindings(load_registry())
    calendar = bindings.calendar(symbol, NOW)
    assert calendar.status == "OK"
    assert calendar.value is not None
    assert calendar.value.document.calendar_id == calendar_id
    result = guard_instrument(stream(symbol, "bar"), "vwap", bindings, as_of_utc=NOW)
    assert result.status == "OK" and result.value is True


@pytest.mark.parametrize("symbol", ["ES", "NQ", "SPY", "QQQ"])
def test_verified_synthetic_underlying_and_future_streams(synthetic_bindings, symbol):
    key = stream(symbol, "bar")
    assert (
        guard_flow(
            key, "vwap", capability(key), synthetic_bindings, as_of_utc=NOW
        ).value
        is True
    )


def test_flow_capabilities_are_explicit_and_stream_scoped(synthetic_bindings):
    quote = stream("ES")
    default = capability(quote)
    assert default.contiguous_quote_feed is False
    assert (
        guard_flow(quote, "ofi", default, synthetic_bindings, as_of_utc=NOW).value
        is None
    )
    contiguous = capability(quote, contiguous_quote_feed=True)
    assert (
        guard_flow(quote, "ofi", contiguous, synthetic_bindings, as_of_utc=NOW).value
        is True
    )
    assert (
        guard_flow(
            quote,
            "ofi",
            capability(stream("SPY"), contiguous_quote_feed=True),
            synthetic_bindings,
            as_of_utc=NOW,
        ).value
        is None
    )
    assert (
        guard_flow(quote, "ofi", None, synthetic_bindings, as_of_utc=NOW).value is None
    )
    transactions = stream("ES", "trade")
    plain = capability(transactions)
    assert (
        guard_flow(transactions, "cvd", plain, synthetic_bindings, as_of_utc=NOW).value
        is None
    )
    assert (
        guard_flow(
            transactions,
            "cvd",
            capability(transactions, trade_feed_with_side=True),
            synthetic_bindings,
            as_of_utc=NOW,
        ).value
        is True
    )
    assert (
        guard_flow(
            transactions,
            "cvd",
            plain,
            synthetic_bindings,
            as_of_utc=NOW,
            quote_capability=contiguous,
        ).value
        is True
    )
    foreign = capability(
        stream("ES", source="another-source"), contiguous_quote_feed=True
    )
    assert (
        guard_flow(
            transactions,
            "cvd",
            plain,
            synthetic_bindings,
            as_of_utc=NOW,
            quote_capability=foreign,
        ).value
        is None
    )
    delayed = capability(quote, contiguous_quote_feed=True, declared_delay_ns=100)
    result = guard_flow(
        transactions,
        "cvd",
        plain,
        synthetic_bindings,
        as_of_utc=NOW,
        quote_capability=delayed,
    )
    assert result.status == "DEGRADED" and result.reason_codes == ("DELAYED_SOURCE",)


@pytest.mark.parametrize(
    "error",
    [
        RegistryError("synthetic"),
        CalendarCoverageError("synthetic"),
        DefinitionNotEffective("synthetic"),
        OpenValidityError("synthetic"),
        RevisionError("synthetic"),
        AmbiguousScheduleError("synthetic"),
        UnverifiedFactError("synthetic", "unverified"),
    ],
)
def test_registry_error_hierarchy_never_leaks_into_dependent_features(
    monkeypatch, error
):
    registry = load_registry()

    def failed(*args):
        raise error

    monkeypatch.setattr(registry, "session_at", failed)
    bindings = FeatureBindings(registry)
    assert bindings.session_at("SPX", NOW).status == "INSUFFICIENT_DATA"
    assert (
        guard_instrument(
            stream("SPXW", "option-quote"), "volume", bindings, as_of_utc=NOW
        ).status
        == "INSUFFICIENT_DATA"
    )


@pytest.mark.parametrize(
    "method,args,dependency",
    [
        ("instrument", ("SPX", NOW), "select_instrument"),
        ("calendar", ("SPX", NOW), "select_calendar"),
        ("is_session_open", ("SPX", "rth", NOW), "is_session_open"),
        ("is_expiration", ("SPXW", dt.date(2026, 12, 15), NOW), "is_expiration"),
        (
            "last_trading_end_utc",
            ("SPXW", dt.date(2026, 12, 15), NOW),
            "last_trading_end_utc",
        ),
        ("multiplier", ("SPX", NOW), "multiplier"),
    ],
)
def test_all_registry_wrappers_map_errors(monkeypatch, method, args, dependency):
    registry = load_registry()

    def failed(*args):
        raise RegistryError("synthetic")

    monkeypatch.setattr(registry, dependency, failed)
    result = getattr(FeatureBindings(registry), method)(*args)
    assert result.status == "INSUFFICIENT_DATA" and result.value is None


def test_real_calendar_coverage_and_plain_exchange_error(monkeypatch):
    bindings = FeatureBindings(load_registry())
    assert (
        bindings.exchange_open("SPX", dt.date(2029, 1, 2), NOW).status
        == "INSUFFICIENT_DATA"
    )
    assert bindings.exchange_open("SPX", dt.date(2026, 12, 12), NOW).value is False
    assert bindings.is_session_open("SPX", "rth", NOW).value is True
    assert bindings.multiplier("SPX", NOW).value == Decimal(100)
    spy_calendar = bindings.calendar("SPY", NOW)
    assert spy_calendar.status == "OK"
    assert spy_calendar.value is not None
    assert spy_calendar.value.document.calendar_id == "nyse-arca-core:2026-12-15"
    # Before the R1 revision, SPY still has no verified calendar.
    assert bindings.calendar("SPY", BEFORE_R1).value is None

    def failed(*args):
        raise RegistryError("synthetic plain base error")

    monkeypatch.setattr(binding_module, "exchange_open", failed)
    assert (
        bindings.exchange_open("SPX", dt.date(2026, 12, 15), NOW).status
        == "INSUFFICIENT_DATA"
    )


@pytest.mark.parametrize(
    "value",
    [
        None,
        gate("RED"),
        gate("UNKNOWN"),
        gate(analysis_permitted=False),
        gate(effective_status="RED"),
        gate(certainty_multiplier=Decimal(2)),
        gate("AMBER", certainty_multiplier=Decimal(1)),
    ],
)
def test_missing_unknown_red_and_contradictory_sentinel_abstain(value):
    result = FeatureBindings.sentinel_gate(value)
    assert result.status == "SENTINEL_ABSTAIN" and result.value is None


def test_green_and_amber_preserve_native_gate_information():
    assert FeatureBindings.sentinel_gate(gate()).status == "OK"
    amber = gate("AMBER")
    result = FeatureBindings.sentinel_gate(amber)
    assert result.status == "DEGRADED"
    assert result.value.certainty_multiplier == Decimal("0.5")
    assert result.value.evidence_refs == amber.evidence_refs
    assert "synthetic-warning" in result.reason_codes


@pytest.mark.parametrize("option", [False, True])
def test_quote_sanity_and_exact_freshness_boundaries(option):
    obs = observation(option=option)
    cap = StreamCapability(stream=obs.stream, max_age_ns=100)
    assert guard_quote(obs, cap, as_of_utc=NOW).status == "OK"
    assert guard_quote(obs, cap, as_of_utc=NOW + 1).status == "STALE_INPUT"
    delayed = StreamCapability(stream=obs.stream, max_age_ns=100, declared_delay_ns=50)
    result = guard_quote(obs, delayed, as_of_utc=NOW + 50)
    assert result.status == "DEGRADED" and result.reason_codes == ("DELAYED_SOURCE",)
    assert guard_quote(obs, delayed, as_of_utc=NOW + 51).status == "STALE_INPUT"


@pytest.mark.parametrize(
    "update,reason",
    [
        ({"bid": Decimal(0)}, "ZERO_BID"),
        ({"ask": Decimal(0)}, "ZERO_ASK"),
        ({"ask": Decimal("5000")}, "CROSSED_OR_LOCKED"),
        ({"ask": Decimal("4999")}, "CROSSED_OR_LOCKED"),
        ({"bid_size": Decimal(-1)}, "NEGATIVE_SIZE"),
        ({"bid": Decimal("NaN")}, "NONFINITE_QUOTE"),
    ],
)
def test_quote_faults_never_return_a_usable_value(update, reason):
    obs = observation()
    obs = obs.model_copy(update={"body": obs.body.model_copy(update=update)})
    result = guard_quote(obs, capability(obs.stream), as_of_utc=NOW)
    assert result.value is None and reason in result.reason_codes


@pytest.mark.parametrize(
    "status,certainty",
    [
        ("GREEN", Decimal(0)),
        ("AMBER", Decimal(0)),
        ("AMBER", Decimal(1)),
    ],
)
def test_quote_and_gate_share_certainty_refusal(status, certainty):
    obs = observation(sentinel_status=status, certainty_multiplier=certainty)
    result = guard_quote(obs, capability(obs.stream), as_of_utc=NOW)
    equivalent = FeatureBindings.sentinel_gate(
        gate(status, certainty_multiplier=certainty)
    )
    assert result.status == equivalent.status == "SENTINEL_ABSTAIN"
    assert result.value is equivalent.value is None


def test_quote_metadata_missing_inputs_and_identity_are_checked():
    obs = observation()
    cap = capability(obs.stream)
    assert guard_quote(None, cap, as_of_utc=NOW).value is None
    assert guard_quote(obs, None, as_of_utc=NOW).value is None
    assert guard_quote(obs, capability(stream("ES")), as_of_utc=NOW).value is None
    future = observation(available_time_utc=NOW + 1)
    assert guard_quote(future, cap, as_of_utc=NOW).reason_codes == (
        "INPUT_NOT_YET_AVAILABLE",
    )
    assert (
        guard_quote(observation(ingest_gap=True), cap, as_of_utc=NOW).status
        == "SEQUENCE_GAP"
    )
    for state in ("RED", "UNKNOWN"):
        assert (
            guard_quote(observation(sentinel_status=state), cap, as_of_utc=NOW).status
            == "SENTINEL_ABSTAIN"
        )
    assert (
        guard_quote(observation(analysis_permitted=False), cap, as_of_utc=NOW).status
        == "SENTINEL_ABSTAIN"
    )
    mismatch = obs.model_copy(
        update={"body": obs.body.model_copy(update={"record_id": "event:other"})}
    )
    assert guard_quote(mismatch, cap, as_of_utc=NOW).reason_codes == (
        "QUOTE_IDENTITY_MISMATCH",
    )
    zero_sizes = obs.model_copy(
        update={
            "body": obs.body.model_copy(
                update={"bid_size": Decimal(0), "ask_size": Decimal(0)}
            )
        }
    )
    assert guard_quote(zero_sizes, cap, as_of_utc=NOW).status == "OK"


@pytest.mark.parametrize("factory", [make_quote_body, make_option_quote_body])
@pytest.mark.parametrize(
    "field", ["iv", "implied_volatility", "delta", "gamma", "vendor_greeks"]
)
def test_vendor_iv_and_greek_fields_cannot_enter_bodies(factory, field):
    body = factory()
    with pytest.raises(ValidationError):
        type(body).model_validate({**body.model_dump(), field: "0.2"})


def test_quant_outcomes_come_from_the_existing_engine():
    params = dict(
        forward=100.0, strike=100.0, discount_factor=1.0, tte_years=1.0, volatility=0.2
    )
    for symbol in PRICING_MODEL_BY_SYMBOL:
        price = FeatureBindings.price(symbol, "call", **params)
        assert price.value == price_european("call", **params)
        assert FeatureBindings.greeks(symbol, "call", **params, rate=0.0).status == "OK"
        iv = FeatureBindings.implied_volatility(
            symbol,
            "call",
            market_price=price.value.price,
            **{key: value for key, value in params.items() if key != "volatility"},
        )
        assert iv.status == "OK" and iv.value.implied_volatility == pytest.approx(0.2)
    result = FeatureBindings.price("SPX", "call", **{**params, "tte_years": 0.0})
    assert result.status == "INSUFFICIENT_DATA" and result.rejection is not None
    assert result.rejection.reason in result.reason_codes
    assert FeatureBindings.years_to_expiry(NOW, NOW + 100).value > 0
    assert FeatureBindings.years_to_expiry(NOW, NOW).status == "INSUFFICIENT_DATA"
    assert FeatureBindings.years_to_expiry(True, NOW).status == "INSUFFICIENT_DATA"


def test_unsupported_models_do_not_call_quant_and_native_rejection_is_preserved(
    monkeypatch,
):
    calls = []
    rejection = PricingRejection(reason="invalid-input", detail="synthetic")

    def reject(*args, **kwargs):
        calls.append(kwargs)
        return GreeksOutcome(status="rejected", rejection=rejection)

    monkeypatch.setattr(binding_module, "greeks_european", reject)
    params = dict(
        forward=100.0,
        strike=100.0,
        discount_factor=1.0,
        rate=0.0,
        tte_years=1.0,
        volatility=0.2,
    )
    assert (
        FeatureBindings.greeks("SPY", "call", **params).status
        == "UNSUPPORTED_INSTRUMENT"
    )
    assert calls == []
    result = FeatureBindings.greeks("SPX", "call", **params)
    assert result.value is None and result.rejection == rejection
    assert calls == [params]


def test_result_records_are_frozen_and_failures_cannot_carry_values():
    result = BindingResult[bool](status="OK", value=False)
    assert result.value is False
    with pytest.raises(ValidationError):
        result.status = "DEGRADED"
    with pytest.raises(ValidationError):
        BindingResult[bool](
            status="INSUFFICIENT_DATA", value=True, reason_codes=("MISSING",)
        )
    with pytest.raises(ValidationError):
        BindingResult[bool](status="INSUFFICIENT_DATA", reason_codes=("Z", "A"))


def test_binding_results_preserve_native_types_through_json():
    bindings = FeatureBindings(load_registry())
    params = dict(
        forward=100.0, strike=100.0, discount_factor=1.0, tte_years=1.0, volatility=0.2
    )
    priced = bindings.price("SPX", "call", **params)
    values = [
        bindings.instrument("SPX", NOW),
        bindings.calendar("SPX", NOW),
        bindings.session_at("SPX", NOW),
        bindings.multiplier("SPX", NOW),
        bindings.years_to_expiry(NOW, NOW + 100),
        bindings.is_session_open("SPX", "rth", NOW),
        priced,
        bindings.greeks("SPX", "call", **params, rate=0.0),
        bindings.implied_volatility(
            "SPX",
            "call",
            market_price=priced.value.price,
            **{k: v for k, v in params.items() if k != "volatility"},
        ),
        bindings.sentinel_gate(gate("AMBER")),
    ]
    for value in values:
        restored = type(value).model_validate_json(value.model_dump_json())
        assert type(restored.value) is type(value.value)
        assert restored.value == value.value


def test_binding_results_survive_dag_copy_and_refusal_transitions():
    @dataclass(frozen=True)
    class KindNode:
        node_id: str = "kind"
        dependencies: tuple[str, ...] = ("instrument",)

        def evaluate(self, inputs):
            result = inputs["instrument"]
            if result.value is None:
                return BindingResult[str].refused(result.status, *result.reason_codes)
            return BindingResult[str](
                status="OK", value=result.value.document.product_type
            )

    bindings = FeatureBindings(load_registry())
    graph = FeatureDAG([RootNode("instrument"), KindNode()])
    good = bindings.instrument("SPX", NOW)
    bad = bindings.instrument("MISSING", NOW)
    assert type(good) is type(bad)
    first = graph.stabilize({"instrument": good}, as_of_utc=NOW)
    assert first.outputs["kind"].value == "option"
    failed = graph.stabilize({"instrument": bad}, as_of_utc=NOW + 1)
    assert failed.outputs["kind"].status == "INSUFFICIENT_DATA"
    assert failed.outputs["kind"].value is None
    recovered = graph.stabilize({"instrument": good}, as_of_utc=NOW + 2)
    assert recovered.canonical_bytes == first.canonical_bytes
    for function, args in [
        (
            bindings.price,
            dict(
                symbol="SPY",
                option_right="call",
                forward=100.0,
                strike=100.0,
                discount_factor=1.0,
                tte_years=1.0,
                volatility=0.2,
            ),
        ),
        (bindings.sentinel_gate, dict(value=None)),
    ]:
        result = function(**args)
        assert type(result).model_validate_json(result.model_dump_json()).value is None

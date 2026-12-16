"""Synthetic P2-FEATURES-08: CKS G6, CVD G7 and capability refusal cases."""

from __future__ import annotations

import datetime as dt
import json
import os
import shutil
import subprocess
import sys
from decimal import ROUND_DOWN, Decimal, localcontext
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from ceres_contracts.contracts import Bar, PriceValue
from ceres_features.bindings import FeatureBindings
from ceres_features.catalog import FEATURE_CATALOG, flow_feature_specs, validate_catalog
from ceres_features.config import StreamCapability
from ceres_features.dag import FeatureDAG, RootNode
from ceres_features.microstructure import (
    FlowInputs,
    FlowNode,
    SyntheticTrade,
    bar_vwap_approx,
    cks_increments,
    cvd,
    evaluate_flow,
    ofi_cks,
)
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    QuoteObservation,
    StreamKey,
    StreamWatermark,
)
from ceres_registry import load_registry
from ceres_registry.timeutil import local_to_utc_ns

pytestmark = pytest.mark.__getattr__("P2-FEATURES-08")
ROOT = Path(__file__).parents[1]
NS = 1_000_000_000
STEP = 300 * NS


def at(day="2027-03-08", clock="09:30"):
    return local_to_utc_ns(
        dt.date.fromisoformat(day), clock, ZoneInfo("America/New_York")
    )


def stream(kind="quote", symbol="ES", source="synthetic"):
    return StreamKey(source=source, canonical_symbol=symbol, record_type=kind)


def capability(kind="quote", symbol="ES", **changes):
    return StreamCapability(
        stream=stream(kind, symbol), max_age_ns=100 * STEP, **changes
    )


def admitted(i, body, key=None, **changes):
    key = key or stream()
    end = at() + i * NS
    data = dict(
        stream=key,
        slot=i,
        record_id=body.bar_id if isinstance(body, Bar) else body.record_id,
        revision=0,
        sequence_number=i + 1,
        event_time_utc=body.event_time_utc if isinstance(body, Bar) else end,
        available_time_utc=body.available_time_utc if isinstance(body, Bar) else end,
        correlation_id="corr:synthetic",
        entitlement_policy="entitlement:synthetic-flow",
        snapshot_id=f"snapshot:{i}",
        classifications=("accepted",),
        certainty_multiplier=Decimal(1),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=body,
    )
    data.update(changes)
    return AdmittedObservation(**data)


def quote(i, bid="100", ask="101", bid_size="10", ask_size="10", **changes):
    key = changes.pop("key", stream())
    body = QuoteObservation(
        record_id=f"quote:{i}",
        revision=changes.get("revision", 0),
        canonical_symbol=key.canonical_symbol,
        bid=Decimal(str(bid)),
        ask=Decimal(str(ask)),
        bid_size=Decimal(str(bid_size)),
        ask_size=Decimal(str(ask_size)),
    )
    return admitted(i, body, key, **changes)


def trade(i, price="100", size="1", side=None, **changes):
    data = dict(
        stream=stream("trade"),
        slot=i,
        record_id=f"trade:{i}",
        event_time_utc=at() + (i + 1) * NS,
        available_time_utc=at() + (i + 1) * NS,
        price=Decimal(str(price)),
        size=Decimal(str(size)),
        aggressor=side,
        analysis_permitted=True,
        sentinel_status="GREEN",
        certainty_multiplier=Decimal(1),
    )
    data.update(changes)
    return SyntheticTrade(**data)


def bar(
    i,
    *,
    start=None,
    volume="10",
    prices=(100, 103, 99, 102),
    event=None,
    available=None,
):
    start = at() + i * STEP if start is None else start
    end = start + STEP
    event = end if event is None else event
    available = event if available is None else available
    ps = [
        PriceValue(
            schema_version="1.0.0",
            value=Decimal(str(p)),
            tick_size=Decimal("0.01"),
            multiplier=Decimal(1),
            currency="USD",
        )
        for p in prices
    ]
    body = Bar(
        schema_version="1.0.0",
        bar_id=f"bar:{i}",
        instrument_id="synthetic:1",
        start_time_utc=start,
        end_time_utc=end,
        event_time_utc=event,
        received_time_utc=event,
        available_time_utc=available,
        open=ps[0],
        high=ps[1],
        low=ps[2],
        close=ps[3],
        volume=Decimal(volume),
        source="synthetic",
        sequence_number=i + 1,
    )
    return admitted(i, body, stream("bar"))


def inputs(*, quotes=(), trades=(), bars=(), now=None, **changes):
    records = tuple(quotes) + tuple(trades) + tuple(bars)
    clock = (
        max((o.available_time_utc for o in records), default=at())
        if now is None
        else now
    )
    data = dict(
        canonical_symbol="ES",
        anchor_utc=at(),
        as_of_utc=clock,
        bars=tuple(bars),
        quotes=tuple(quotes),
        trades=tuple(trades),
        bar_capability=capability("bar"),
        quote_capability=capability(contiguous_quote_feed=True),
        trade_capability=capability("trade", trade_feed_with_side=True),
    )
    data.update(changes)
    for kind in ("bar", "quote"):
        field = f"{kind}_watermark"
        if field not in data:
            data[field] = watermark(
                data["bars" if kind == "bar" else "quotes"],
                data["as_of_utc"],
                data[f"{kind}_capability"].stream
                if data[f"{kind}_capability"]
                else stream(kind),
            )
    return FlowInputs(**data)


def watermark(records, clock, key):
    current = tuple(o for o in records if o.available_time_utc <= clock)
    return StreamWatermark(
        stream=current[0].stream if current else key,
        last_available_time_utc=max(
            (o.available_time_utc for o in current), default=None
        ),
        last_sequence_number=max((o.sequence_number for o in current), default=None),
        observation_count=len(current),
        log_revision=sum(o.revision for o in current),
        degraded_reasons=(),
        missing_body_count=0,
        dropped_correction_count=0,
        dropped_unadmitted_correction_count=0,
    )


def reframe(data, **changes):
    result = data.model_copy(update=changes)
    return result.model_copy(
        update={
            "bar_watermark": watermark(
                result.bars,
                result.as_of_utc,
                result.bar_capability.stream
                if result.bar_capability
                else stream("bar"),
            ),
            "quote_watermark": watermark(
                result.quotes,
                result.as_of_utc,
                result.quote_capability.stream if result.quote_capability else stream(),
            ),
        }
    )


def values(bundle):
    return {f.name: f for f in bundle.features}


@pytest.fixture(scope="module")
def bindings(tmp_path_factory):
    """ES is mapped to a temporary synthetic RTH schedule, not an ES fact."""
    root = tmp_path_factory.mktemp("flow-registry")
    shutil.copytree(ROOT / "src/ceres_registry/data", root, dirs_exist_ok=True)
    cal = json.loads((root / "calendars/nyse-arca-core.json").read_text())
    cal.update(
        calendar_id="synthetic-flow:1",
        revision_id="synthetic-flow:1",
        series_id="synthetic-flow",
        evidence_note="Synthetic ES RTH mapping for flow formula tests only.",
    )
    (root / "calendars/synthetic-flow.json").write_text(json.dumps(cal))
    path = root / "instruments/es.json"
    instrument = json.loads(path.read_text())
    instrument["session_calendar_series"] = "synthetic-flow"
    instrument["evidence_note"] = (
        "Synthetic calendar mapping; not a real ES session claim."
    )
    path.write_text(json.dumps(instrument))
    return FeatureBindings(load_registry(root))


def golden_quotes():
    return tuple(
        quote(i, *row)
        for i, row in enumerate(
            [
                ("7128.00", "7128.25", "50", "40"),
                ("7128.25", "7128.50", "30", "45"),
                ("7128.25", "7128.50", "45", "35"),
                ("7128.00", "7128.50", "60", "35"),
                ("7128.00", "7128.25", "60", "25"),
            ]
        )
    )


def test_g6_cks_formula_and_new_quote_depth(bindings):
    quotes = golden_quotes()
    assert cks_increments(tuple(q.body for q in quotes)) == (70, 25, -45, -25)
    result = values(ofi_cks(inputs(quotes=quotes), bindings))
    assert result["flow.ofi_cks.es"].value == 25
    depth = (
        sum(((q.body.bid_size + q.body.ask_size) / 2 for q in quotes[1:]), Decimal(0))
        / 4
    )
    assert depth == Decimal("41.875")
    assert float(result["flow.ofi_cks_norm.es"].value) == pytest.approx(
        float(Decimal(25) / depth), abs=1e-12
    )


def test_g7_side_quote_tick_and_zero_tick_carry(bindings):
    quotes = (
        quote(0, "7128.00", "7128.25"),
        quote(
            1,
            "7127.75",
            "7128.25",
            event_time_utc=at() + 4 * NS + NS // 2,
            available_time_utc=at() + 4 * NS + NS // 2,
        ),
    )
    specs = [
        ("7128.25", 10, "BUY"),
        ("7128.00", 15, None),
        ("7128.125", 8, None),
        ("7128.125", 4, None),
        ("7128.00", 6, None),
        ("7128.00", 5, None),
    ]
    trades = tuple(
        trade(i, p, str(size), side) for i, (p, size, side) in enumerate(specs)
    )
    result = values(cvd(inputs(quotes=quotes, trades=trades), bindings))
    expected = sum(
        (
            Decimal(s) * size
            for s, size in zip([1, -1, 1, 1, -1, -1], [10, 15, 8, 4, 6, 5], strict=True)
        ),
        Decimal(0),
    )
    assert result["flow.cvd.es"].value == expected == Decimal(-4)
    assert result["flow.cvd_unclassified_ratio.es"].value == 0
    assert "SYNTHETIC_CVD_ONLY" in result["flow.cvd.es"].reason_codes


def test_bar_vwap_is_approximate_and_volume_weighted(bindings):
    bars = (bar(0, volume="2"), bar(1, volume="3", prices=(102, 106, 101, 104)))
    expected = (
        sum(
            (
                ((o.body.high.value + o.body.low.value + o.body.close.value) / 3)
                * o.body.volume
                for o in bars
            ),
            Decimal(0),
        )
        / 5
    )
    result = bar_vwap_approx(inputs(bars=bars), bindings).features[0]
    assert float(result.value) == pytest.approx(float(expected), abs=1e-12)
    assert (
        result.name == "flow.bar_vwap_approx.es"
        and "BAR_VWAP_APPROXIMATE" in result.reason_codes
    )
    assert (
        bar_vwap_approx(inputs(bars=(bar(0, volume="0"),)), bindings).features[0].value
        is None
    )


@pytest.mark.parametrize("operation", ["ofi", "cvd"])
def test_capability_gate_off_refuses_even_complete_data(bindings, operation):
    data = inputs(
        quotes=golden_quotes(),
        trades=(trade(0, side="BUY"),),
        quote_capability=capability(),
        trade_capability=capability("trade"),
    )
    output = ofi_cks(data, bindings) if operation == "ofi" else cvd(data, bindings)
    assert all(
        f.status == "INSUFFICIENT_DATA" and f.value is None for f in output.features
    )


@pytest.mark.parametrize("symbol", ["SPX", "VIX", "VIX1D"])
def test_index_streams_are_refused(bindings, symbol):
    data = inputs(
        canonical_symbol=symbol,
        quote_capability=capability(symbol=symbol, contiguous_quote_feed=True),
    )
    output = ofi_cks(data, bindings)
    assert all(f.status == "UNSUPPORTED_INSTRUMENT" for f in output.features)


@pytest.mark.parametrize("bid,ask", [(101, 100), (100, 100), (0, 101)])
def test_ofi_rejects_invalid_quotes_without_bridging(bindings, bid, ask):
    quotes = (quote(0), quote(1, bid, ask), quote(2))
    result = ofi_cks(inputs(quotes=quotes), bindings)
    assert all(
        f.status == "INSUFFICIENT_DATA" and f.value is None for f in result.features
    )


def test_quote_rule_uses_strict_availability_and_no_future_event(bindings):
    first = trade(0, "101")
    equal = quote(
        0,
        "100",
        "101",
        event_time_utc=first.event_time_utc,
        available_time_utc=first.available_time_utc,
    )
    result = values(
        cvd(
            inputs(
                quotes=(equal,), trades=(first,), trade_capability=capability("trade")
            ),
            bindings,
        )
    )
    assert result["flow.cvd.es"].value is None
    assert result["flow.cvd_unclassified_ratio.es"].value == 1
    delayed = trade(
        0, "101", event_time_utc=at() + NS, available_time_utc=at() + 3 * NS
    )
    future_quote = quote(
        0, "100", "101", event_time_utc=at() + 2 * NS, available_time_utc=at() + 2 * NS
    )
    assert (
        values(
            cvd(
                inputs(
                    quotes=(future_quote,),
                    trades=(delayed,),
                    trade_capability=capability("trade"),
                ),
                bindings,
            )
        )["flow.cvd.es"].value
        is None
    )


def test_unclassified_ratio_counts_trades_not_size_and_is_not_zero_side(bindings):
    trades = (trade(0, "101", "1", "BUY"), trade(1, "101", "100"))
    result = values(cvd(inputs(trades=trades, quote_capability=None), bindings))
    assert result["flow.cvd.es"].value == 1
    assert result["flow.cvd_unclassified_ratio.es"].value == Decimal("0.5")
    assert "UNCLASSIFIED_TRADES" in result["flow.cvd.es"].reason_codes
    midpoint = quote(0, "100", "102")
    assert (
        values(
            cvd(
                inputs(
                    quotes=(midpoint,),
                    trades=(trade(0, "101"),),
                    trade_capability=capability("trade"),
                ),
                bindings,
            )
        )["flow.cvd.es"].value
        is None
    )


def test_side_flags_win_and_unused_bad_quotes_do_not_poison(bindings):
    trades = (trade(0, "100", "2", "BUY"), trade(1, "100", "3", "SELL"))
    bad = quote(0, sentinel_status="RED", ingest_gap=True)
    result = values(cvd(inputs(quotes=(bad,), trades=trades), bindings))
    assert result["flow.cvd.es"].value == -1
    clean = values(cvd(inputs(trades=trades, quote_capability=None), bindings))
    assert result == clean


def test_crossed_quote_is_discarded_for_cvd_and_valid_prior_quote_is_used(bindings):
    quotes = (quote(0, "100", "101"), quote(1, "102", "101"))
    result = values(
        cvd(
            inputs(
                quotes=quotes,
                trades=(
                    trade(
                        0,
                        "101",
                        event_time_utc=at() + 2 * NS,
                        available_time_utc=at() + 2 * NS,
                    ),
                ),
                trade_capability=capability("trade"),
            ),
            bindings,
        )
    )
    assert result["flow.cvd.es"].value == 1


def test_closing_bar_with_late_event_stamp_is_retained_after_availability():
    local = FeatureBindings(load_registry())
    end = at("2026-12-24", "13:00")
    # One synthetic bar spans the known half-day for this membership regression.
    entry = bar(0, start=end - STEP, event=end + NS, available=end + 2 * NS)
    body = entry.body.model_copy(update={"start_time_utc": at("2026-12-24", "09:30")})
    entry = entry.model_copy(update={"stream": stream("bar", "SPY"), "body": body})
    data = inputs(
        bars=(entry,),
        canonical_symbol="SPY",
        anchor_utc=at("2026-12-24", "09:30"),
        now=end + NS,
        bar_capability=capability("bar", "SPY"),
    )
    assert bar_vwap_approx(data, local).features[0].value is None
    assert (
        bar_vwap_approx(reframe(data, as_of_utc=end + 2 * NS), local).features[0].value
        is not None
    )


@pytest.mark.parametrize(
    "fault", ["gap", "slot", "red", "missing_open", "unknown_session"]
)
def test_bar_refusal_matrix(bindings, fault):
    bars = [bar(0), bar(1), bar(2)]
    if fault == "gap":
        bars[1] = bars[1].model_copy(update={"ingest_gap": True})
    elif fault == "slot":
        bars.pop(1)
    elif fault == "red":
        bars[1] = bars[1].model_copy(update={"sentinel_status": "UNKNOWN"})
    elif fault == "missing_open":
        bars.pop(0)
    data = inputs(bars=bars)
    if fault == "unknown_session":
        data = data.model_copy(update={"anchor_utc": at() + NS})
    result = bar_vwap_approx(data, bindings).features[0]
    assert result.value is None


def test_wire_models_reject_vendor_fields_and_non_synthetic_trade_sources():
    data = trade(0).model_dump()
    for field in ("vendor_iv", "delta"):
        with pytest.raises(ValidationError):
            SyntheticTrade.model_validate(dict(data, **{field: Decimal(1)}))
    with pytest.raises(ValidationError):
        SyntheticTrade.model_validate(dict(data, stream=stream("trade", source="ibkr")))


@pytest.mark.parametrize(
    "field", ["sentinel_status", "analysis_permitted", "certainty_multiplier"]
)
def test_synthetic_trade_requires_explicit_quality_fields(field):
    data = trade(0).model_dump()
    data.pop(field)
    with pytest.raises(ValidationError):
        SyntheticTrade.model_validate(data)


@pytest.mark.parametrize(
    "changes",
    [
        dict(sentinel_status="UNKNOWN"),
        dict(analysis_permitted=False),
        dict(certainty_multiplier=Decimal(0)),
    ],
)
def test_synthetic_trade_quality_refuses_analysis(bindings, changes):
    data = inputs(trades=(trade(0, side="BUY", **changes),))
    assert all(f.status == "SENTINEL_ABSTAIN" for f in cvd(data, bindings).features)


def test_quote_correction_rebuilds_logical_slots(bindings):
    before = inputs(quotes=golden_quotes())
    first = ofi_cks(before, bindings)
    time = before.as_of_utc + NS
    quotes = list(before.quotes)
    old = quotes[1]
    quotes[1] = old.model_copy(
        update={
            "revision": 1,
            "sequence_number": 100,
            "available_time_utc": time,
            "body": old.body.model_copy(
                update={"revision": 1, "bid_size": Decimal(60)}
            ),
        }
    )
    changed = ofi_cks(reframe(before, as_of_utc=time, quotes=tuple(quotes)), bindings)
    expected = sum(cks_increments(tuple(q.body for q in quotes)), Decimal(0))
    assert changed.features[0].value == expected
    assert first == ofi_cks(before, bindings)


def test_late_historical_quote_correction_uses_newest_stream_freshness(bindings):
    quotes = list(golden_quotes())
    latest = at() + 100 * NS
    old = quotes[1]
    quotes[1] = old.model_copy(
        update={
            "revision": 1,
            "available_time_utc": latest,
            "classifications": ("accepted", "correction"),
            "body": old.body.model_copy(
                update={"revision": 1, "bid_size": Decimal(60)}
            ),
        }
    )
    quotes.append(
        quote(
            5,
            "7128.00",
            "7128.25",
            "61",
            "25",
            event_time_utc=latest,
            available_time_utc=latest,
        )
    )
    data = inputs(
        quotes=quotes,
        quote_capability=StreamCapability(
            stream=stream(), max_age_ns=NS, contiguous_quote_feed=True
        ),
    )
    expected = sum(cks_increments(tuple(q.body for q in quotes)), Decimal(0))
    assert values(ofi_cks(data, bindings))["flow.ofi_cks.es"].value == expected


def test_freshness_uses_newest_contributor_and_ambient_context_is_irrelevant(bindings):
    data = inputs(
        quotes=golden_quotes(),
        quote_capability=StreamCapability(
            stream=stream(), max_age_ns=1, contiguous_quote_feed=True
        ),
    )
    result = ofi_cks(data, bindings)
    assert result.features[0].value == 25
    with localcontext() as context:
        context.prec = 8
        context.rounding = ROUND_DOWN
        assert ofi_cks(data, bindings) == result
    expired = ofi_cks(
        data.model_copy(update={"as_of_utc": data.as_of_utc + 2}), bindings
    )
    assert expired.features[0].status == "STALE_INPUT"


def graph(bindings):
    return FeatureDAG(
        [
            RootNode("flow_inputs"),
            FlowNode(bindings, "related_flow_vwap"),
            FlowNode(bindings, "related_flow_ofi"),
            FlowNode(bindings, "related_flow_cvd"),
        ]
    )


@settings(max_examples=12, deadline=None)
@given(st.integers(min_value=1, max_value=4), st.integers(min_value=1, max_value=100))
def test_dag_correction_cutoff_cold_and_future_parity(split, size):
    # G6 can use the real ES Globex calendar: this session starts the prior evening.
    local = FeatureBindings(load_registry())
    quotes = golden_quotes()
    base = inputs(
        quotes=quotes,
        session_kind="globex",
        anchor_utc=local_to_utc_ns(
            dt.date(2027, 3, 7), "17:00", ZoneInfo("America/Chicago")
        ),
    )
    fast, slow = graph(local), graph(local)
    early = reframe(
        base, quotes=quotes[:split], as_of_utc=quotes[split - 1].available_time_utc
    )
    fast.stabilize({"flow_inputs": early}, as_of_utc=early.as_of_utc)
    slow.stabilize({"flow_inputs": early}, as_of_utc=early.as_of_utc, cutoff=False)
    corrected = list(quotes)
    latest = base.as_of_utc + NS
    corrected[1] = quotes[1].model_copy(
        update={
            "revision": 1,
            "sequence_number": 100,
            "available_time_utc": latest,
            "body": quotes[1].body.model_copy(
                update={"revision": 1, "bid_size": Decimal(size)}
            ),
        }
    )
    final = reframe(base, quotes=tuple(corrected), as_of_utc=latest)
    a = fast.stabilize({"flow_inputs": final}, as_of_utc=latest)
    b = slow.stabilize({"flow_inputs": final}, as_of_utc=latest, cutoff=False)
    c = graph(local).stabilize({"flow_inputs": final}, as_of_utc=latest)
    assert dict(a.canonical_bytes) == dict(b.canonical_bytes) == dict(c.canonical_bytes)
    future = quote(5, available_time_utc=latest + NS, event_time_utc=latest + NS)
    assert evaluate_flow(final, local) == evaluate_flow(
        final.model_copy(update={"quotes": final.quotes + (future,)}), local
    )
    assert type(evaluate_flow(final, local)).model_validate_json(
        evaluate_flow(final, local).model_dump_json()
    ) == evaluate_flow(final, local)


def test_catalog_and_integrity(bindings):
    validate_catalog(FEATURE_CATALOG)
    assert len(flow_feature_specs(("spy",))) == 5
    assert {s.name for s in flow_feature_specs()} <= {s.name for s in FEATURE_CATALOG}
    assert any(s.group == "price" for s in FEATURE_CATALOG)
    assert all(s.tests and s.expected_range for s in FEATURE_CATALOG)
    with pytest.raises(ValueError):
        flow_feature_specs(("SPY",))
    entry = quote(0)
    with pytest.raises(FeatureIntegrityError):
        ofi_cks(inputs(quotes=(entry, entry)), bindings)


def test_zero_depth_refuses_only_normalization(bindings):
    quotes = (
        quote(0, bid_size="0", ask_size="0"),
        quote(1, bid_size="0", ask_size="0"),
    )
    result = values(ofi_cks(inputs(quotes=quotes), bindings))
    assert result["flow.ofi_cks.es"].value == 0
    assert result["flow.ofi_cks_norm.es"].value is None


def test_side_flag_requires_its_capability(bindings):
    data = inputs(
        quotes=(quote(0, "100", "102"),),
        trades=(trade(0, "100", "3", "BUY"),),
        trade_capability=capability("trade"),
    )
    assert values(cvd(data, bindings))["flow.cvd.es"].value == -3


def test_future_inputs_and_input_permutations_do_not_change_outputs(bindings):
    data = inputs(quotes=golden_quotes(), trades=(trade(0, "7128.25", "2", "BUY"),))
    original = evaluate_flow(data, bindings)
    future = trade(
        1,
        "7000",
        "100",
        available_time_utc=data.as_of_utc + NS,
        event_time_utc=data.as_of_utc + NS,
    )
    assert (
        evaluate_flow(
            data.model_copy(
                update={
                    "trades": data.trades + (future,),
                    "quotes": tuple(reversed(data.quotes)),
                }
            ),
            bindings,
        )
        == original
    )


def test_latest_unused_quote_does_not_refresh_cvd_quote_dependency(bindings):
    quotes = (
        quote(0),
        quote(1, event_time_utc=at() + 5 * NS, available_time_utc=at() + 5 * NS),
    )
    data = inputs(
        quotes=quotes,
        trades=(trade(0, "101"),),
        trade_capability=capability("trade"),
        quote_capability=StreamCapability(
            stream=stream(), max_age_ns=2 * NS, contiguous_quote_feed=True
        ),
    )
    assert values(cvd(data, bindings))["flow.cvd.es"].status == "STALE_INPUT"


def test_unused_future_event_quote_does_not_poison_fallback(bindings):
    quotes = (
        quote(0),
        quote(
            1,
            event_time_utc=at() + 3 * NS,
            available_time_utc=at() + 3 * NS,
            sentinel_status="RED",
        ),
    )
    data = inputs(
        quotes=quotes, trades=(trade(0, "101"),), trade_capability=capability("trade")
    )
    assert values(cvd(data, bindings))["flow.cvd.es"].value == 1


@pytest.mark.parametrize("quote_path", [False, True])
def test_actual_gaps_refuse_contiguous_quote_computations(bindings, quote_path):
    quotes = (quote(0), quote(1, ingest_gap=True))
    data = inputs(
        quotes=quotes,
        trades=(
            trade(
                0, "101", event_time_utc=at() + 2 * NS, available_time_utc=at() + 2 * NS
            ),
        ),
        trade_capability=capability("trade"),
    )
    result = cvd(data, bindings) if quote_path else ofi_cks(data, bindings)
    assert all(f.status == "SEQUENCE_GAP" for f in result.features)


def test_mismatched_quote_source_cannot_grant_cvd_capability(bindings):
    other = StreamCapability(
        stream=stream(source="other"), contiguous_quote_feed=True, max_age_ns=STEP
    )
    result = cvd(
        inputs(
            trades=(trade(0, side="BUY"),),
            trade_capability=capability("trade"),
            quote_capability=other,
        ),
        bindings,
    )
    assert all(f.status == "INSUFFICIENT_DATA" for f in result.features)


def test_wire_overflow_refuses_without_losing_other_features(bindings):
    data = inputs(
        trades=(trade(0, size="9E308", side="BUY"), trade(1, size="9E308", side="BUY"))
    )
    result = values(cvd(data, bindings))
    assert result["flow.cvd.es"].status == "INSUFFICIENT_DATA"
    assert result["flow.cvd_unclassified_ratio.es"].value == 0


def test_real_admission_missing_quote_body_refuses_continuity(bindings):
    from p2_features_fixtures import make_config, make_disposition, make_storage_record

    from ceres_features.watermark import admit

    quotes = golden_quotes()[:3]
    records = [
        make_storage_record(
            source="synthetic",
            record_type="quote",
            record_id=q.record_id,
            canonical_symbol="ES",
            event_time_utc=q.event_time_utc,
            available_time_utc=q.event_time_utc + NS,
            sequence_number=i + 1,
        )
        for i, q in enumerate(quotes)
    ]
    dispositions = [
        make_disposition(record, arrival_index=i, order_index=i)
        for i, record in enumerate(records)
    ]
    bodies = {
        ("synthetic", "quote", q.record_id, 0): q.body
        for i, q in enumerate(quotes)
        if i != 1
    }
    now = at() + 4 * NS
    batch = admit(
        [dispositions],
        bodies,
        as_of_utc=now,
        config=make_config(capabilities=(capability(contiguous_quote_feed=True),)),
    )
    admitted_quotes = batch.logs[0].observations
    state = batch.watermark.streams[0]
    assert tuple(q.slot for q in admitted_quotes) == (0, 1)
    assert not any(q.ingest_gap for q in admitted_quotes)
    assert state.degraded_reasons == ("BODY_MISSING",)
    data = inputs(
        quotes=admitted_quotes,
        quote_watermark=state,
        now=now,
        trades=(trade(0, "7128.25", event_time_utc=now, available_time_utc=now),),
        trade_capability=capability("trade"),
    )
    for result in (ofi_cks(data, bindings), cvd(data, bindings)):
        assert all(
            f.value is None and "BODY_MISSING" in f.reason_codes
            for f in result.features
        )
    side = data.model_copy(
        update={
            "trades": (
                trade(
                    0, "7128.25", side="BUY", event_time_utc=now, available_time_utc=now
                ),
            ),
            "trade_capability": capability("trade", trade_feed_with_side=True),
        }
    )
    assert values(cvd(side, bindings))["flow.cvd.es"].value == 1


@pytest.mark.parametrize("target", [0, 2])
def test_real_admission_correction_watermark_works_without_a_new_ordinary_quote(
    bindings, target
):
    from p2_features_fixtures import make_config, make_disposition, make_storage_record

    from ceres_features.watermark import admit

    quotes = golden_quotes()[:3]
    records = [
        make_storage_record(
            source="synthetic",
            record_type="quote",
            record_id=q.record_id,
            canonical_symbol="ES",
            event_time_utc=q.event_time_utc,
            available_time_utc=q.event_time_utc + NS,
            sequence_number=i + 1,
        )
        for i, q in enumerate(quotes)
    ]
    corrected = quotes[target].body.model_copy(
        update={"revision": 1, "bid_size": Decimal(60)}
    )
    correction = make_storage_record(
        source="synthetic",
        record_type="quote",
        record_id=corrected.record_id,
        revision=1,
        canonical_symbol="ES",
        event_time_utc=quotes[target].event_time_utc,
        available_time_utc=at() + 10 * NS,
        sequence_number=10,
    )
    dispositions = [
        make_disposition(record, arrival_index=i, order_index=i)
        for i, record in enumerate(records)
    ]
    dispositions.append(
        make_disposition(
            correction,
            classifications=("accepted", "correction"),
            arrival_index=3,
            order_index=3,
        )
    )
    bodies = {("synthetic", "quote", q.record_id, 0): q.body for q in quotes}
    bodies[("synthetic", "quote", corrected.record_id, 1)] = corrected
    batch = admit(
        [dispositions],
        bodies,
        as_of_utc=at() + 11 * NS,
        config=make_config(capabilities=(capability(contiguous_quote_feed=True),)),
    )
    current = batch.logs[0].observations
    marker = batch.watermark.streams[0]
    assert marker.last_available_time_utc == at() + 3 * NS
    assert max(q.available_time_utc for q in current) == at() + 10 * NS
    data = inputs(
        quotes=current,
        quote_watermark=marker,
        now=at() + 11 * NS,
        trades=(
            trade(
                0,
                "7129",
                event_time_utc=at() + 11 * NS,
                available_time_utc=at() + 11 * NS,
            ),
        ),
        trade_capability=capability("trade"),
    )
    assert values(ofi_cks(data, bindings))["flow.ofi_cks.es"].value is not None
    assert values(cvd(data, bindings))["flow.cvd.es"].value == 1


@pytest.mark.parametrize("fault", ["missing", "count", "stream", "future"])
def test_quote_watermark_is_required_and_must_match_the_visible_log(bindings, fault):
    data = inputs(quotes=golden_quotes())
    marker = data.quote_watermark
    if fault == "missing":
        marker = None
    elif fault == "count":
        marker = marker.model_copy(update={"observation_count": 4})
    elif fault == "stream":
        marker = marker.model_copy(update={"stream": stream(symbol="SPY")})
    else:
        marker = marker.model_copy(
            update={"last_available_time_utc": data.as_of_utc + 1}
        )
    result = ofi_cks(data.model_copy(update={"quote_watermark": marker}), bindings)
    assert all(
        f.status == "INSUFFICIENT_DATA" and f.value is None for f in result.features
    )


def test_real_admission_bar_correction_uses_ordinary_arrival_watermark(bindings):
    from p2_features_fixtures import make_config, make_disposition, make_storage_record

    from ceres_features.watermark import admit

    entries = [bar(i, available=at() + (i + 1) * STEP + NS) for i in range(2)]
    records = [
        make_storage_record(
            source="synthetic",
            record_type="bar",
            record_id=o.record_id,
            canonical_symbol="ES",
            event_time_utc=o.event_time_utc,
            available_time_utc=o.available_time_utc,
            sequence_number=o.sequence_number,
        )
        for o in entries
    ]
    corrected = entries[0].body.model_copy(
        update={"sequence_number": 10, "available_time_utc": at() + 2 * STEP + 10 * NS}
    )
    correction = make_storage_record(
        source="synthetic",
        record_type="bar",
        record_id=corrected.bar_id,
        revision=1,
        canonical_symbol="ES",
        event_time_utc=corrected.event_time_utc,
        available_time_utc=corrected.available_time_utc,
        sequence_number=10,
    )
    dispositions = [
        make_disposition(r, arrival_index=i, order_index=i)
        for i, r in enumerate(records)
    ]
    dispositions.append(
        make_disposition(
            correction,
            classifications=("accepted", "correction"),
            arrival_index=2,
            order_index=2,
        )
    )
    bodies = {("synthetic", "bar", o.record_id, 0): o.body for o in entries}
    bodies[("synthetic", "bar", corrected.bar_id, 1)] = corrected
    now = correction.available_time_utc + NS
    batch = admit(
        [dispositions],
        bodies,
        as_of_utc=now,
        config=make_config(capabilities=(capability("bar"),)),
    )
    marker = batch.watermark.streams[0]
    assert marker.last_available_time_utc < max(
        o.available_time_utc for o in batch.logs[0].observations
    )
    data = inputs(bars=batch.logs[0].observations, bar_watermark=marker, now=now)
    assert bar_vwap_approx(data, bindings).features[0].value is not None


@pytest.mark.parametrize(
    "reason",
    [
        "BODY_MISSING",
        "CORRECTION_BEYOND_RETENTION",
        "CORRECTION_TARGET_NEVER_ADMITTED",
        "INGEST_GAP",
    ],
)
def test_admission_degradation_prevents_quote_path_bridging(bindings, reason):
    data = inputs(quotes=golden_quotes())
    marker = data.quote_watermark.model_copy(
        update={
            "degraded_reasons": (reason,),
            "missing_body_count": 1 if reason == "BODY_MISSING" else 0,
        }
    )
    result = ofi_cks(data.model_copy(update={"quote_watermark": marker}), bindings)
    assert all(f.value is None and reason in f.reason_codes for f in result.features)


def test_bar_watermark_missing_or_degraded_refuses_vwap(bindings):
    data = inputs(bars=(bar(0), bar(1)))
    assert (
        bar_vwap_approx(data.model_copy(update={"bar_watermark": None}), bindings)
        .features[0]
        .value
        is None
    )
    marker = data.bar_watermark.model_copy(
        update={"degraded_reasons": ("BODY_MISSING",), "missing_body_count": 1}
    )
    result = bar_vwap_approx(
        data.model_copy(update={"bar_watermark": marker}), bindings
    ).features[0]
    assert result.value is None and "BODY_MISSING" in result.reason_codes


def test_real_es_rth_still_refuses_without_a_verified_rth_mapping():
    data = inputs(quotes=golden_quotes())
    result = ofi_cks(data, FeatureBindings(load_registry()))
    assert all(
        f.status == "INSUFFICIENT_DATA" and "SESSION_UNKNOWN" in f.reason_codes
        for f in result.features
    )


def test_bar_crossing_session_boundary_is_refused():
    local = FeatureBindings(load_registry())
    end = at("2026-12-24", "13:00")
    entry = bar(0, start=end - STEP // 2)
    entry = entry.model_copy(update={"stream": stream("bar", "SPY")})
    data = inputs(
        bars=(entry,),
        canonical_symbol="SPY",
        anchor_utc=at("2026-12-24", "09:30"),
        bar_capability=capability("bar", "SPY"),
    )
    output = bar_vwap_approx(data, local).features[0]
    assert output.value is None and "SESSION_STRADDLE" in output.reason_codes


def test_two_hash_seeds_have_identical_flow_bytes():
    program = """
import sys
sys.path.insert(0,"tests")
from test_p2_features_flow import *
from ceres_features.canonical import model_sha256
local=FeatureBindings(load_registry())
data=inputs(quotes=golden_quotes(),session_kind="globex",anchor_utc=local_to_utc_ns(dt.date(2027,3,7),"17:00",ZoneInfo("America/Chicago")))
result=evaluate_flow(data,local)
print(result.model_dump_json())
print(model_sha256(result))
"""
    outputs = [
        subprocess.check_output(
            [sys.executable, "-c", program],
            cwd=ROOT,
            env=dict(os.environ, PYTHONHASHSEED=seed),
            text=True,
        )
        for seed in ("0", "4242")
    ]
    assert outputs[0] == outputs[1]

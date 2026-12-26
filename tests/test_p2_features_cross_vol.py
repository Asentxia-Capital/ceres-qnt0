"""Synthetic formula, calendar and evidence regressions for P2-FEATURES-09."""

from __future__ import annotations

import datetime as dt
import json
import math
import shutil
from decimal import Decimal, localcontext
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from ceres_contracts.contracts import Bar, PriceValue
from ceres_features.bindings import FeatureBindings
from ceres_features.canonical import model_sha256
from ceres_features.catalog import cross_vol_feature_specs
from ceres_features.config import StreamCapability
from ceres_features.cross_market import (
    ContractEvidence,
    CrossConfig,
    CrossInputs,
    CrossMarketNode,
    Dividend,
    DividendSchedule,
    agreement,
    basis,
    carry,
    evaluate_cross_market,
    fair_value,
    roll_carry,
    select_pair,
)
from ceres_features.dag import FeatureDAG, RootNode
from ceres_features.models import (
    AdmittedObservation,
    IndexLevelObservation,
    QuoteObservation,
    RateObservation,
    StreamKey,
    StreamWatermark,
)
from ceres_features.volatility import (
    VolatilityNode,
    constant_maturity_vol,
    evaluate_volatility,
    normalize_volatility,
)
from ceres_registry import Registry, load_registry
from ceres_registry.timeutil import local_to_utc_ns

pytestmark = pytest.mark.__getattr__("P2-FEATURES-09")
D = Decimal
NS = 1_000_000_000
ROOT = Path(__file__).parents[1]
DAY = dt.date(2026, 12, 16)
NEAR = DAY + dt.timedelta(days=98)
FAR = NEAR + dt.timedelta(days=91)


def at(day=DAY, clock="12:00"):
    return local_to_utc_ns(day, clock, ZoneInfo("America/New_York"))


def observation(
    symbol,
    value,
    *,
    slot=0,
    event=None,
    available=None,
    kind=None,
    source="synthetic",
    revision=0,
    **changes,
):
    event = at() if event is None else event
    available = event if available is None else available
    kind = kind or (
        "index-level"
        if symbol in {"SPX", "VIX", "VIX1D", "VIX9D", "VIX3M"}
        else "quote"
    )
    key = StreamKey(source=source, canonical_symbol=symbol, record_type=kind)
    rid = f"record:{symbol}-{slot}"
    common = dict(record_id=rid, revision=revision, canonical_symbol=symbol)
    if kind == "index-level":
        body = IndexLevelObservation(**common, level=D(str(value)))
    elif kind == "rate":
        body = RateObservation(
            **common,
            rate_id="rate:synthetic",
            value=D(str(value)),
            convention="ACT/360",
        )
    elif kind == "bar":
        p = PriceValue(
            schema_version="1.0.0",
            value=D(str(value)),
            tick_size=D("0.01"),
            multiplier=D(1),
            currency="USD",
        )
        body = Bar(
            schema_version="1.0.0",
            bar_id=rid,
            instrument_id="synthetic:1",
            start_time_utc=event - 60 * NS,
            end_time_utc=event,
            event_time_utc=event,
            received_time_utc=event,
            available_time_utc=available,
            open=p,
            high=p,
            low=p,
            close=p,
            volume=D(0),
            source=source,
            sequence_number=slot + 1,
        )
    else:
        body = QuoteObservation(
            **common,
            bid=D(str(value)) - D("0.01"),
            ask=D(str(value)) + D("0.01"),
            bid_size=D(1),
            ask_size=D(1),
        )
    data = dict(
        stream=key,
        slot=slot,
        record_id=rid,
        revision=revision,
        sequence_number=slot + 1,
        event_time_utc=event,
        available_time_utc=available,
        correlation_id="corr:synthetic",
        entitlement_policy="entitlement:synthetic",
        snapshot_id="snapshot:synthetic",
        classifications=("accepted",),
        certainty_multiplier=D(1),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=body,
    )
    data.update(changes)
    return AdmittedObservation(**data)


def request(
    *observations,
    clock=None,
    contracts=(),
    dividends=None,
    delay=0,
    age=3600 * NS,
    **changes,
):
    clock = (
        max((o.available_time_utc for o in observations), default=at())
        if clock is None
        else clock
    )
    streams = sorted({o.stream for o in observations})
    caps = tuple(
        StreamCapability(
            stream=k,
            max_age_ns=age,
            declared_delay_ns=delay if k.canonical_symbol in {"ES", "VX"} else 0,
        )
        for k in streams
    )
    marks = []
    for key in streams:
        items = [
            o for o in observations if o.stream == key and o.available_time_utc <= clock
        ]
        if items:
            marks.append(
                StreamWatermark(
                    stream=key,
                    last_available_time_utc=max(o.available_time_utc for o in items),
                    last_sequence_number=max(o.sequence_number for o in items),
                    observation_count=max(o.slot for o in items) + 1,
                    log_revision=1,
                    degraded_reasons=(),
                    missing_body_count=0,
                    dropped_correction_count=0,
                    dropped_unadmitted_correction_count=0,
                )
            )
    data = dict(
        as_of_utc=clock,
        config=CrossConfig(
            sync_tolerance_ns=120 * NS, agreement_bars=1, min_abs_return=D("0.001")
        ),
        observations=tuple(observations),
        capabilities=caps,
        watermarks=tuple(marks),
        contracts=contracts,
        dividends=dividends,
    )
    data.update(changes)
    return CrossInputs(**data)


def contract(obs, expiration=NEAR, **changes):
    return ContractEvidence(
        **dict(
            dict(
                source=obs.stream.source,
                record_id=obs.record_id,
                expiration=expiration,
                available_time_utc=obs.available_time_utc,
                evidence_ref="evidence:synthetic-contract",
            ),
            **changes,
        )
    )


def schedule(start=DAY, end=FAR, dividends=None, **changes):
    return DividendSchedule(
        **dict(
            dict(
                start_exclusive=start,
                end_inclusive=end,
                available_time_utc=at(),
                fresh_until_utc=at() + 3600 * NS,
                evidence_ref="evidence:synthetic-dividends",
                dividends=tuple(
                    dividends or (Dividend(ex_date=NEAR, amount=D("24.50")),)
                ),
            ),
            **changes,
        )
    )


def values(result):
    return {f.name: f for f in result.features}


def test_raw_vix_ratios_use_synchronized_index_levels_only(bindings):
    vix = observation("VIX", 20, event=at() - 5 * NS)
    vix1d = observation("VIX1D", 30, event=at() - 5 * NS, available=at())
    vix9d = observation("VIX9D", 12, event=at() - 5 * NS)
    inputs = request(vix, vix1d, vix9d, clock=at())
    features = values(evaluate_volatility(inputs, bindings))
    assert features["vol.vix1d_vix_ratio"].value == D("1.5")
    assert features["vol.vix9d_vix_ratio"].value == D("0.6")
    assert features["vol.vix9d_vix_ratio_norm"].value != D("0.6")
    assert features["vol.vix1d_vix_ratio"].input_watermark_utc == at()
    assert features["vol.vix1d_vix_ratio"].inputs_sha256

    midpoint = observation("VIX1D", 30, kind="quote")
    no_level = values(evaluate_volatility(request(vix, midpoint), bindings))
    assert no_level["vol.vix1d_vix_ratio"].value is None


@pytest.mark.parametrize(
    "fault", ("future", "stale", "misaligned", "sentinel", "registry")
)
def test_raw_vix_ratio_refuses_unusable_evidence(bindings, fault):
    vix = observation("VIX", 20)
    vix1d = observation("VIX1D", 30)
    clock = at()
    age = 10 * NS
    if fault == "future":
        vix1d = observation("VIX1D", 30, available=at() + NS)
    elif fault == "stale":
        clock += 11 * NS
    elif fault == "misaligned":
        vix1d = observation("VIX1D", 30, event=at() - 121 * NS)
        age = 300 * NS
    elif fault == "sentinel":
        vix1d = observation(
            "VIX1D", 30, analysis_permitted=False, sentinel_status="RED"
        )
    else:
        bindings = FeatureBindings(load_registry())

    inputs = request(vix, vix1d, clock=clock, age=age)
    feature = values(evaluate_volatility(inputs, bindings))["vol.vix1d_vix_ratio"]
    assert feature.value is None and feature.status != "OK"


def test_raw_vix_ratios_do_not_resurrect_older_healthy_denominator(bindings):
    older_vix = observation("VIX", 20, event=at() - 6 * NS)
    new_vix = observation(
        "VIX", 21, slot=1, event=at(), analysis_permitted=False, sentinel_status="RED"
    )
    short = observation("VIX1D", 30, event=at() - 6 * NS)
    before = request(older_vix, new_vix, short, clock=at() - NS)
    after = request(older_vix, new_vix, short, clock=at())
    assert values(evaluate_volatility(before, bindings))[
        "vol.vix1d_vix_ratio"
    ].value == D("1.5")
    rejected = values(evaluate_volatility(after, bindings))["vol.vix1d_vix_ratio"]
    assert rejected.value is None
    assert rejected.status == "SENTINEL_ABSTAIN"


@pytest.fixture
def bindings(tmp_path):
    # Synthetic identities, calendars and dated facts, never production evidence.
    target = tmp_path / "registry"
    shutil.copytree(ROOT / "src/ceres_registry/data", target)
    citation = [
        dict(
            url="https://www.cboe.com/synthetic-test",
            accessed="2026-12-16",
            quote="Synthetic test fixture only; no market fact asserted.",
        )
    ]
    for symbol in ("ES", "SPY", "VIX", "VIX1D", "VIX9D", "VIX3M", "VX"):
        path = target / "instruments" / f"{symbol.lower()}.json"
        doc = json.loads(path.read_text())
        doc["session_calendar_series"] = "cboe-us-options"
        doc["session"] = dict(
            status="verified",
            fact_id=f"synthetic.{symbol}.session",
            value="synthetic",
            citations=citation,
        )
        if symbol in {"ES", "VX"}:
            doc["expiration"] = dict(
                status="verified",
                fact_id=f"synthetic.{symbol}.expiry",
                listing_type="explicit-dates",
                dates=[NEAR.isoformat(), FAR.isoformat()],
                citations=citation,
            )
            doc["last_trading"] = dict(
                status="verified",
                fact_id=f"synthetic.{symbol}.cutoff",
                day="expiration-date",
                local_time="16:15",
                timezone="America/New_York",
                citations=citation,
            )
        path.write_text(json.dumps(doc))
    return FeatureBindings(Registry.load(target))


def test_formula_goldens():
    assert fair_value(D("1176.80"), D("0.0036"), D("7.90"), 112) == D("1170.218016")
    assert float(carry(D(1176), D("1170.25"), 91, D("6.75"))) == pytest.approx(
        0.003363983, abs=1e-9
    )
    assert basis(D("7066.17"), D(7060)) == D("-6.17")
    assert roll_carry(D(1176), D("1170.25"), 91)["financing"].value is None


def test_g5_evidence_evaluation(bindings):
    spot, future, spy, rate = (
        observation(s, v)
        for s, v in (
            ("SPX", "7066.17"),
            ("ES", "7128.50"),
            ("SPY", "705.56"),
            ("SOFR", "0.0435"),
        )
    )
    rate = observation("SOFR", "0.0435", kind="rate")
    inputs = request(
        spot, future, spy, rate, contracts=(contract(future),), dividends=schedule()
    )
    result = values(evaluate_cross_market(inputs, bindings))
    expected = dict(
        es_fair_value=7125.34522975,
        es_richness=3.15477025,
        es_implied_financing=0.0451400613,
        es_implied_carry_act360=0.0324033171,
        spx_spy_ratio=10.0149810080,
    )
    for name, value in expected.items():
        feature = result["xmkt." + name]
        assert feature.status == "OK", feature
        assert float(feature.value) == pytest.approx(value, abs=1e-9)
        assert feature.inputs_sha256 and feature.fresh_until_utc == at() + 3600 * NS
    missing = values(
        evaluate_cross_market(inputs.model_copy(update={"dividends": None}), bindings)
    )
    assert missing["xmkt.es_implied_carry_act360"].value is not None
    for name in ("es_implied_financing", "es_fair_value", "es_richness"):
        assert missing["xmkt." + name].status == "INSUFFICIENT_DATA"


def test_roll_dividend_window_g4(bindings):
    near, far = observation("ES", 1176), observation("ES", "1170.25", slot=1)
    divs = (
        Dividend(ex_date=NEAR, amount=D("1.15")),
        Dividend(ex_date=FAR, amount=D("6.75")),
    )
    inputs = request(
        near,
        far,
        contracts=(contract(near), contract(far, FAR)),
        dividends=schedule(dividends=divs),
    )
    result = values(evaluate_cross_market(inputs, bindings))
    assert float(result["xmkt.roll_implied_financing"].value) == pytest.approx(
        0.003363983, abs=1e-9
    )
    assert result["xmkt.roll_implied_carry"].value < 0


def test_constant_maturity_g8():
    assert constant_maturity_vol(0.17, 0.18, 10080, 20160, 12960) == pytest.approx(
        0.174515201503, abs=1e-10
    )
    for args in (
        (math.nan, 0.18, 1, 2, 1),
        (0.17, 0.18, 2, 1, 1),
        (0.17, 0.18, 1, 2, 3),
    ):
        with pytest.raises(ValueError):
            constant_maturity_vol(*args)


@pytest.mark.parametrize(
    "day,raw,weight",
    [
        (dt.date(2027, 3, 5), "14.3525772133", "0"),
        (dt.date(2027, 3, 8), "16.9821983774", "0"),
        (dt.date(2027, 3, 5), "15.7224605961", "0.25"),
        (dt.date(2027, 3, 8), "17.5782453332", "0.25"),
    ],
)
def test_weekend_normalization_g8(bindings, day, raw, weight):
    result = normalize_volatility(D(raw), day, 9, D(weight), bindings, at(day))
    assert float(result.value) == pytest.approx(16, abs=1e-9)


@pytest.mark.parametrize(
    "a,b,expected", [(".02", ".01", 0), (".02", "-.01", 1), (".002", "-.01", 2)]
)
def test_agreement_codes(a, b, expected):
    assert agreement(D(a), D(b), D(".005")) == expected


def test_real_registry_and_coverage_fail_closed():
    bindings = FeatureBindings(load_registry())
    future, spot, vix = (
        observation("ES", 101),
        observation("SPX", 100),
        observation("VIX", 16),
    )
    inputs = request(future, spot, vix, contracts=(contract(future),))
    result = values(evaluate_cross_market(inputs, bindings))
    assert result["xmkt.es_implied_carry_act360"].status == "INSUFFICIENT_DATA"
    result = values(evaluate_volatility(inputs, bindings))
    assert result["vol.vix_norm"].status == "INSUFFICIENT_DATA"
    late = dt.date(2027, 12, 30)
    assert (
        normalize_volatility(D(16), late, 30, D(0), bindings, at(late)).status
        == "INSUFFICIENT_DATA"
    )
    # R1 now permits SPY core sessions; do not recreate the pre-R1 limitation.
    assert bindings.session_at("SPY", at()).value == "rth"


def test_synchronization_visibility_delay_and_negative_basis(bindings):
    spot = observation("SPX", 105)
    future = observation("ES", 100, event=at(), available=at() + 600 * NS)
    later = observation("SPX", 1000, slot=1, event=at() + NS, available=at() + NS)
    invisible = observation("SPX", 2000, slot=2, event=at(), available=at() + 1000 * NS)
    inputs = request(
        spot, future, later, invisible, clock=at() + 600 * NS, delay=600 * NS
    )
    assert select_pair(inputs, "ES", "SPX") == (future, spot)
    f = values(evaluate_cross_market(inputs, bindings))["xmkt.es_spx_raw_basis"]
    assert f.value == -5 and "DELAYED_SOURCE" in f.reason_codes
    assert f.status == "DEGRADED"
    assert (
        select_pair(
            inputs.model_copy(update={"as_of_utc": at() + 599 * NS}), "ES", "SPX"
        )
        == ()
    )


@pytest.mark.parametrize(
    "change,status",
    [
        ({"ingest_gap": True}, "SEQUENCE_GAP"),
        ({"sentinel_status": "UNKNOWN"}, "SENTINEL_ABSTAIN"),
        ({"analysis_permitted": False}, "SENTINEL_ABSTAIN"),
    ],
)
def test_input_refusals(bindings, change, status):
    spot, future = observation("SPX", 100), observation("ES", 101, **change)
    f = values(evaluate_cross_market(request(spot, future), bindings))[
        "xmkt.es_spx_raw_basis"
    ]
    assert f.status == status and f.value is None


def test_watermark_gap_staleness_and_malformed_body(bindings):
    spot, future = observation("SPX", 100), observation("ES", 101)
    inputs = request(spot, future)
    assert (
        values(
            evaluate_cross_market(
                inputs.model_copy(update={"watermarks": ()}), bindings
            )
        )["xmkt.es_spx_raw_basis"].value
        is None
    )
    stale = request(spot, future, clock=at() + 3601 * NS)
    assert (
        values(evaluate_cross_market(stale, bindings))["xmkt.es_spx_raw_basis"].status
        == "STALE_INPUT"
    )
    marks = tuple(
        w.model_copy(
            update={"degraded_reasons": ("BODY_MISSING",), "missing_body_count": 1}
        )
        for w in inputs.watermarks
    )
    gap = inputs.model_copy(update={"watermarks": marks})
    assert (
        values(evaluate_cross_market(gap, bindings))["xmkt.es_spx_raw_basis"].status
        == "SEQUENCE_GAP"
    )
    locked = future.model_copy(
        update={"body": future.body.model_copy(update={"ask": future.body.bid})}
    )
    assert (
        values(evaluate_cross_market(request(spot, locked), bindings))[
            "xmkt.es_spx_raw_basis"
        ].value
        is None
    )


def test_bar_agreement_coupling_and_per_stream_freshness(bindings):
    obs = tuple(
        observation(symbol, value, kind="bar", slot=i, event=at() + i * 60 * NS)
        for symbol in ("SPX", "ES", "VIX")
        for i, value in enumerate((100, 102))
    )
    inputs = request(*obs, age=60 * NS)
    result = values(evaluate_cross_market(inputs, bindings))
    assert result["xmkt.es_spx_agreement"].value == 0
    assert result["xmkt.es_spx_agreement"].fresh_until_utc == at() + 120 * NS
    assert (
        values(evaluate_volatility(inputs, bindings))["vol.spot_up_vol_up"].value == 1
    )
    bad = obs[-1].model_copy(
        update={
            "event_time_utc": obs[-1].event_time_utc + NS,
            "available_time_utc": obs[-1].available_time_utc + NS,
        }
    )
    assert (
        values(evaluate_volatility(request(*obs[:-1], bad), bindings))[
            "vol.spot_up_vol_up"
        ].value
        is None
    )


def test_volatility_family_and_vx_settlement(bindings):
    obs = tuple(
        observation(s, v)
        for s, v in (("VIX", 16), ("VIX9D", 14), ("VIX3M", 20), ("VX", 18))
    )
    inputs = request(*obs, contracts=(contract(obs[-1]),))
    result = values(evaluate_volatility(inputs, bindings))
    assert result["vol.vix3m_vix_ratio"].value == D("1.25")
    assert result["vol.vx1_minus_vix"].value == 2
    assert result["vol.vx1_daily_roll"].status == "DEGRADED"
    assert result["vol.vx1_daily_roll"].reason_codes == ("CBOE_CALENDAR_PROXY",)
    missing = values(evaluate_volatility(request(*obs), bindings))
    assert missing["vol.vx1_daily_roll"].value is None


def test_rate_convention_and_future_supplements(bindings):
    spot, future = observation("SPX", 100), observation("ES", 101)
    rate = observation("SOFR", ".04", kind="rate")
    bad = rate.model_copy(
        update={"body": rate.body.model_copy(update={"convention": "discount"})}
    )
    inputs = request(
        spot, future, bad, contracts=(contract(future),), dividends=schedule()
    )
    assert (
        values(evaluate_cross_market(inputs, bindings))["xmkt.es_fair_value"].value
        is None
    )
    future_contract = contract(future, available_time_utc=at() + NS)
    late = request(spot, future, clock=at(), contracts=(future_contract,))
    assert (
        values(evaluate_cross_market(late, bindings))[
            "xmkt.es_implied_carry_act360"
        ].value
        is None
    )


def test_determinism_catalog_and_dag(bindings):
    spot, future = observation("SPX", 100), observation("ES", 101)
    inputs = request(spot, future, contracts=(contract(future),))
    baseline = evaluate_cross_market(inputs, bindings)
    with localcontext() as context:
        context.prec = 6
        assert evaluate_cross_market(inputs, bindings) == baseline
    reversed_inputs = request(future, spot, contracts=(contract(future),))
    assert model_sha256(
        evaluate_cross_market(reversed_inputs, bindings)
    ) == model_sha256(baseline)
    names = {
        f.name
        for f in baseline.features + evaluate_volatility(inputs, bindings).features
    }
    assert names == {s.name for s in cross_vol_feature_specs()}
    dag = FeatureDAG(
        (RootNode("cross_inputs"), CrossMarketNode(bindings), VolatilityNode(bindings))
    )
    result = dag.stabilize({"cross_inputs": inputs}, as_of_utc=inputs.as_of_utc)
    assert result.outputs["cross_market"] == baseline
    assert (
        dag.stabilize(
            {"cross_inputs": inputs}, as_of_utc=inputs.as_of_utc
        ).canonical_bytes
        == result.canonical_bytes
    )


@pytest.mark.parametrize(
    "reason,counts",
    [
        ("CORRECTION_BEYOND_RETENTION", {"dropped_correction_count": 1}),
        (
            "CORRECTION_TARGET_NEVER_ADMITTED",
            {"dropped_unadmitted_correction_count": 1},
        ),
    ],
)
def test_unfolded_correction_refused(bindings, reason, counts):
    inputs = request(observation("SPX", 100), observation("ES", 101))
    marks = tuple(
        w.model_copy(update=dict(degraded_reasons=(reason,), **counts))
        for w in inputs.watermarks
    )
    result = values(
        evaluate_cross_market(inputs.model_copy(update={"watermarks": marks}), bindings)
    )
    assert result["xmkt.es_spx_raw_basis"].status == "INSUFFICIENT_DATA"


def test_normalization_uses_asof_date_for_delayed_source(bindings):
    friday = dt.date(2027, 3, 5)
    monday = dt.date(2027, 3, 8)
    obs = observation("VIX9D", "16.9821983774", event=at(friday))
    inputs = request(obs, clock=at(monday), age=4 * 86400 * NS)
    result = values(evaluate_volatility(inputs, bindings))["vol.vix9d_norm"]
    assert float(result.value) == pytest.approx(16, abs=1e-9)
    earlier = values(
        evaluate_volatility(
            inputs.model_copy(update={"as_of_utc": at(friday)}), bindings
        )
    )["vol.vix9d_norm"]
    assert earlier.value != result.value
    assert earlier.inputs_sha256 != result.inputs_sha256
    with localcontext() as context:
        context.prec = 6
        assert values(evaluate_volatility(inputs, bindings))["vol.vix9d_norm"] == result


def test_future_records_do_not_change_feature_bytes(bindings):
    spot, future = observation("SPX", 100), observation("ES", 101)
    original = request(spot, future)
    unseen = observation("SPX", 200, slot=1, event=at(), available=at() + NS)
    extra = request(spot, future, unseen, clock=at())
    assert evaluate_cross_market(original, bindings) == evaluate_cross_market(
        extra, bindings
    )


def test_registry_calendar_is_part_of_volatility_evidence(bindings, tmp_path):
    obs = observation("VIX9D", 16)
    inputs = request(obs)
    before = values(evaluate_volatility(inputs, bindings))["vol.vix9d_norm"]
    path = tmp_path / "registry/calendars/cboe-us-options.json"
    doc = json.loads(path.read_text())
    doc["revision_id"] = "cboe-us-options:synthetic-revision"
    path.write_text(json.dumps(doc))
    alternate = FeatureBindings(Registry.load(tmp_path / "registry"))
    after = values(evaluate_volatility(inputs, alternate))["vol.vix9d_norm"]
    assert before.value == after.value
    assert before.inputs_sha256 != after.inputs_sha256


def test_nearest_future_leg_selected(bindings):
    near = observation("ES", 100)
    far = observation("ES", 200, slot=1, event=at() + NS)
    spot = observation("SPX", 99)
    vx_near = observation("VX", 18)
    vx_far = observation("VX", 30, slot=1, event=at() + NS)
    vix = observation("VIX", 16)
    inputs = request(
        spot,
        near,
        far,
        vx_near,
        vx_far,
        vix,
        contracts=(
            contract(near),
            contract(far, FAR),
            contract(vx_near),
            contract(vx_far, FAR),
        ),
    )
    assert (
        values(evaluate_cross_market(inputs, bindings))["xmkt.es_spx_raw_basis"].value
        == 1
    )
    assert values(evaluate_volatility(inputs, bindings))["vol.vx1_minus_vix"].value == 2


def test_rate_dividend_and_expiry_refusal_matrix(bindings):
    spot, future = observation("SPX", 100), observation("ES", 101)
    rate = observation("SOFR", ".04", kind="rate")
    base = request(
        spot, future, rate, contracts=(contract(future),), dividends=schedule()
    )
    for divs in (
        None,
        schedule(available_time_utc=at() + NS),
        schedule(fresh_until_utc=at() - NS, available_time_utc=at() - 2 * NS),
        schedule(
            end=NEAR - dt.timedelta(days=1),
            dividends=(Dividend(ex_date=NEAR - dt.timedelta(days=2), amount=D(1)),),
        ),
    ):
        inputs = base.model_copy(update={"dividends": divs})
        result = values(evaluate_cross_market(inputs, bindings))
        assert result["xmkt.es_implied_carry_act360"].value is not None
        assert result["xmkt.es_fair_value"].value is None
    invalid = contract(future, expiration=NEAR + dt.timedelta(days=1))
    result = values(
        evaluate_cross_market(
            base.model_copy(update={"contracts": (invalid,)}), bindings
        )
    )
    assert result["xmkt.es_implied_carry_act360"].value is None


def test_bar_session_straddle_and_missing_history(bindings):
    first = observation("SPX", 100, kind="bar", event=at(clock="09:30"))
    second = observation("SPX", 101, kind="bar", slot=1, event=at(clock="09:31"))
    es = tuple(
        observation("ES", v, kind="bar", slot=i, event=o.event_time_utc)
        for i, (v, o) in enumerate(((100, first), (101, second)))
    )
    result = values(evaluate_cross_market(request(first, second, *es), bindings))
    assert result["xmkt.es_spx_agreement"].value is None
    assert (
        values(evaluate_cross_market(request(second, es[-1]), bindings))[
            "xmkt.es_spx_agreement"
        ].value
        is None
    )


def test_future_contract_evidence_is_invisible(bindings):
    spot, future = observation("SPX", 100), observation("ES", 101)
    baseline = request(spot, future)
    unseen = contract(future, available_time_utc=at() + NS)
    extra = request(spot, future, contracts=(unseen,))
    assert evaluate_cross_market(extra, bindings) == evaluate_cross_market(
        baseline, bindings
    )


def test_corrected_slot_new_availability_is_not_a_false_watermark_gap(bindings):
    spot = observation("SPX", 100)
    future = observation(
        "ES",
        101,
        available=at() + NS,
        revision=1,
        classifications=("accepted", "correction"),
    )
    inputs = request(spot, future)
    marks = tuple(
        w.model_copy(update={"last_available_time_utc": at()})
        for w in inputs.watermarks
    )
    corrected = inputs.model_copy(update={"watermarks": marks})
    result = values(evaluate_cross_market(corrected, bindings))["xmkt.es_spx_raw_basis"]
    assert result.value == 1


def test_nonmarket_body_cannot_be_used_as_market_leg(bindings):
    spurious = observation("SPX", ".04", kind="rate")
    future = observation("ES", 101)
    result = values(evaluate_cross_market(request(spurious, future), bindings))
    assert result["xmkt.es_spx_raw_basis"].status == "INSUFFICIENT_DATA"

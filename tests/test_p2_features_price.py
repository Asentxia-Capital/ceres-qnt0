"""Synthetic P2-FEATURES-07 price structure and causal session regressions."""

from __future__ import annotations

import datetime as dt
import json
import math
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
from ceres_features.canonical import model_sha256
from ceres_features.catalog import (
    FEATURE_CATALOG,
    price_feature_specs,
    validate_catalog,
)
from ceres_features.config import StreamCapability
from ceres_features.dag import FeatureDAG, RootNode
from ceres_features.models import AdmittedObservation, FeatureIntegrityError, StreamKey
from ceres_features.price_structure import (
    PriceInputs,
    PriceStructureConfig,
    PriceStructureNode,
    SessionOHLC,
    SessionSegmentationNode,
    _bounds,
    breakout_states,
    confirmed_swings,
    evaluate_price_structure,
    orb_noise_area,
    price_volatility,
    segment_bars,
    true_ranges,
    wilder_atr,
    yang_zhang,
)
from ceres_registry import load_registry
from ceres_registry.timeutil import local_to_utc_ns

pytestmark = pytest.mark.__getattr__("P2-FEATURES-07")
ROOT = Path(__file__).parents[1]
NS = 1_000_000_000
STEP = 300 * NS
KEY = StreamKey(source="synthetic", canonical_symbol="SPY", record_type="bar")


def at(day, clock, zone="America/New_York"):
    return local_to_utc_ns(dt.date.fromisoformat(day), clock, ZoneInfo(zone))


def config(**changes):
    return PriceStructureConfig(
        **dict(
            dict(
                atr_period=3,
                atr_fast_period=2,
                atr_slow_period=3,
                yz_sessions=2,
                orb_bars=1,
                bar_duration_ns=STEP,
                buffer_atr_mult=Decimal("0.1"),
            ),
            **changes,
        )
    )


def bar(
    i, start, *, duration=STEP, prices=(100, 102, 99, 101), available=None, key=KEY
):
    end = start + duration
    values = [
        PriceValue(
            schema_version="1.0.0",
            value=Decimal(str(p)),
            tick_size=Decimal("0.01"),
            multiplier=Decimal("1"),
            currency="USD",
        )
        for p in prices
    ]
    return Bar(
        schema_version="1.0.0",
        bar_id=f"bar:{i}",
        instrument_id="synthetic:1",
        start_time_utc=start,
        end_time_utc=end,
        event_time_utc=end,
        received_time_utc=end,
        available_time_utc=end if available is None else available,
        open=values[0],
        high=values[1],
        low=values[2],
        close=values[3],
        volume=Decimal("0"),
        source=key.source,
        sequence_number=i + 1,
    )


def obs(i, body, *, key=KEY, **changes):
    data = dict(
        stream=key,
        slot=i,
        record_id=body.bar_id,
        revision=0,
        sequence_number=i + 1,
        event_time_utc=body.event_time_utc,
        available_time_utc=body.available_time_utc,
        correlation_id="corr:synthetic",
        entitlement_policy="entitlement:synthetic-price",
        snapshot_id=f"snapshot:{i}",
        classifications=("accepted",),
        certainty_multiplier=Decimal("1"),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=body,
    )
    data.update(changes)
    return AdmittedObservation(**data)


def request(observations, clock=None, *, cfg=None, key=KEY, **cap):
    return PriceInputs(
        as_of_utc=clock if clock is not None else observations[-1].available_time_utc,
        capability=StreamCapability(stream=key, max_age_ns=30 * 86400 * NS, **cap),
        config=cfg or config(),
        observations=tuple(observations),
    )


def values(bundle):
    return {f.name: f for f in bundle.features}


def test_spx_opening_gap_uses_cash_session_edges_and_availability():
    cash_bindings = FeatureBindings(
        load_registry(ROOT / "config/spx-runtime-candidate/registry")
    )
    key = StreamKey(source="synthetic", canonical_symbol="SPX", record_type="bar")
    previous = obs(
        0,
        bar(0, at("2026-12-24", "12:55"), prices=(99, 101, 98, 100), key=key),
        key=key,
    )
    open_at = at("2026-12-28", "09:30")
    arrival = open_at + STEP + 15 * NS
    opening = obs(
        1,
        bar(1, open_at, prices=(107, 108, 106, 107), available=arrival, key=key),
        key=key,
    )
    observations = [previous, opening]
    name = "price.spx_opening_gap_pct"

    def gap(clock, *, evidence=observations, registry=cash_bindings):
        return values(
            evaluate_price_structure(request(evidence, clock, key=key), registry)
        )[name]

    assert gap(at("2026-12-25", "10:00")).value is None
    assert gap(open_at - 1).value is None
    assert gap(arrival - 1).value is None
    ready = gap(arrival)
    assert ready.value == Decimal("7")
    assert ready.input_watermark_utc == arrival
    assert ready.fresh_until_utc == at("2026-12-28", "16:00") - 1
    assert gap(at("2026-12-28", "16:00")).value is None
    assert gap(arrival, evidence=[opening]).value is None
    assert gap(arrival, registry=FeatureBindings(load_registry())).value is None

    stale_request = request(observations, arrival + 120 * NS, key=key)
    stale_request = stale_request.model_copy(
        update={"capability": StreamCapability(stream=key, max_age_ns=60 * NS)}
    )
    stale = values(evaluate_price_structure(stale_request, cash_bindings))[name]
    assert stale.status == "STALE_INPUT" and stale.value is None


@pytest.fixture(scope="module")
def bindings():
    return FeatureBindings(load_registry())


@pytest.fixture
def short_bindings(tmp_path):
    """Temporary synthetic RTH length; holiday facts remain from calendar data."""
    root = tmp_path / "registry"
    shutil.copytree(ROOT / "src/ceres_registry/data", root)
    path = root / "calendars/nyse-arca-core.json"
    data = json.loads(path.read_text())
    rth = next(s for s in data["sessions"] if s["kind"] == "rth")
    # Synthetic four-bar session, derived from the calendar's opening clock.
    for window in rth["windows"]:
        clock = dt.time.fromisoformat(window["start_local"])
        ending = dt.datetime.combine(dt.date(2027, 1, 1), clock) + dt.timedelta(
            seconds=4 * STEP // NS
        )
        window["end_local"] = ending.strftime("%H:%M")
    data["session_exceptions"] = [
        e for e in data["session_exceptions"] if not e["early_close"]
    ]
    data["evidence_note"] = "Synthetic session length; not a real exchange schedule."
    path.write_text(json.dumps(data))
    return FeatureBindings(load_registry(root))


def days(count, start="2027-02-01"):
    day = dt.date.fromisoformat(start)
    result = []
    while len(result) < count:
        if day.weekday() < 5 and day.isoformat() != "2027-02-15":
            result.append(day.isoformat())
        day += dt.timedelta(days=1)
    return result


def session_history(session_days, bars_per_day=4):
    result = []
    for d, day in enumerate(session_days):
        for m in range(bars_per_day):
            i = len(result)
            opening = Decimal(100 + d)
            result.append(
                obs(
                    i,
                    bar(
                        i,
                        at(day, "09:30") + m * STEP,
                        prices=(
                            opening,
                            opening + 2,
                            opening - 1,
                            opening + Decimal(m + 1) / 10,
                        ),
                    ),
                )
            )
    return result


def test_g9_formula_derived_atr_and_yang_zhang():
    previous = [7000, 7020, 7010, 7050, 7040]
    opens = [7015, 7015, 7035, 7045, 7060]
    highs = [7040, 7030, 7065, 7070, 7090]
    lows = [6995, 6990, 7020, 7025, 7045]
    closes = [7020, 7010, 7050, 7040, Decimal("7066.17")]
    entries = [bar(0, at("2027-03-08", "09:30"), prices=(7000, 7000, 7000, 7000))]
    sessions = []
    for i in range(5):
        entries.append(
            bar(
                i + 1,
                entries[0].start_time_utc + (i + 1) * STEP,
                prices=(opens[i], highs[i], lows[i], closes[i]),
            )
        )
        sessions.append(
            SessionOHLC(
                open=Decimal(opens[i]),
                high=Decimal(highs[i]),
                low=Decimal(lows[i]),
                close=Decimal(closes[i]),
                previous_close=Decimal(previous[i]),
            )
        )
    expected_tr = tuple(
        Decimal(
            max(
                highs[i] - lows[i],
                abs(highs[i] - previous[i]),
                abs(lows[i] - previous[i]),
            )
        )
        for i in range(5)
    )
    assert true_ranges(entries) == expected_tr == (45, 40, 55, 45, 50)
    seed = sum(expected_tr[:3]) / 3
    expected_atr = [seed]
    for tr in expected_tr[3:]:
        expected_atr.append((2 * expected_atr[-1] + tr) / 3)
    assert wilder_atr(expected_tr, 3) == tuple(expected_atr)
    overnight = [math.log(opens[i] / previous[i]) for i in range(5)]
    close_returns = [math.log(float(closes[i]) / opens[i]) for i in range(5)]

    def sample_variance(xs):
        mean = math.fsum(xs) / len(xs)
        return math.fsum((x - mean) ** 2 for x in xs) / (len(xs) - 1)

    rs = [
        math.log(highs[i] / float(closes[i])) * math.log(highs[i] / opens[i])
        + math.log(lows[i] / float(closes[i])) * math.log(lows[i] / opens[i])
        for i in range(5)
    ]
    k = 0.34 / (1.34 + 6 / 4)
    total = (
        sample_variance(overnight)
        + k * sample_variance(close_returns)
        + (1 - k) * math.fsum(rs) / 5
    )
    sigma, share = yang_zhang(sessions)
    assert float(sigma) == pytest.approx(math.sqrt(total * 252), abs=1e-12)
    assert float(share) == pytest.approx(sample_variance(overnight) / total, abs=1e-12)
    assert float(sigma) == pytest.approx(0.0731147692, abs=1e-10)
    assert float(share) == pytest.approx(0.1907817652, abs=1e-10)


def test_g10_confirmed_swing_prefixes_and_ties():
    highs = [100, 101, 102, 103, 105, 104, 103.5, 104.2, 105.5, 106]
    bars = [
        bar(i, at("2027-03-08", "09:30") + i * STEP, prices=(99, h, 98, 99))
        for i, h in enumerate(highs)
    ]
    for length in range(5, 11):
        pivots = [p for p in confirmed_swings(bars[:length]) if p.side == "high"]
        assert [(p.pivot_index, p.confirmed_index, p.value) for p in pivots] == (
            [] if length < 7 else [(4, 6, Decimal(105))]
        )
    tied = [
        bar(i, b.start_time_utc, prices=(99, 105, 98, 99)) for i, b in enumerate(bars)
    ]
    assert confirmed_swings(tied) == ()


def test_breakout_codes_priority_reclaim_expiry_and_strict_time():
    start = at("2027-03-08", "09:30")
    candles = [
        (99, 100, 98, 99),
        (99, 102, 98, 99),
        (100, 103, 99, 102),
        (102, 103, 99, 100),
        (100, 100, 99, 100),
    ]
    bars = [bar(i, start + i * STEP, prices=p) for i, p in enumerate(candles)]
    level = ("high", Decimal(100), start - 1)
    assert breakout_states(
        bars, [[level]] * 5, [Decimal(1)] * 5, Decimal("0.5"), 3
    ) == (0, 1, 2, 3, 0)
    assert breakout_states(
        bars[2:3],
        [[("high", Decimal(100), bars[2].start_time_utc)]],
        [Decimal(1)],
        Decimal(0),
        3,
    ) == (0,)
    assert breakout_states(
        bars[2:], [[level], [], []], [Decimal(1)] * 3, Decimal(0), 1
    ) == (2, 3, 0)
    mirrored = [
        bar(
            i, start + i * STEP, prices=(201 - p[0], 201 - p[2], 201 - p[1], 201 - p[3])
        )
        for i, p in enumerate(candles)
    ]
    assert breakout_states(
        mirrored,
        [[("low", Decimal(101), start - 1)]] * 5,
        [Decimal(1)] * 5,
        Decimal("0.5"),
        3,
    ) == (0, 1, 2, 3, 0)


@pytest.mark.parametrize(
    "before,after,utc_delta",
    [("2027-03-12", "2027-03-15", -1), ("2027-11-05", "2027-11-08", 1)],
)
def test_dst_and_completed_visibility(bindings, before, after, utc_delta):
    first, second = at(before, "09:30"), at(after, "09:30")
    assert (
        dt.datetime.fromtimestamp(second / NS, dt.UTC).hour
        - dt.datetime.fromtimestamp(first / NS, dt.UTC).hour
        == utc_delta
    )
    for start in (first, second):
        body = bar(0, start, available=start + STEP + 10)
        before_available = segment_bars(request([obs(0, body)], start + STEP), bindings)
        assert before_available.bars == ()
        ready = segment_bars(request([obs(0, body)], body.available_time_utc), bindings)
        assert len(ready.bars) == 1 and ready.bars[0].session == "rth"


def test_session_straddle_and_half_day_from_real_calendar(bindings):
    day = "2026-12-24"
    calendar = bindings.calendar("SPY", at(day, "12:00")).value.document
    exception = next(e for e in calendar.session_exceptions if e.date == day)
    closing = exception.overrides["rth"].windows[0]
    end = at(day, closing.end_local)
    exact = obs(0, bar(0, end - STEP))
    seg = segment_bars(request([exact], end), bindings)
    assert seg.bars[0].session_end_utc == end
    crossing = obs(1, bar(1, end - STEP // 2))
    seg = segment_bars(request([crossing], end + STEP), bindings)
    assert seg.bars == () and "SESSION_STRADDLE" in seg.reason_codes
    spx = StreamKey(source="synthetic", canonical_symbol="SPX", record_type="bar")
    entry = obs(0, bar(0, at(day, "10:00"), key=spx), key=spx)
    result = evaluate_price_structure(request([entry], key=spx), bindings)
    assert all(
        f.value is None and "SESSION_UNKNOWN" in f.reason_codes for f in result.features
    )


def test_cfe_known_rth_bounds_do_not_span_unknown_extended_hours(bindings):
    moment = at("2026-12-24", "09:00", "America/Chicago")
    bound = _bounds(bindings, "VX", moment, "rth")
    assert bound[:3] == (
        at("2026-12-24", "08:30", "America/Chicago"),
        at("2026-12-24", "12:15", "America/Chicago"),
        "2026-12-24",
    )


def test_globex_bounds_refuse_an_unknown_holiday_origin(bindings):
    moment = at("2027-01-20", "08:30", "America/Chicago")
    assert _bounds(bindings, "ES", moment, "globex") is None
    key = StreamKey(source="synthetic", canonical_symbol="ES", record_type="bar")
    entry = obs(0, bar(0, moment, key=key), key=key)
    output = evaluate_price_structure(
        request([entry], key=key, cfg=config(session_kind="globex")), bindings
    )
    assert all(
        f.value is None and "SESSION_UNKNOWN" in f.reason_codes for f in output.features
    )


def test_rth_gth_curb_are_separate_and_orb_requires_open(bindings):
    key = StreamKey(source="synthetic", canonical_symbol="SPX", record_type="bar")
    entries = [
        obs(i, bar(i, at("2027-03-08", clock), key=key), key=key)
        for i, clock in enumerate(["08:00", "09:30", "16:15"])
    ]
    seg = segment_bars(request(entries, key=key), bindings)
    assert tuple(b.session for b in seg.bars) == ("gth", "rth", "curb")
    assert values(price_volatility(seg))["price.true_range"].value is None
    missing = [obs(0, bar(0, at("2027-03-08", "09:35")))]
    assert (
        values(orb_noise_area(segment_bars(request(missing), bindings)))[
            "price.orb_high"
        ].value
        is None
    )


def test_orb_counts_and_gaps(short_bindings):
    entries = session_history(days(1))
    for count in (1, 3, 6):
        seg = segment_bars(request(entries, cfg=config(orb_bars=count)), short_bindings)
        high = values(orb_noise_area(seg))["price.orb_high"]
        assert (high.value is not None) == (count <= 4)
    gapped = [entries[0], entries[2]]
    seg = segment_bars(request(gapped), short_bindings)
    assert seg.blocked_status == "SEQUENCE_GAP"


def test_yz_uses_completed_history_during_current_session(short_bindings):
    entries = session_history(days(4))
    visible = entries[:13]
    output = values(price_volatility(segment_bars(request(visible), short_bindings)))
    assert output["price.yz_sigma_ann"].value is not None
    missing_day = entries[:4] + entries[8:13]
    assert (
        values(price_volatility(segment_bars(request(missing_day), short_bindings)))[
            "price.yz_sigma_ann"
        ].value
        is None
    )


def test_noise_exact_history_and_gap_adjusted_formula(short_bindings):
    entries = session_history(days(15))
    today_start = 14 * 4
    visible = entries[: today_start + 1]
    seg = segment_bars(request(visible), short_bindings)
    output = values(orb_noise_area(seg))
    sigma = (
        sum(
            (
                abs(
                    entries[d * 4].body.close.value / entries[d * 4].body.open.value - 1
                )
                for d in range(14)
            ),
            Decimal(0),
        )
        / 14
    )
    opening = visible[-1].body.open.value
    previous_close = entries[today_start - 1].body.close.value
    assert float(output["price.noise_upper"].value) == pytest.approx(
        float(max(opening, previous_close) * (1 + sigma)), abs=1e-12
    )
    assert float(output["price.noise_lower"].value) == pytest.approx(
        float(min(opening, previous_close) * (1 - sigma)), abs=1e-12
    )
    short = segment_bars(request(visible[4:]), short_bindings)
    assert (
        values(orb_noise_area(short))["price.noise_upper"].status == "INSUFFICIENT_DATA"
    )


def test_correction_removes_swing_only_after_availability(bindings):
    highs = [100, 101, 102, 103, 105, 104, 103.5]
    start = at("2027-03-08", "09:30")
    entries = [
        obs(i, bar(i, start + i * STEP, prices=(99, h, 98, 99)))
        for i, h in enumerate(highs)
    ]
    before = request(entries)
    initial = evaluate_price_structure(before, bindings)
    assert values(initial)["price.swing_high_last"].value == 105
    later = before.as_of_utc + STEP
    corrected = bar(
        4, start + 4 * STEP, prices=(99, Decimal("102.5"), 98, 99), available=later
    )
    replacement = obs(4, corrected, revision=1, sequence_number=100)
    after = request(entries[:4] + [replacement] + entries[5:], later)
    assert (
        values(evaluate_price_structure(after, bindings))["price.swing_high_last"].value
        is None
    )
    assert values(initial)["price.swing_high_last"].value == 105
    # Admission supplies old bodies before the correction becomes visible.
    assert model_sha256(evaluate_price_structure(before, bindings)) == model_sha256(
        initial
    )


def graph(bindings):
    return FeatureDAG(
        [
            RootNode("price_inputs"),
            SessionSegmentationNode(bindings),
            PriceStructureNode("price_vol_atr_yz"),
            PriceStructureNode("orb_noise_area"),
            PriceStructureNode("swings_and_breakouts"),
        ]
    )


def test_dag_incremental_cutoff_cold_and_future_identity(bindings):
    start = at("2027-03-08", "09:30")
    entries = [
        obs(i, bar(i, start + i * STEP, prices=(100, 102 + i, 99, 101)))
        for i in range(8)
    ]
    fast, slow = graph(bindings), graph(bindings)
    for n in (2, 4, 8):
        inputs = request(entries[:n])
        a = fast.stabilize({"price_inputs": inputs}, as_of_utc=inputs.as_of_utc)
        b = slow.stabilize(
            {"price_inputs": inputs}, as_of_utc=inputs.as_of_utc, cutoff=False
        )
        c = graph(bindings).stabilize(
            {"price_inputs": inputs}, as_of_utc=inputs.as_of_utc
        )
        assert (
            dict(a.canonical_bytes)
            == dict(b.canonical_bytes)
            == dict(c.canonical_bytes)
        )
    future = obs(8, bar(8, start + 8 * STEP))
    assert evaluate_price_structure(inputs, bindings) == evaluate_price_structure(
        inputs.model_copy(update={"observations": inputs.observations + (future,)}),
        bindings,
    )
    assert evaluate_price_structure(inputs, bindings) == type(
        evaluate_price_structure(inputs, bindings)
    ).model_validate_json(evaluate_price_structure(inputs, bindings).model_dump_json())


@pytest.mark.parametrize(
    "fault,status",
    [
        ("gap", "SEQUENCE_GAP"),
        ("red", "SENTINEL_ABSTAIN"),
        ("unknown", "SENTINEL_ABSTAIN"),
        ("stale", "STALE_INPUT"),
    ],
)
def test_refusal_matrix(bindings, fault, status):
    entries = [obs(i, bar(i, at("2027-03-08", "09:30") + i * STEP)) for i in range(5)]
    if fault == "gap":
        entries[-1] = entries[-1].model_copy(update={"ingest_gap": True})
    elif fault in {"red", "unknown"}:
        entries[-1] = entries[-1].model_copy(update={"sentinel_status": fault.upper()})
    clock = entries[-1].available_time_utc + (
        31 * 86400 * NS if fault == "stale" else 0
    )
    output = values(evaluate_price_structure(request(entries, clock), bindings))
    assert output["price.atr_3"].status == status
    assert output["price.atr_3"].value is None


def test_catalog_and_configuration():
    validate_catalog(FEATURE_CATALOG)
    specs = price_feature_specs((2, 3, 14))
    assert {"price.atr_2", "price.atr_3", "price.atr_14"} <= {s.name for s in specs}
    assert all(s.group == "price" and s.tests and s.inputs for s in specs)
    with pytest.raises(ValidationError):
        config(atr_fast_period=4)
    with pytest.raises(ValueError):
        price_feature_specs((True,))
    flat = SessionOHLC(
        open="100", high="100", low="100", close="100", previous_close="100"
    )
    assert yang_zhang([flat, flat]) == (Decimal(0), None)


def test_identity_rejection(bindings):
    entry = obs(0, bar(0, at("2027-03-08", "09:30")))
    with pytest.raises(FeatureIntegrityError):
        segment_bars(request([entry, entry]), bindings)


def test_breakout_needs_a_confirmed_level(bindings):
    start = at("2027-03-08", "09:35")
    entries = [
        obs(i, bar(i, start + i * STEP, prices=(100, 102 + i, 99, 101)))
        for i in range(5)
    ]
    result = values(evaluate_price_structure(request(entries), bindings))
    assert result["price.atr_3"].value is not None
    assert result["price.breakout_state"].status == "INSUFFICIENT_DATA"
    assert "LEVEL_OR_ATR_UNAVAILABLE" in result["price.breakout_state"].reason_codes


def test_cross_process_hash_seed_identity():
    program = """
import sys
sys.path.insert(0, "tests")
from test_p2_features_price import *
bindings = FeatureBindings(load_registry())
entries = [obs(i,bar(i,at("2027-03-08","09:30")+i*STEP)) for i in range(7)]
result = evaluate_price_structure(request(entries), bindings)
print(result.model_dump_json())
print(model_sha256(result))
"""
    outputs = []
    for seed in ("0", "4242"):
        env = dict(os.environ, PYTHONHASHSEED=seed)
        outputs.append(
            subprocess.check_output(
                [sys.executable, "-c", program], cwd=ROOT, env=env, text=True
            )
        )
    assert outputs[0] == outputs[1]


def test_all_orb_variants_finish_at_the_configured_count(bindings):
    entries = [
        obs(
            i,
            bar(
                i,
                at("2027-03-08", "09:30") + i * STEP,
                prices=(100, 102 + i, 99 - i, 101),
            ),
        )
        for i in range(6)
    ]
    for count in (1, 3, 6):
        before = request(entries[: max(1, count - 1)], cfg=config(orb_bars=count))
        if count > 1:
            assert (
                values(evaluate_price_structure(before, bindings))[
                    "price.orb_high"
                ].value
                is None
            )
        ready = request(entries[:count], cfg=config(orb_bars=count))
        output = values(evaluate_price_structure(ready, bindings))
        assert output["price.orb_high"].value == max(
            e.body.high.value for e in entries[:count]
        )
        assert (
            output["price.orb_width"].value
            == output["price.orb_high"].value - output["price.orb_low"].value
        )


def test_reclaim_expires_and_wins_over_an_opposite_break():
    start = at("2027-03-08", "09:30")
    candles = [(101, 103, 100, 102)] * 4 + [(101, 102, 99, 100)]
    bars = [bar(i, start + i * STEP, prices=p) for i, p in enumerate(candles)]
    upper = ("high", Decimal(100), start - 1)
    codes = breakout_states(
        bars, [[upper], [], [], [], []], [Decimal(1)] * 5, Decimal(0), 3
    )
    assert codes == (2, 0, 0, 0, 0)
    codes = breakout_states(
        [bars[0], bars[-1]],
        [[upper], [("low", Decimal(101), start - 1)]],
        [Decimal(1)] * 2,
        Decimal(0),
        3,
    )
    assert codes == (2, 3)


def test_numeric_context_and_old_inputs_do_not_make_a_rolling_value_stale(bindings):
    start = at("2027-03-08", "09:30")
    entries = [
        obs(i, bar(i, start + i * STEP, prices=(100, 102 + i, 99, 101)))
        for i in range(7)
    ]
    inputs = request(entries)
    inputs = inputs.model_copy(
        update={"capability": StreamCapability(stream=KEY, max_age_ns=1)}
    )
    normal = evaluate_price_structure(inputs, bindings)
    with localcontext() as context:
        context.prec = 8
        context.rounding = ROUND_DOWN
        assert evaluate_price_structure(inputs, bindings) == normal
    atr = values(normal)["price.atr_3"]
    assert atr.status == "OK" and atr.fresh_until_utc == entries[-1].event_time_utc + 1
    expired = evaluate_price_structure(
        inputs.model_copy(update={"as_of_utc": inputs.as_of_utc + 2}), bindings
    )
    assert values(expired)["price.atr_3"].status == "STALE_INPUT"


@pytest.mark.parametrize("removed", [(3,), (4,), (4, 5, 6, 7)])
def test_missing_session_edges_and_whole_sessions_refuse(short_bindings, removed):
    entries = session_history(days(3))
    entries = [entry for i, entry in enumerate(entries) if i not in removed]
    result = values(evaluate_price_structure(request(entries), short_bindings))
    assert result["price.atr_3"].status == "SEQUENCE_GAP"
    assert result["price.swing_high_last"].value is None


def test_truncated_initial_history_can_join_a_complete_later_session(short_bindings):
    entries = session_history(days(2))[2:]
    result = values(evaluate_price_structure(request(entries), short_bindings))
    assert result["price.atr_3"].value is not None


@pytest.mark.parametrize("field", ["open", "low", "close", "previous"])
def test_zero_log_prices_refuse_yz_without_crashing_other_features(
    short_bindings, field
):
    entries = session_history(days(4))[:13]
    indices = range(4) if field == "previous" else range(4, 8)
    for i in indices:
        original = entries[i]
        prices = [
            original.body.open.value,
            original.body.high.value,
            original.body.low.value,
            original.body.close.value,
        ]
        if field == "previous":
            prices[2] = prices[3] = Decimal(0)
        elif field == "open":
            prices[0] = prices[2] = Decimal(0)
        elif field == "close":
            prices[2] = prices[3] = Decimal(0)
        else:
            prices[2] = Decimal(0)
        entries[i] = obs(i, bar(i, original.body.start_time_utc, prices=prices))
    result = values(evaluate_price_structure(request(entries), short_bindings))
    assert result["price.yz_sigma_ann"].status == "INSUFFICIENT_DATA"
    assert result["price.true_range"].value is not None


def test_zero_noise_open_refuses_without_division_error(short_bindings):
    entries = session_history(days(15))[:57]
    original = entries[0]
    entries[0] = obs(0, bar(0, original.body.start_time_utc, prices=(0, 102, 0, 101)))
    result = values(evaluate_price_structure(request(entries), short_bindings))
    assert result["price.noise_upper"].status == "INSUFFICIENT_DATA"
    assert result["price.atr_3"].value is not None


def test_noise_refuses_missing_matching_half_day_bar(short_bindings, tmp_path):
    entries = session_history(days(15))
    # Reuse the temporary synthetic calendar, with one synthetic early close.
    root = tmp_path / "half-day"
    shutil.copytree(ROOT / "src/ceres_registry/data", root)
    original = short_bindings.calendar(
        "SPY", entries[-1].available_time_utc
    ).value.document.model_dump(mode="json")
    day = days(15)[5]
    original["session_exceptions"].append(
        dict(
            date=day,
            early_close=True,
            source_text="Synthetic half-day boundary.",
            citations=original["citations"],
            overrides={
                "rth": dict(
                    status="verified",
                    fact_id="synthetic.half-day",
                    windows=[
                        dict(
                            start_date=day,
                            start_local="09:30",
                            end_date=day,
                            end_local="09:40",
                        )
                    ],
                )
            },
        )
    )
    (root / "calendars/nyse-arca-core.json").write_text(json.dumps(original))
    local = FeatureBindings(load_registry(root))
    retained = [
        e
        for i, e in enumerate(entries[: 14 * 4 + 3])
        if i not in (5 * 4 + 2, 5 * 4 + 3)
    ]
    result = values(evaluate_price_structure(request(retained), local))
    assert result["price.noise_upper"].value is None
    assert "NOISE_HISTORY_INCOMPLETE" in result["price.noise_upper"].reason_codes


@settings(max_examples=15, deadline=None)
@given(
    st.lists(st.integers(min_value=100, max_value=110), min_size=8, max_size=8),
    st.integers(min_value=1, max_value=7),
)
def test_correction_dag_parity_with_sparse_stabilization(highs, split):
    local = FeatureBindings(load_registry())
    start = at("2027-03-08", "09:30")
    entries = [
        obs(i, bar(i, start + i * STEP, prices=(99, h, 98, 99)))
        for i, h in enumerate(highs)
    ]
    incremental, full = graph(local), graph(local)
    for n in (split, 8):
        inputs = request(entries[:n])
        incremental.stabilize({"price_inputs": inputs}, as_of_utc=inputs.as_of_utc)
        full.stabilize(
            {"price_inputs": inputs}, as_of_utc=inputs.as_of_utc, cutoff=False
        )
    correction_time = entries[-1].available_time_utc + STEP
    updated = list(entries)
    updated[4] = obs(
        4,
        bar(
            4,
            start + 4 * STEP,
            prices=(99, Decimal("99.5"), 98, 99),
            available=correction_time,
        ),
        revision=1,
        sequence_number=100,
    )
    inputs = request(updated, correction_time)
    a = incremental.stabilize({"price_inputs": inputs}, as_of_utc=correction_time)
    b = full.stabilize(
        {"price_inputs": inputs}, as_of_utc=correction_time, cutoff=False
    )
    c = graph(local).stabilize({"price_inputs": inputs}, as_of_utc=correction_time)
    assert dict(a.canonical_bytes) == dict(b.canonical_bytes) == dict(c.canonical_bytes)

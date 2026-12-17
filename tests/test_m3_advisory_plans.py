"""Advisory plans. Synthetic bars only. Premium and delta come from quant."""

from __future__ import annotations

import ast
import dataclasses
import datetime as dt
import os
import shutil
import subprocess
import sys
import zipfile
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

_SRC = Path(__file__).resolve().parents[1] / "src"
if str(_SRC) not in sys.path:
    sys.path.append(str(_SRC))

import test_m1_daily_movers as price  # noqa: E402
import test_m2_flow_join as flow  # noqa: E402

from ceres_feed_thetadata.models import EodBar  # noqa: E402
from ceres_quant import (  # noqa: E402
    DEFAULT_AMERICAN_STEPS,
    crr_price,
    exact_from_float,
    greeks_european,
    solve_iv_american,
    years_between_utc_ns,
)
from ceres_ranking import (  # noqa: E402
    RankingConfig,
    RankingError,
    build_advisory_plans,
    load_ranking_config,
)
from ceres_ranking.availability import effective_available_utc  # noqa: E402
from ceres_ranking.models import (  # noqa: E402
    AdvisoryPlan,
    OptionContract,
    QuantValues,
    SessionBar,
    UnderlyingBand,
)
from ceres_ranking.plans import _select_contract  # noqa: E402
from ceres_registry import load_registry  # noqa: E402
from ceres_registry.timeutil import local_to_utc_ns  # noqa: E402

_RATE = Decimal("0.05")
_VOL = 0.20


def _registry():
    return load_registry()


def _next(symbol: str, session: dt.date, as_of: int) -> tuple[dt.date, int]:
    """Next open session whose RTH end is strictly after ``as_of``."""
    registry = _registry()
    day = session + dt.timedelta(days=1)
    for _ in range(12):
        window = registry.rth_bounds_utc(symbol, day, as_of)
        if window is not None and window[1] > as_of:
            return day, window[1]
        day += dt.timedelta(days=1)
    raise AssertionError("no target session")


def _expiry_clock(symbol: str, day: dt.date, as_of: int) -> int:
    window = _registry().rth_bounds_utc(symbol, day, as_of)
    assert window is not None
    return window[1]


def _shift(day: dt.date, symbol: str, as_of: int, sessions: int) -> dt.date:
    cursor = day
    left = sessions
    while left:
        cursor += dt.timedelta(days=1)
        if _registry().rth_bounds_utc(symbol, cursor, as_of) is not None:
            left -= 1
    return cursor


def _close_of(bars, symbol: str, session: dt.date) -> Decimal:
    found = [
        bar
        for bar in bars
        if bar.canonical_symbol == symbol and bar.session_date == session
    ]
    assert found
    return found[-1].close


def _option(
    symbol: str,
    session: dt.date,
    expiration: dt.date,
    strike: Decimal,
    right: str,
    premium: Decimal,
    volume: int,
    as_of: int,
    *,
    available: int | None = None,
) -> EodBar:
    bounds = _registry().rth_bounds_utc(symbol, session, as_of)
    assert bounds is not None
    end = bounds[1]
    ready = (
        effective_available_utc(
            _registry(),
            symbol,
            session,
            as_of_utc=as_of,
            received_time_utc=end,
        )
        if available is None
        else available
    )
    return EodBar(
        asset="option",
        session_date=session,
        canonical_symbol=symbol,
        source_symbol=symbol,
        expiration=expiration,
        strike=strike,
        right=right,
        open=premium,
        high=premium,
        low=premium,
        close=premium,
        volume=volume,
        vendor_count=volume,
        close_utc=end,
        next_rth_open_utc=end,
        formula_time_utc=end,
        event_time_utc=end,
        provider_time_utc=end,
        received_time_utc=end,
        available_time_utc=ready,
        sequence_number=0,
    )


def _priced(
    symbol: str,
    right: str,
    spot: Decimal,
    strike: Decimal,
    valuation: int,
    expiry_clock: int,
) -> Decimal:
    tte = years_between_utc_ns(valuation, expiry_clock)
    outcome = crr_price(
        right,
        style="american",
        spot=float(spot),
        strike=float(strike),
        rate=float(_RATE),
        tte_years=tte,
        volatility=_VOL,
        steps=DEFAULT_AMERICAN_STEPS,
    )
    assert outcome.status == "ok" and outcome.price is not None
    return exact_from_float(outcome.price)


def _desk(spy, qqq, options, *, lag_cap: int | None = None, **kwargs):
    if lag_cap is not None:
        base = kwargs.pop("config", None) or load_ranking_config()
        kwargs["config"] = base.model_copy(
            update={"max_target_session_lag_days": lag_cap}
        )
    snapshot = build_advisory_plans(
        [*spy, *qqq],
        option_bars=options,
        registry=_registry(),
        as_of_utc=flow._AS_OF,
        correlation_id="correlation-m3",
        rate=_RATE,
        **kwargs,
    )
    for row in snapshot.rows:
        assert row.tradability != "active"
        assert row.precedence_code != "ACTIVE"
        if row.tradability == "abstain":
            assert row.plan is None
            continue
        assert row.tradability == "degraded"
        assert row.precedence_code == "DEGRADED"
        assert "DELAYED_SOURCE" in row.reason_codes
    return snapshot


def _rows(snapshot):
    return {row.ticker: row for row in snapshot.rows}


def canonical_plan_bytes() -> bytes:
    spy = flow._rising("SPY", "1")
    qqq = flow._rising("QQQ", "1")
    session = flow._boards()["SPY"]
    trade_day, _end = _next("SPY", session, flow._AS_OF)
    expiry = _shift(trade_day, "SPY", flow._AS_OF, 0)
    spot = _close_of(spy, "SPY", session)
    valuation = _registry().rth_bounds_utc("SPY", session, flow._AS_OF)[1]
    clock = _expiry_clock("SPY", expiry, flow._AS_OF)
    premium = _priced("SPY", "call", spot, spot, valuation, clock)
    option = _option("SPY", session, expiry, spot, "call", premium, 1000, flow._AS_OF)
    snapshot = _desk(spy, qqq, [option], lag_cap=2)
    return snapshot.model_dump_json().encode()


def test_plan_defaults_are_versioned_and_strict() -> None:
    config = load_ranking_config()
    assert config.delta_band == (Decimal("0.30"), Decimal("0.60"))
    assert config.intraday_dte == (0, 1)
    assert config.swing_dte == (2, 7)
    assert config.stop_atr_mult == Decimal("0.5")
    assert config.target_atr_mults == (Decimal("1.0"), Decimal("2.0"))
    assert config.premium_stop_pct == Decimal("0.50")
    assert config.min_option_volume == 100
    assert config.allow_spreads is False
    assert config.max_target_session_lag_days == 1
    with pytest.raises(ValidationError):
        RankingConfig(allow_spreads="true")
    with pytest.raises(ValidationError):
        RankingConfig(allow_spreads=1)
    for rejected in (True, False, 1.0, "1", 0, -1):
        with pytest.raises(ValidationError):
            RankingConfig(max_target_session_lag_days=rejected)


def test_spreads_are_refused() -> None:
    ranking = load_ranking_config().model_copy(update={"allow_spreads": True})
    with pytest.raises(RankingError, match="spreads-refused"):
        build_advisory_plans(
            [],
            registry=_registry(),
            as_of_utc=flow._AS_OF,
            correlation_id="correlation-m3",
            config=ranking,
        )


def test_abstained_conflict_flat_and_sentinel_have_no_plan() -> None:
    withheld = _desk(
        flow._copy_prior_bar("SPY"),
        flow._rising("QQQ", "1"),
        [],
    )
    spy = _rows(withheld)["SPY"]
    assert spy.tradability == "abstain"
    assert spy.plan is None
    assert "PLAN_ABSTAINED" in spy.plan_reasons

    conflict = _desk(
        flow._rising("SPY", "1"),
        flow._rising("QQQ", "1"),
        [],
        flow_alerts=[flow._alert("SPY", flow._mid("SPY"), right="put", chain="PUT")],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=flow._enabled(),
        governance_dir=flow._live_governance(),
    )
    assert _rows(conflict)["SPY"].plan is None
    assert "PLAN_AGREEMENT_REFUSED" in _rows(conflict)["SPY"].plan_reasons

    flat = _desk(
        flow._wick("SPY", "1"),
        flow._wick("QQQ", "1"),
        [],
        flow_alerts=[],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=flow._enabled(),
        governance_dir=flow._live_governance(),
    )
    assert {row.agreement for row in flat.rows} == {"none"}
    assert all(row.plan is None for row in flat.rows)
    assert all("PLAN_AGREEMENT_REFUSED" in row.plan_reasons for row in flat.rows)
    assert flat.no_trade is True

    red = _desk(
        flow._rising("SPY", "1"),
        flow._rising("QQQ", "1"),
        [],
        sentinel="RED",
    )
    assert all(row.plan is None for row in red.rows)
    assert all("PLAN_SENTINEL" in row.plan_reasons for row in red.rows)
    assert red.no_trade is True

    unknown = _desk(
        flow._rising("SPY", "1"),
        flow._rising("QQQ", "1"),
        [],
        flow_alerts=[flow._alert("SPY", flow._mid("SPY"))],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        sentinel="UNKNOWN",
        config=flow._enabled(),
        governance_dir=flow._live_governance(),
    )
    assert all(row.tradability == "abstain" for row in unknown.rows)
    assert all(row.plan is None for row in unknown.rows)
    assert all("PLAN_SENTINEL" in row.plan_reasons for row in unknown.rows)


def _qualified(symbol: str, bars, right: str, expiry: dt.date, volume: int = 1000):
    session = flow._boards()[symbol]
    spot = _close_of(bars, symbol, session)
    valuation = _registry().rth_bounds_utc(symbol, session, flow._AS_OF)[1]
    clock = _expiry_clock(symbol, expiry, flow._AS_OF)
    premium = _priced(symbol, right, spot, spot, valuation, clock)
    return _option(symbol, session, expiry, spot, right, premium, volume, flow._AS_OF)


def test_intraday_and_swing_use_their_dte_windows() -> None:
    spy = flow._rising("SPY", "1")
    qqq = flow._rising("QQQ", "1")
    session = flow._boards()["SPY"]
    trade_day, _end = _next("SPY", session, flow._AS_OF)
    near = trade_day
    far = _shift(trade_day, "SPY", flow._AS_OF, 3)
    intraday = _desk(
        spy,
        qqq,
        [
            _qualified("SPY", spy, "call", near),
            _qualified("SPY", spy, "call", far, volume=5000),
        ],
        lag_cap=2,
    )
    plan = _rows(intraday)["SPY"].plan
    assert plan is not None
    assert plan.horizon == "intraday"
    assert plan.dte == (near - trade_day).days
    assert 0 <= plan.dte <= 1
    assert plan.contract.expiry == near
    assert plan.right == "call"
    assert intraday.no_trade is False

    swing = _desk(
        spy,
        qqq,
        [
            _qualified("SPY", spy, "call", near, volume=9000),
            _qualified("SPY", spy, "call", far),
        ],
        flow_alerts=[
            flow._alert("SPY", flow._mid("SPY"), chain="SPY"),
            flow._alert("QQQ", flow._mid("QQQ"), chain="QQQ"),
        ],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=flow._enabled(),
        lag_cap=2,
        governance_dir=flow._live_governance(),
    )
    chosen = _rows(swing)["SPY"].plan
    assert chosen is not None
    assert chosen.horizon == "swing"
    assert chosen.contract.expiry == far
    assert 2 <= chosen.dte <= 7


def test_plan_expiry_follows_the_registry_across_a_holiday(tmp_path: Path) -> None:
    session = dt.date(2026, 11, 25)
    probe = price._as_of(dt.date(2026, 12, 1))
    ready = effective_available_utc(
        _registry(),
        "SPY",
        session,
        as_of_utc=probe,
        received_time_utc=_registry().rth_bounds_utc("SPY", session, probe)[1],
    )
    later = effective_available_utc(
        _registry(),
        "SPY",
        dt.date(2026, 11, 27),
        as_of_utc=probe,
        received_time_utc=_registry().rth_bounds_utc(
            "SPY", dt.date(2026, 11, 27), probe
        )[1],
    )
    assert ready < later
    as_of = ready
    spy_days = price._sessions("SPY", as_of, dt.date(2026, 8, 3))
    qqq_days = price._sessions("QQQ", as_of, dt.date(2026, 8, 3))
    spy = price._series("SPY", spy_days, start="400", step="1")
    qqq = price._series("QQQ", qqq_days, start="400", step="1")
    ranked = next(bar.session_date for bar in spy if bar.session_date == session)
    assert ranked == session
    trade_day, trade_end = _next("SPY", session, as_of)
    assert trade_day == dt.date(2026, 11, 27)
    assert trade_end == _expiry_clock("SPY", trade_day, as_of)
    spot = _close_of(spy, "SPY", session)
    valuation = _registry().rth_bounds_utc("SPY", session, as_of)[1]
    premium = _priced("SPY", "call", spot, spot, valuation, trade_end)
    option = _option("SPY", session, trade_day, spot, "call", premium, 1000, as_of)
    snapshot = build_advisory_plans(
        [*spy, *qqq],
        option_bars=[option],
        registry=_registry(),
        as_of_utc=as_of,
        correlation_id="correlation-m3",
        rate=_RATE,
    )
    plan = _rows(snapshot)["SPY"].plan
    assert plan is not None
    assert plan.expires_at_utc == trade_end
    assert plan.target_session == "2026-11-27"
    assert plan.session_lag_trading_days == 1
    assert plan.dte == 0
    assert plan.horizon == "intraday"
    early = _registry().rth_bounds_utc("SPY", dt.date(2026, 11, 27), as_of)
    regular = _registry().rth_bounds_utc("SPY", dt.date(2026, 11, 25), as_of)
    assert early is not None and regular is not None
    assert early[1] - early[0] < regular[1] - regular[0]


def test_monday_release_targets_the_session_still_ahead() -> None:
    session = dt.date(2027, 3, 1)
    probe = price._as_of(dt.date(2027, 3, 10))
    monday_end = _registry().rth_bounds_utc("SPY", session, probe)[1]
    as_of = effective_available_utc(
        _registry(),
        "SPY",
        session,
        as_of_utc=probe,
        received_time_utc=monday_end,
    )
    tuesday_end = _registry().rth_bounds_utc("SPY", dt.date(2027, 3, 2), as_of)[1]
    assert tuesday_end <= as_of
    trade_day, trade_end = _next("SPY", session, as_of)
    assert trade_day == dt.date(2027, 3, 3)
    assert trade_end > as_of
    spy_days = price._sessions("SPY", as_of, dt.date(2026, 12, 15))
    qqq_days = price._sessions("QQQ", as_of, dt.date(2026, 12, 15))
    spy = price._series("SPY", spy_days, start="400", step="1")
    qqq = price._series("QQQ", qqq_days, start="400", step="1")
    spot = _close_of(spy, "SPY", session)
    premium = _priced("SPY", "call", spot, spot, monday_end, trade_end)
    option = _option("SPY", session, trade_day, spot, "call", premium, 1000, as_of)
    closed = build_advisory_plans(
        [*spy, *qqq],
        registry=_registry(),
        as_of_utc=as_of,
        correlation_id="correlation-m3",
        rate=_RATE,
    )
    assert _rows(closed)["SPY"].plan is None
    assert _rows(closed)["SPY"].plan_reasons == ("PLAN_STALE_TARGET",)
    assert closed.no_trade is True
    snapshot = build_advisory_plans(
        [*spy, *qqq],
        option_bars=[option],
        registry=_registry(),
        as_of_utc=as_of,
        correlation_id="correlation-m3",
        rate=_RATE,
        config=load_ranking_config().model_copy(
            update={"max_target_session_lag_days": 2}
        ),
    )
    plan = _rows(snapshot)["SPY"].plan
    assert plan is not None
    assert plan.expires_at_utc == trade_end
    assert plan.expires_at_utc > as_of
    assert plan.target_session == "2027-03-03"
    assert plan.session_lag_trading_days == 2
    assert plan.max_target_session_lag_days == 2
    assert plan.dte == 0
    assert plan.contract.expiry == trade_day
    assert snapshot.no_trade is False


def test_expired_contract_and_exhausted_calendar_publish_no_plan() -> None:
    spy = flow._rising("SPY", "1")
    qqq = flow._rising("QQQ", "1")
    session = flow._boards()["SPY"]
    trade_day, _end = _next("SPY", session, flow._AS_OF)
    expired_day = dt.date(2027, 3, 1)
    expired_clock = _expiry_clock("SPY", expired_day, flow._AS_OF)
    assert expired_clock <= flow._AS_OF
    spot = _close_of(spy, "SPY", session)
    valuation = _registry().rth_bounds_utc("SPY", session, flow._AS_OF)[1]
    premium = _priced("SPY", "call", spot, spot, valuation, expired_clock)
    expired = _option(
        "SPY", session, expired_day, spot, "call", premium, 1000, flow._AS_OF
    )
    chosen, failed = _select_contract(
        (expired,),
        ticker="SPY",
        right="call",
        session_date=session,
        trade_day=trade_day,
        dte_window=(-5, 7),
        min_volume=100,
        delta_band=(Decimal("0.30"), Decimal("0.60")),
        registry=_registry(),
        as_of_utc=flow._AS_OF,
        rate=_RATE,
        spot=spot,
        valuation=valuation,
        governance_dir=None,
    )
    assert chosen is None
    assert failed is False
    refused = _desk(spy, qqq, [expired], lag_cap=2)
    assert _rows(refused)["SPY"].plan is None
    assert _rows(refused)["SPY"].plan_reasons == ("PLAN_NO_CONTRACT",)
    assert refused.no_trade is True

    as_of = local_to_utc_ns(
        dt.date(2027, 12, 31), "17:15", ZoneInfo("America/New_York")
    )
    friday = _registry().rth_bounds_utc("SPY", dt.date(2027, 12, 31), as_of)
    assert friday is not None and friday[1] <= as_of
    last_covered = dt.date(2027, 12, 30)

    def _through(symbol: str):
        return [
            item
            for item in price._sessions(symbol, as_of, dt.date(2027, 10, 1))
            if item[0] <= last_covered
        ]

    late_spy = price._series("SPY", _through("SPY"), start="400", step="1")
    late_qqq = price._series("QQQ", _through("QQQ"), start="400", step="1")
    exhausted = build_advisory_plans(
        [*late_spy, *late_qqq],
        registry=_registry(),
        as_of_utc=as_of,
        correlation_id="correlation-m3",
        rate=_RATE,
    )
    assert _rows(exhausted)["SPY"].session_date == dt.date(2027, 12, 30)
    assert _rows(exhausted)["SPY"].plan is None
    assert _rows(exhausted)["SPY"].plan_reasons == ("PLAN_CALENDAR_UNAVAILABLE",)
    assert _rows(exhausted)["QQQ"].plan_reasons == ("PLAN_CALENDAR_UNAVAILABLE",)
    assert exhausted.no_trade is True


def test_loader_errors_skip_one_bar_and_keep_the_page() -> None:
    spy = flow._rising("SPY", "1")
    qqq = flow._rising("QQQ", "1")
    session = flow._boards()["SPY"]
    trade_day, _end = _next("SPY", session, flow._AS_OF)
    good = _qualified("SPY", spy, "call", trade_day)
    closed = SessionBar(
        canonical_symbol="SPY",
        source_symbol="SPY",
        session_date=dt.date(2027, 2, 27),
        open=Decimal("400"),
        high=Decimal("400"),
        low=Decimal("400"),
        close=Decimal("400"),
        volume=Decimal(1),
        event_time_utc=1,
        provider_time_utc=1,
        received_time_utc=1,
        available_time_utc=1,
        sequence_number=0,
        source="synthetic",
    )
    early_receipt = dataclasses.replace(
        good,
        strike=good.strike + Decimal("5"),
        volume=9000,
        received_time_utc=good.close_utc - 1,
    )
    kept = _desk([*spy, closed], qqq, [good, early_receipt], lag_cap=2)
    plan = _rows(kept)["SPY"].plan
    assert plan is not None
    assert plan.contract.strike == good.strike
    assert kept.no_trade is False
    skipped = _desk([*spy, closed], qqq, [early_receipt], lag_cap=2)
    assert skipped.rows
    assert _rows(skipped)["SPY"].plan is None
    assert _rows(skipped)["SPY"].plan_reasons == ("PLAN_NO_CONTRACT",)
    assert skipped.no_trade is True


def test_stale_option_bar_is_not_priced_against_the_ranked_spot() -> None:
    spy = flow._rising("SPY", "1")
    qqq = flow._rising("QQQ", "1")
    session = flow._boards()["SPY"]
    assert session == dt.date(2027, 2, 26)
    trade_day, _end = _next("SPY", session, flow._AS_OF)
    stale_day = dt.date(2027, 2, 19)
    spot = _close_of(spy, "SPY", session)
    valuation = _registry().rth_bounds_utc("SPY", session, flow._AS_OF)[1]
    clock = _expiry_clock("SPY", trade_day, flow._AS_OF)
    premium = _priced("SPY", "call", spot, spot, valuation, clock)
    stale = _option(
        "SPY", stale_day, trade_day, spot, "call", premium, 5000, flow._AS_OF
    )
    assert stale.session_date < session
    snapshot = _desk(spy, qqq, [stale], lag_cap=2)
    row = _rows(snapshot)["SPY"]
    assert row.plan is None
    assert row.plan_reasons == ("PLAN_NO_CONTRACT",)
    assert snapshot.no_trade is True


def test_session_lag_allows_one_and_two_days_and_refuses_three() -> None:
    friday = dt.date(2027, 2, 26)
    probe = price._as_of(dt.date(2027, 3, 10))
    friday_end = _registry().rth_bounds_utc("SPY", friday, probe)[1]
    as_of = effective_available_utc(
        _registry(),
        "SPY",
        friday,
        as_of_utc=probe,
        received_time_utc=friday_end,
    )
    trade_day, trade_end = _next("SPY", friday, as_of)
    assert trade_day == dt.date(2027, 3, 1)
    spy_days = price._sessions("SPY", as_of, dt.date(2026, 12, 15))
    qqq_days = price._sessions("QQQ", as_of, dt.date(2026, 12, 15))
    spy = price._series("SPY", spy_days, start="400", step="1")
    qqq = price._series("QQQ", qqq_days, start="400", step="1")
    spot = _close_of(spy, "SPY", friday)
    premium = _priced("SPY", "call", spot, spot, friday_end, trade_end)
    option = _option("SPY", friday, trade_day, spot, "call", premium, 1000, as_of)
    fresh = build_advisory_plans(
        [*spy, *qqq],
        option_bars=[option],
        registry=_registry(),
        as_of_utc=as_of,
        correlation_id="correlation-m3",
        rate=_RATE,
    )
    plan = _rows(fresh)["SPY"].plan
    assert plan is not None
    assert plan.target_session == "2027-03-01"
    assert plan.session_lag_trading_days == 1

    tuesday = _registry().rth_bounds_utc("SPY", dt.date(2027, 3, 2), probe)
    wednesday = _registry().rth_bounds_utc("SPY", dt.date(2027, 3, 3), probe)
    assert tuesday is not None and wednesday is not None
    stale_as_of = tuesday[1] + 1
    monday_end = _registry().rth_bounds_utc("SPY", dt.date(2027, 3, 1), probe)[1]
    monday_ready = effective_available_utc(
        _registry(),
        "SPY",
        dt.date(2027, 3, 1),
        as_of_utc=probe,
        received_time_utc=monday_end,
    )
    assert tuesday[1] <= stale_as_of < monday_ready
    assert wednesday[1] > stale_as_of

    def _through(symbol: str):
        return [
            item
            for item in price._sessions(symbol, stale_as_of, dt.date(2026, 12, 15))
            if item[0] <= friday
        ]

    stale = build_advisory_plans(
        [
            *price._series("SPY", _through("SPY"), start="400", step="1"),
            *price._series("QQQ", _through("QQQ"), start="400", step="1"),
        ],
        registry=_registry(),
        as_of_utc=stale_as_of,
        correlation_id="correlation-m3",
        rate=_RATE,
        config=load_ranking_config().model_copy(
            update={"max_target_session_lag_days": 2}
        ),
    )
    assert _rows(stale)["SPY"].session_date == friday
    assert _rows(stale)["SPY"].plan is None
    assert _rows(stale)["SPY"].plan_reasons == ("PLAN_STALE_TARGET",)
    assert stale.no_trade is True


def _sample_quant() -> QuantValues:
    return QuantValues(
        steps=1,
        rate=Decimal("0.05"),
        spot=Decimal("100"),
        strike=Decimal("100"),
        implied_volatility=Decimal("0.20"),
        premium=Decimal("1"),
        delta=Decimal("0.50"),
        solver_iterations=1,
        valuation_time_utc=1,
        expiry_time_utc=2,
    )


def _hand_plan(expires_at_utc: int, **overrides) -> AdvisoryPlan:
    payload = {
        "horizon": "intraday",
        "right": "call",
        "contract": OptionContract(
            root="SPY", expiry=dt.date(2027, 3, 2), strike=Decimal("100")
        ),
        "dte": 0,
        "entry_band_underlying": UnderlyingBand(
            low=Decimal("100"), high=Decimal("110")
        ),
        "stop_underlying": Decimal("90"),
        "target_ladder_underlying": (Decimal("112"), Decimal("120")),
        "premium_stop_pct": Decimal("0.50"),
        "quant_values": _sample_quant(),
        "liquidity_note": "volume only",
        "target_session": "2027-03-02",
        "session_lag_trading_days": 1,
        "expires_at_utc": expires_at_utc,
        "manual_execution_note": "The owner enters every trade by hand.",
    }
    payload.update(overrides)
    return AdvisoryPlan(**payload)


def test_stop_sits_outside_the_entry_band() -> None:
    spy = flow._rising("SPY", "1")
    qqq = flow._rising("QQQ", "1")
    session = flow._boards()["SPY"]
    trade_day, _end = _next("SPY", session, flow._AS_OF)
    call_page = _desk(spy, qqq, [_qualified("SPY", spy, "call", trade_day)], lag_cap=2)
    call = _rows(call_page)["SPY"].plan
    assert call is not None and call.right == "call"
    band = call.entry_band_underlying
    assert call.stop_underlying < band.low <= band.high
    first, second = call.target_ladder_underlying
    assert band.high < first < second

    down_spy = flow._falling("SPY")
    down_qqq = flow._falling("QQQ")
    put_page = _desk(
        down_spy,
        down_qqq,
        [_qualified("SPY", down_spy, "put", trade_day)],
        lag_cap=2,
    )
    put = _rows(put_page)["SPY"].plan
    assert put is not None and put.right == "put"
    put_band = put.entry_band_underlying
    assert put.stop_underlying > put_band.high >= put_band.low
    first, second = put.target_ladder_underlying
    assert put_band.low > first > second

    clock = _expiry_clock("SPY", dt.date(2027, 3, 2), flow._AS_OF)
    with pytest.raises(ValidationError):
        _hand_plan(clock, stop_underlying=Decimal("105"))
    with pytest.raises(ValidationError):
        _hand_plan(clock, quant_values=None)
    with pytest.raises(ValidationError):
        _hand_plan(clock, session_lag_trading_days=2)
    with pytest.raises(ValidationError):
        _hand_plan(clock, session_lag_trading_days=7)
    with pytest.raises(ValidationError):
        _hand_plan(clock, max_target_session_lag_days=True)
    with pytest.raises(ValidationError):
        _hand_plan(clock, target_session="2027-03-03")
    assert _hand_plan(clock).quant_values.premium == Decimal("1")
    widened = _hand_plan(
        clock,
        session_lag_trading_days=2,
        max_target_session_lag_days=2,
    )
    assert widened.session_lag_trading_days == 2


def test_future_option_bars_do_not_qualify_and_quant_values_match() -> None:
    spy = flow._rising("SPY", "1")
    qqq = flow._rising("QQQ", "1")
    session = flow._boards()["SPY"]
    trade_day, _end = _next("SPY", session, flow._AS_OF)
    good = _qualified("SPY", spy, "call", trade_day)
    future_day = _shift(session, "SPY", flow._AS_OF, 2)
    future = _option(
        "SPY",
        future_day,
        trade_day,
        good.strike + Decimal("5"),
        "call",
        Decimal("1"),
        5000,
        flow._AS_OF,
        available=flow._AS_OF + 86_400 * 1_000_000_000,
    )
    hidden = _option(
        "SPY",
        session,
        trade_day,
        good.strike + Decimal("5"),
        "call",
        Decimal("1"),
        5000,
        flow._AS_OF,
        available=flow._AS_OF + 1,
    )
    snapshot = _desk(spy, qqq, [good, future, hidden], lag_cap=2)
    plan = _rows(snapshot)["SPY"].plan
    assert plan is not None
    assert plan.contract.strike == good.strike
    assert plan.size_state == "not-sized"
    dumped = plan.model_dump()
    assert "size" not in dumped
    assert "quantity" not in dumped
    assert "contracts" not in dumped
    values = plan.quant_values
    assert values is not None
    assert values.source == "ceres-quant"
    assert values.formula_version == "quant:1"
    assert values.premium_model == "crr-american"
    assert values.iv_model == "crr-american"
    assert values.delta_model == "black76-european"
    valuation = _registry().rth_bounds_utc("SPY", session, flow._AS_OF)[1]
    clock = _expiry_clock("SPY", trade_day, flow._AS_OF)
    tte = years_between_utc_ns(valuation, clock)
    solved = solve_iv_american(
        "call",
        market_price=float(good.close),
        spot=float(values.spot),
        strike=float(good.strike),
        rate=float(_RATE),
        tte_years=tte,
        steps=DEFAULT_AMERICAN_STEPS,
    )
    priced = crr_price(
        "call",
        style="american",
        spot=float(values.spot),
        strike=float(good.strike),
        rate=float(_RATE),
        tte_years=tte,
        volatility=solved.implied_volatility,
        steps=DEFAULT_AMERICAN_STEPS,
    )
    discount = __import__("math").exp(-float(_RATE) * tte)
    forward = float(values.spot) * __import__("math").exp(float(_RATE) * tte)
    greeks = greeks_european(
        "call",
        forward=forward,
        strike=float(good.strike),
        discount_factor=discount,
        rate=float(_RATE),
        tte_years=tte,
        volatility=solved.implied_volatility,
    )
    assert priced.price is not None and greeks.greeks is not None
    assert values.premium == exact_from_float(priced.price)
    assert values.implied_volatility == exact_from_float(solved.implied_volatility)
    assert values.delta == exact_from_float(greeks.greeks.delta)
    assert plan.entry_band_underlying.low <= plan.entry_band_underlying.high
    assert plan.stop_underlying < values.spot
    assert plan.target_ladder_underlying[0] < plan.target_ladder_underlying[1]
    assert plan.premium_stop_pct == Decimal("0.50")
    assert "volume" in plan.liquidity_note.lower()
    assert "bid" in plan.liquidity_note.lower()
    assert plan.actionability == "suggestion-owner-manual"
    assert "hand" in plan.manual_execution_note


def test_unsolved_quant_omits_the_plan() -> None:
    spy = flow._rising("SPY", "1")
    qqq = flow._rising("QQQ", "1")
    session = flow._boards()["SPY"]
    trade_day, _end = _next("SPY", session, flow._AS_OF)
    spot = _close_of(spy, "SPY", session)
    broken = _option(
        "SPY",
        session,
        trade_day,
        spot,
        "call",
        spot * 2,
        1000,
        flow._AS_OF,
    )
    snapshot = _desk(spy, qqq, [broken], lag_cap=2)
    row = _rows(snapshot)["SPY"]
    assert row.plan is None
    assert row.plan_reasons == ("PLAN_QUANT_FAILED",)
    assert snapshot.no_trade is True


def test_inputs_hash_changes_with_the_option_bar_and_is_seed_stable() -> None:
    spy = flow._rising("SPY", "1")
    qqq = flow._rising("QQQ", "1")
    session = flow._boards()["SPY"]
    trade_day, _end = _next("SPY", session, flow._AS_OF)
    first = _qualified("SPY", spy, "call", trade_day, volume=1000)
    second = _option(
        "SPY",
        session,
        trade_day,
        first.strike,
        "call",
        first.close,
        1001,
        flow._AS_OF,
    )
    left = _desk(spy, qqq, [first], lag_cap=2)
    right = _desk(spy, qqq, [second], lag_cap=2)
    assert left.inputs_sha256 != right.inputs_sha256
    repo = Path(__file__).resolve().parents[1]
    env_base = os.environ.copy()
    env_base["PYTHONPATH"] = os.pathsep.join((str(repo / "src"), str(repo / "tests")))
    script = (
        "import test_m3_advisory_plans as plans\n"
        "import sys\n"
        "sys.stdout.buffer.write(plans.canonical_plan_bytes())\n"
    )
    outputs = []
    for seed in ("0", "7"):
        env = dict(env_base)
        env["PYTHONHASHSEED"] = seed
        completed = subprocess.run(
            [sys.executable, "-c", script],
            cwd=repo,
            env=env,
            check=False,
            capture_output=True,
        )
        assert completed.returncode == 0, completed.stderr.decode()
        outputs.append(completed.stdout)
    assert outputs[0] == outputs[1]
    assert b'"size_state":"not-sized"' in outputs[0]


def test_ranking_plan_import_does_not_load_a_client() -> None:
    repo = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    env["PYTHONPATH"] = str(repo / "src")
    env["PYTHONHASHSEED"] = "0"
    script = """
import datetime as dt
import sys
from decimal import Decimal
from zoneinfo import ZoneInfo

import ceres_ranking
from ceres_ranking import build_advisory_plans
from ceres_ranking.models import SessionBar
from ceres_ranking.availability import effective_available_utc
from ceres_registry import load_registry
from ceres_registry.timeutil import local_day_bounds

registry = load_registry()
zone = ZoneInfo("America/New_York")
as_of = local_day_bounds(dt.date(2027, 3, 2), zone)[0]
limit = dt.datetime.fromtimestamp(as_of // 1_000_000_000, tz=dt.UTC).date()


def sessions(symbol):
    found = []
    day = dt.date(2026, 12, 15)
    while True:
        bounds = registry.rth_bounds_utc(symbol, day, as_of)
        if bounds is not None and bounds[1] <= as_of:
            found.append((day, bounds))
        if day >= limit:
            break
        day += dt.timedelta(days=1)
    return found


def bars(symbol, step):
    built = []
    price = Decimal("400")
    previous = None
    for index, (day, bounds) in enumerate(sessions(symbol)):
        close = price
        open_ = close if previous is None else previous
        end = bounds[1]
        visible = effective_available_utc(
            registry, symbol, day, as_of_utc=end, received_time_utc=end
        )
        built.append(
            SessionBar(
                canonical_symbol=symbol,
                source_symbol=symbol,
                session_date=day,
                open=open_,
                high=max(open_, close),
                low=min(open_, close),
                close=close,
                volume=Decimal(1000 + index),
                event_time_utc=end,
                provider_time_utc=end,
                received_time_utc=end,
                available_time_utc=visible,
                sequence_number=0,
                source="synthetic",
            )
        )
        previous = close
        price += Decimal(step)
    return built


page = build_advisory_plans(
    [*bars("SPY", "1"), *bars("QQQ", "1")],
    registry=registry,
    as_of_utc=as_of,
    correlation_id="probe",
    rate=Decimal("0.05"),
)
assert page.no_trade is True
assert all(row.plan is None for row in page.rows)
assert all(
    row.tradability == "degraded" and "DELAYED_SOURCE" in row.reason_codes
    for row in page.rows
)
banned = (
    "ceres_feed_unusual_whales.client",
    "ceres_feed_thetadata.client",
    "urllib.request",
    "http.client",
)
loaded = [name for name in banned if name in sys.modules]
if loaded:
    raise SystemExit("loaded " + ",".join(loaded))
assert ceres_ranking.build_advisory_plans is build_advisory_plans
"""
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=repo,
        env=env,
        check=False,
        capture_output=True,
    )
    assert completed.returncode == 0, completed.stderr.decode()


def test_plan_modules_do_not_price_on_their_own() -> None:
    names = {"crr_price", "solve_iv_american", "greeks_european", "exact_from_float"}
    for relative in ("plans.py", "models.py", "config.py"):
        source = (_SRC / "ceres_ranking" / relative).read_text(encoding="utf-8")
        tree = ast.parse(source)
        imported: set[str] = set()
        defined: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == "ceres_quant":
                imported.update(alias.name for alias in node.names)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                defined.add(node.name)
        if relative == "plans.py":
            assert names <= imported
        else:
            assert not imported
        assert not defined & {"black_scholes", "normal_cdf", "implied_vol"}


def test_authority_scan_accepts_ranking_sources() -> None:
    from test_p1_auth import scan_source_tree

    scan_source_tree(_SRC / "ceres_ranking")


def test_installed_wheel_loads_plan_defaults(tmp_path: Path) -> None:
    root = _SRC.parent
    uv = shutil.which("uv")
    assert uv is not None
    wheel_dir = tmp_path / "dist"
    wheel_dir.mkdir()
    subprocess.run(
        [uv, "build", "--wheel", "--out-dir", str(wheel_dir)],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    wheel = next(wheel_dir.glob("*.whl"))
    with zipfile.ZipFile(wheel) as archive:
        defaults = archive.read("ceres_ranking/data/defaults.json").decode()
    assert '"allow_spreads": false' in defaults
    assert '"premium_stop_pct": "0.50"' in defaults
    venv = tmp_path / "venv"
    subprocess.run(
        [uv, "venv", str(venv), "--python", "3.12"],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
    )
    python = price._venv_python(venv)
    subprocess.run(
        [uv, "pip", "install", "--python", str(python), str(wheel)],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
    )
    script = """
import datetime as dt
import inspect
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from ceres_ranking import RankingConfig, build_advisory_plans, load_ranking_config
from ceres_registry import load_registry
from ceres_registry.timeutil import local_day_bounds

config = load_ranking_config()
assert config.allow_spreads is False
assert config.delta_band == (Decimal("0.30"), Decimal("0.60"))
assert config.min_option_volume == 100
location = Path(inspect.getfile(build_advisory_plans)).resolve()
if "site-packages" not in location.parts:
    raise SystemExit(f"not installed: {location}")
try:
    RankingConfig(allow_spreads="true")
except Exception as exc:
    if type(exc).__name__ != "ValidationError":
        raise
else:
    raise SystemExit("non-bool flag was accepted")
as_of = local_day_bounds(dt.date(2027, 3, 2), ZoneInfo("America/New_York"))[0]
page = build_advisory_plans(
    [],
    registry=load_registry(),
    as_of_utc=as_of,
    correlation_id="installed",
    rate=Decimal("0.05"),
    governance_dir=Path(__import__("os").environ["CERES_GOVERNANCE"]),
)
assert page.no_trade is True
assert all(row.plan is None for row in page.rows)
"""
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("VIRTUAL_ENV", None)
    env["CERES_GOVERNANCE"] = str(root / "config")
    completed = subprocess.run(
        [str(python), "-c", script],
        cwd=tmp_path,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr + completed.stdout

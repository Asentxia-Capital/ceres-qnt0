"""SPXW 0DTE intraday plans stay unsized and use Black-76."""

from __future__ import annotations

import datetime as dt
import math
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from ceres_bridge.ladder import build_spxw_ladder
from ceres_bridge.models import LadderQuote, LadderRequest
from ceres_quant import (
    exact_from_float,
    greeks_european,
    price_european,
    solve_iv_european,
    years_between_utc_ns,
)
from ceres_ranking import (
    AdvisoryPlan,
    RankingConfig,
    SpxwIntradayInputs,
    SpxwPlanRefusal,
    build_spxw_intraday_plan,
    resolve_spxw_zero_dte,
)
from ceres_registry import load_registry
from ceres_registry.timeutil import local_to_utc_ns


def _ns(text: str) -> int:
    instant = dt.datetime.fromisoformat(text)
    delta = instant.astimezone(dt.UTC) - dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    seconds = delta.days * 86400 + delta.seconds
    return seconds * 1_000_000_000 + delta.microseconds * 1000


NOW = _ns("2026-12-15T15:00:00+00:00")
_NY = ZoneInfo("America/New_York")


class _ServerClock:
    instant = NOW


@pytest.fixture(autouse=True)
def _freeze_server_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    class _DateTime(dt.datetime):
        @classmethod
        def now(cls, tz: dt.tzinfo | None = None) -> dt.datetime:
            fixed = dt.datetime.fromtimestamp(
                _ServerClock.instant / 1_000_000_000, tz=dt.UTC
            )
            if tz is None:
                return fixed.replace(tzinfo=None)
            return fixed.astimezone(tz)

    monkeypatch.setattr("ceres_registry.timeutil.dt.datetime", _DateTime)


RATE = Decimal("0.05")
FORWARD = Decimal("5000")
STRIKE = Decimal("5000")
LOW = Decimal("4990")
HIGH = Decimal("5010")
ATR = Decimal("10")


def _clock() -> tuple[dt.date, int]:
    found = resolve_spxw_zero_dte(load_registry(), NOW)
    assert isinstance(found, tuple)
    return found


def _market() -> tuple[Decimal, Decimal, float, float]:
    _day, expiry = _clock()
    tte = years_between_utc_ns(NOW, expiry)
    discount = math.exp(-float(RATE) * tte)
    priced = price_european(
        "call",
        forward=float(FORWARD),
        strike=float(STRIKE),
        discount_factor=discount,
        tte_years=tte,
        volatility=0.2,
    )
    assert priced.status == "ok" and priced.price is not None
    mid = exact_from_float(priced.price)
    return mid - Decimal("0.05"), mid + Decimal("0.05"), tte, discount


def _inputs(**overrides: object) -> SpxwIntradayInputs:
    bid, ask, _tte, _discount = _market()
    payload: dict[str, object] = {
        "sentinel": "GREEN",
        "feed": "fresh",
        "as_of_utc": NOW,
        "source_time_utc": NOW,
        "correlation_id": "corr:spxw-plan",
        "right": "call",
        "strike": STRIKE,
        "spot": FORWARD,
        "forward": FORWARD,
        "rate": RATE,
        "bid": bid,
        "ask": ask,
        "session_low": LOW,
        "session_high": HIGH,
        "atr": ATR,
    }
    payload.update(overrides)
    return SpxwIntradayInputs.model_validate(payload)


def test_green_fresh_plan_is_unsized_black76() -> None:
    day, expiry = _clock()
    bid, ask, tte, discount = _market()
    plan = build_spxw_intraday_plan(_inputs(), registry=load_registry())
    assert isinstance(plan, AdvisoryPlan)
    assert plan.horizon == "intraday"
    assert plan.dte == 0
    assert plan.size_state == "not-sized"
    assert plan.actionability == "suggestion-owner-manual"
    assert plan.contract.root == "SPXW"
    assert plan.contract.expiry == day
    assert plan.contract.strike == STRIKE
    assert plan.expires_at_utc == expiry
    assert plan.target_session == day.isoformat()
    assert plan.session_lag_trading_days == 0
    assert plan.entry_band_underlying.low == LOW
    assert plan.entry_band_underlying.high == HIGH
    assert plan.stop_underlying < plan.entry_band_underlying.low
    assert plan.target_ladder_underlying[0] > plan.entry_band_underlying.high
    assert plan.premium_stop_pct == Decimal("0.50")
    values = plan.quant_values
    assert values.source == "ceres-quant"
    assert values.style == "european"
    assert values.premium_model == "black76-european"
    assert values.iv_model == "black76-european"
    assert values.delta_model == "black76-european"
    assert values.steps is None
    market = float((bid + ask) / 2)
    solved = solve_iv_european(
        "call",
        market_price=market,
        forward=float(FORWARD),
        strike=float(STRIKE),
        discount_factor=discount,
        tte_years=tte,
    )
    assert solved.status == "ok" and solved.implied_volatility is not None
    priced = price_european(
        "call",
        forward=float(FORWARD),
        strike=float(STRIKE),
        discount_factor=discount,
        tte_years=tte,
        volatility=solved.implied_volatility,
    )
    greeks = greeks_european(
        "call",
        forward=float(FORWARD),
        strike=float(STRIKE),
        discount_factor=discount,
        rate=float(RATE),
        tte_years=tte,
        volatility=solved.implied_volatility,
    )
    assert priced.status == "ok" and priced.price is not None
    assert greeks.status == "ok" and greeks.greeks is not None
    assert values.premium == exact_from_float(priced.price)
    assert values.implied_volatility == exact_from_float(solved.implied_volatility)
    assert values.delta == exact_from_float(greeks.greeks.delta)
    dumped = plan.model_dump()
    assert "quantity" not in dumped
    assert "contracts" not in dumped
    assert dumped["size_state"] == "not-sized"


@pytest.mark.parametrize("sentinel", ["AMBER", "RED", "UNKNOWN"])
def test_non_green_sentinel_refuses(sentinel: str) -> None:
    refused = build_spxw_intraday_plan(
        _inputs(sentinel=sentinel), registry=load_registry()
    )
    assert isinstance(refused, SpxwPlanRefusal)
    assert refused.reason == "sentinel-not-green"
    assert refused.plan is None
    assert refused.sentinel == sentinel


@pytest.mark.parametrize(
    ("feed", "reason"),
    [("stale", "stale-feed"), ("unavailable", "feed-unavailable")],
)
def test_stale_or_missing_feed_refuses(feed: str, reason: str) -> None:
    refused = build_spxw_intraday_plan(_inputs(feed=feed), registry=load_registry())
    assert isinstance(refused, SpxwPlanRefusal)
    assert refused.reason == reason
    assert refused.plan is None


def test_closed_session_refuses_without_a_plan() -> None:
    refused = build_spxw_intraday_plan(
        _inputs(as_of_utc=_ns("2026-12-12T15:00:00+00:00")),
        registry=load_registry(),
    )
    assert isinstance(refused, SpxwPlanRefusal)
    assert refused.reason in {"calendar-unavailable", "not-zero-dte", "session-closed"}
    assert refused.plan is None


def test_fresh_flag_does_not_hide_a_stale_or_future_quote() -> None:
    stale = build_spxw_intraday_plan(
        _inputs(feed="fresh", source_time_utc=NOW - 16 * 1_000_000_000),
        registry=load_registry(),
    )
    assert isinstance(stale, SpxwPlanRefusal)
    assert stale.reason == "stale-feed"
    assert stale.plan is None
    skewed = build_spxw_intraday_plan(
        _inputs(feed="fresh", source_time_utc=NOW + 2 * 1_000_000_000),
        registry=load_registry(),
    )
    assert isinstance(skewed, SpxwPlanRefusal)
    assert skewed.reason == "clock-skew"
    assert skewed.plan is None


def test_expiring_spxw_stops_at_the_registry_last_trade() -> None:
    registry = load_registry()
    day = dt.date(2026, 12, 15)
    before = local_to_utc_ns(day, "15:59", _NY)
    last_trade = local_to_utc_ns(day, "16:00", _NY)
    still_rth = local_to_utc_ns(day, "16:05", _NY)
    opened = resolve_spxw_zero_dte(registry, before)
    assert isinstance(opened, tuple)
    assert opened[1] == last_trade
    window = registry.rth_bounds_utc("SPXW", day, before)
    assert window is not None and window[1] > last_trade
    assert resolve_spxw_zero_dte(registry, last_trade) == "session-closed"
    assert resolve_spxw_zero_dte(registry, still_rth) == "session-closed"
    _ServerClock.instant = still_rth
    try:
        refused = build_spxw_intraday_plan(
            _inputs(as_of_utc=still_rth, source_time_utc=still_rth),
            registry=registry,
        )
        ladder = build_spxw_ladder(
            LadderRequest(
                sentinel="GREEN",
                feed="fresh",
                as_of_utc=still_rth,
                source_time_utc=still_rth,
                correlation_id="corr:after-last-trade",
                forward=FORWARD,
                rate=RATE,
                quotes=(
                    LadderQuote(
                        right="call",
                        strike=STRIKE,
                        bid=Decimal("1"),
                        ask=Decimal("2"),
                        source_time_utc=still_rth,
                    ),
                ),
            ),
            registry=registry,
        )
    finally:
        _ServerClock.instant = NOW
    assert isinstance(refused, SpxwPlanRefusal)
    assert refused.reason == "session-closed"
    assert refused.plan is None
    assert ladder.status == "abstain"
    assert ladder.reason == "session-closed"
    assert ladder.rungs == ()


def test_delta_outside_the_configured_band_refuses() -> None:
    narrow = RankingConfig(
        delta_band=(Decimal("0.01"), Decimal("0.02")),
    )
    refused = build_spxw_intraday_plan(
        _inputs(), registry=load_registry(), config=narrow
    )
    assert isinstance(refused, SpxwPlanRefusal)
    assert refused.reason == "delta-outside-band"

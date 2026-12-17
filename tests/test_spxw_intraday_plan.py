"""SPXW 0DTE intraday plans stay unsized and use Black-76."""

from __future__ import annotations

import datetime as dt
import math
from decimal import Decimal

import pytest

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


def _ns(text: str) -> int:
    instant = dt.datetime.fromisoformat(text)
    delta = instant.astimezone(dt.UTC) - dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    seconds = delta.days * 86400 + delta.seconds
    return seconds * 1_000_000_000 + delta.microseconds * 1000


NOW = _ns("2026-12-15T15:00:00+00:00")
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
    assert plan.session_lag_trading_days == 1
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


def test_delta_outside_the_configured_band_refuses() -> None:
    narrow = RankingConfig(
        delta_band=(Decimal("0.01"), Decimal("0.02")),
    )
    refused = build_spxw_intraday_plan(
        _inputs(), registry=load_registry(), config=narrow
    )
    assert isinstance(refused, SpxwPlanRefusal)
    assert refused.reason == "delta-outside-band"

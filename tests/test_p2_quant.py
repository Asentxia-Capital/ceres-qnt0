"""WP-10 Phase 2 deterministic options pricing, Greeks, and IV engine tests.

Golden prices were computed independently of the implementation formulas
through the ``statistics.NormalDist`` code path and embedded as literals;
finite-difference tolerances below are set well above observed cross-check
errors (delta/gamma <= 1.3e-7, vega <= 7.8e-6, theta <= 5.7e-5, rho <=
1.8e-10) while remaining tight enough to catch a formula error.

PROPOSAL (plan 5.4.1) — cross-checking against an independent QuantLib build
remains a deferred follow-up; no QuantLib dependency is added here.
"""

from __future__ import annotations

import ast
import importlib.util
import math
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from ceres_quant import (
    INTERNAL_SOURCE,
    NS_PER_YEAR_ACT_365F,
    QUANT_MODEL_VERSION,
    QUANT_MODELS,
    DividendAssumption,
    GreeksRecord,
    ImpliedVolatilityRecord,
    crr_price,
    exact_from_float,
    greeks_european,
    price_european,
    solve_iv_american,
    solve_iv_european,
    years_between_utc_ns,
)

P2_QUANT_01 = pytest.mark.__getattr__("P2-QUANT-01")
P2_QUANT_02 = pytest.mark.__getattr__("P2-QUANT-02")
P2_QUANT_03 = pytest.mark.__getattr__("P2-QUANT-03")
P2_QUANT_04 = pytest.mark.__getattr__("P2-QUANT-04")
P2_QUANT_05 = pytest.mark.__getattr__("P2-QUANT-05")
P2_QUANT_06 = pytest.mark.__getattr__("P2-QUANT-06")

SOURCE_ROOT = Path(__file__).resolve().parents[1] / "src"
SCHEMA_PATH = (
    Path(__file__).resolve().parents[1] / "schemas" / "ceres-contracts.schema.json"
)
GOLDEN_TOLERANCE = 1e-9
# Finite-difference cross-check tolerances (see module docstring).
FD_DELTA_TOLERANCE = 1e-5
FD_GAMMA_TOLERANCE = 1e-5
FD_VEGA_TOLERANCE = 1e-4
FD_THETA_TOLERANCE = 1e-3
FD_RHO_TOLERANCE = 1e-5
CRR_CONVERGENCE_TOLERANCE = 3e-3

VALUATION_UTC = 1_800_000_000_000_000_000


def _expiry_for_years(years: float) -> int:
    return VALUATION_UTC + round(years * NS_PER_YEAR_ACT_365F)


def _assert_close(actual: float, expected: float, tolerance: float) -> None:
    assert abs(actual - expected) <= tolerance + 1e-12 * abs(expected)


@P2_QUANT_01
@pytest.mark.parametrize(
    (
        "option_right",
        "forward",
        "strike",
        "rate",
        "tte_years",
        "volatility",
        "expected",
    ),
    [
        ("call", 100.0, 100.0, 0.0, 1.0, 0.2, 7.965567455405804),
        ("put", 100.0, 100.0, 0.0, 1.0, 0.2, 7.965567455405804),
        ("call", 105.0, 100.0, 0.05, 0.5, 0.25, 9.745035937120274),
        ("put", 105.0, 100.0, 0.05, 0.5, 0.25, 4.868486376978612),
        ("call", 6000.0, 6000.0, 0.043, 1.0 / 365.0, 0.15, 18.791171840942443),
        ("call", 6500.0, 5800.0, 0.04, 2.0 / 365.0, 0.12, 699.8465921548985),
        ("put", 6000.0, 5500.0, 0.04, 7.0 / 365.0, 0.22, 0.11014623271221925),
    ],
)
def test_black76_golden_cases(
    option_right: str,
    forward: float,
    strike: float,
    rate: float,
    tte_years: float,
    volatility: float,
    expected: float,
) -> None:
    outcome = price_european(
        option_right,
        forward=forward,
        strike=strike,
        discount_factor=math.exp(-rate * tte_years),
        tte_years=tte_years,
        volatility=volatility,
    )
    assert outcome.status == "ok"
    _assert_close(outcome.price, expected, GOLDEN_TOLERANCE)


@P2_QUANT_01
@pytest.mark.parametrize(
    ("forward", "strike", "rate", "tte_years", "volatility"),
    [
        (100.0, 100.0, 0.0, 1.0, 0.2),
        (105.0, 100.0, 0.05, 0.5, 0.25),
        (6000.0, 6100.0, 0.043, 1.0 / 365.0, 0.15),
        (95.0, 100.0, 0.02, 30.0 / 365.0, 0.35),
    ],
)
def test_black76_put_call_parity(
    forward: float,
    strike: float,
    rate: float,
    tte_years: float,
    volatility: float,
) -> None:
    discount = math.exp(-rate * tte_years)
    call = price_european(
        "call",
        forward=forward,
        strike=strike,
        discount_factor=discount,
        tte_years=tte_years,
        volatility=volatility,
    )
    put = price_european(
        "put",
        forward=forward,
        strike=strike,
        discount_factor=discount,
        tte_years=tte_years,
        volatility=volatility,
    )
    assert call.status == "ok" and put.status == "ok"
    _assert_close(call.price - put.price, discount * (forward - strike), 1e-9)


@P2_QUANT_01
def test_black76_moneyness_grid_ordering() -> None:
    discount = math.exp(-0.04 / 365)
    tte = 1.0 / 365.0
    calls = [
        price_european(
            "call",
            forward=6000.0,
            strike=strike,
            discount_factor=discount,
            tte_years=tte,
            volatility=0.15,
        ).price
        for strike in (5900.0, 6000.0, 6100.0)
    ]
    puts = [
        price_european(
            "put",
            forward=6000.0,
            strike=strike,
            discount_factor=discount,
            tte_years=tte,
            volatility=0.15,
        ).price
        for strike in (5900.0, 6000.0, 6100.0)
    ]
    assert calls[0] > calls[1] > calls[2] > 0.0
    assert puts[2] > puts[1] > puts[0] > 0.0


@P2_QUANT_01
def test_black76_near_zero_dte_expiry() -> None:
    one_hour_years = years_between_utc_ns(
        VALUATION_UTC, VALUATION_UTC + 3_600_000_000_000
    )
    one_day_years = years_between_utc_ns(
        VALUATION_UTC, VALUATION_UTC + 86_400_000_000_000
    )
    assert one_day_years == pytest.approx(1.0 / 365.0)
    discount = math.exp(-0.043 * one_hour_years)
    hourly = price_european(
        "call",
        forward=6000.0,
        strike=6000.0,
        discount_factor=discount,
        tte_years=one_hour_years,
        volatility=0.15,
    )
    daily = price_european(
        "call",
        forward=6000.0,
        strike=6000.0,
        discount_factor=math.exp(-0.043 * one_day_years),
        tte_years=one_day_years,
        volatility=0.15,
    )
    assert hourly.status == "ok" and daily.status == "ok"
    assert 0.0 < hourly.price < daily.price


@P2_QUANT_01
def test_black76_deep_itm_and_far_otm_limits() -> None:
    tte = 2.0 / 365.0
    discount = math.exp(-0.04 * tte)
    deep = price_european(
        "call",
        forward=6500.0,
        strike=5800.0,
        discount_factor=discount,
        tte_years=tte,
        volatility=0.12,
    )
    _assert_close(deep.price, discount * 700.0, 1e-3)
    far = price_european(
        "call",
        forward=6000.0,
        strike=7500.0,
        discount_factor=discount,
        tte_years=tte,
        volatility=0.12,
    )
    assert far.status == "ok"
    assert far.price < 1e-6


@P2_QUANT_02
@pytest.mark.parametrize(
    ("option_right", "forward", "strike", "rate", "tte_years", "volatility"),
    [
        ("call", 100.0, 100.0, 0.05, 1.0, 0.2),
        ("put", 100.0, 100.0, 0.05, 1.0, 0.2),
        ("call", 105.0, 100.0, 0.05, 0.5, 0.25),
        ("put", 105.0, 100.0, 0.05, 0.5, 0.25),
        ("call", 6000.0, 6000.0, 0.043, 1.0 / 365.0, 0.15),
        ("put", 6000.0, 5500.0, 0.04, 7.0 / 365.0, 0.22),
    ],
)
def test_analytical_greeks_match_finite_differences(
    option_right: str,
    forward: float,
    strike: float,
    rate: float,
    tte_years: float,
    volatility: float,
) -> None:
    outcome = greeks_european(
        option_right,
        forward=forward,
        strike=strike,
        discount_factor=math.exp(-rate * tte_years),
        rate=rate,
        tte_years=tte_years,
        volatility=volatility,
    )
    assert outcome.status == "ok"
    greeks = outcome.greeks

    def price(
        forward_shift: float = 0.0,
        volatility_shift: float = 0.0,
        tte_shift: float = 0.0,
        rate_shift: float = 0.0,
    ) -> float:
        shifted_tte = tte_years + tte_shift
        shifted_rate = rate + rate_shift
        return price_european(
            option_right,
            forward=forward + forward_shift,
            strike=strike,
            discount_factor=math.exp(-shifted_rate * shifted_tte),
            tte_years=shifted_tte,
            volatility=volatility + volatility_shift,
        ).price

    h_forward = 1e-4 * forward
    fd_delta = (price(h_forward) - price(-h_forward)) / (2.0 * h_forward)
    fd_gamma = (price(h_forward) - 2.0 * price() + price(-h_forward)) / h_forward**2
    h_vol = 1e-4
    fd_vega = (price(volatility_shift=h_vol) - price(volatility_shift=-h_vol)) / (
        2.0 * h_vol
    )
    h_tte = 1e-6
    fd_theta = -(price(tte_shift=h_tte) - price(tte_shift=-h_tte)) / (2.0 * h_tte)
    h_rate = 1e-5
    fd_rho = (price(rate_shift=h_rate) - price(rate_shift=-h_rate)) / (2.0 * h_rate)

    _assert_close(fd_delta, greeks.delta, FD_DELTA_TOLERANCE)
    _assert_close(fd_gamma, greeks.gamma, FD_GAMMA_TOLERANCE)
    _assert_close(fd_vega, greeks.vega, FD_VEGA_TOLERANCE)
    _assert_close(fd_theta, greeks.theta, FD_THETA_TOLERANCE)
    _assert_close(fd_rho, greeks.rho, FD_RHO_TOLERANCE)


@P2_QUANT_02
def test_greeks_golden_values() -> None:
    outcome = greeks_european(
        "call",
        forward=100.0,
        strike=100.0,
        discount_factor=1.0,
        rate=0.0,
        tte_years=1.0,
        volatility=0.2,
    )
    assert outcome.status == "ok"
    _assert_close(outcome.price, 7.965567455405804, GOLDEN_TOLERANCE)
    _assert_close(outcome.greeks.delta, 0.539827837277029, GOLDEN_TOLERANCE)
    _assert_close(outcome.greeks.gamma, 0.01984762737385059, GOLDEN_TOLERANCE)
    _assert_close(outcome.greeks.theta, -3.969525474770118, GOLDEN_TOLERANCE)
    _assert_close(outcome.greeks.vega, 39.69525474770118, GOLDEN_TOLERANCE)
    _assert_close(outcome.greeks.rho, -7.965567455405804, GOLDEN_TOLERANCE)
    put = greeks_european(
        "put",
        forward=100.0,
        strike=100.0,
        discount_factor=1.0,
        rate=0.0,
        tte_years=1.0,
        volatility=0.2,
    )
    _assert_close(put.greeks.delta, -0.460172162722971, GOLDEN_TOLERANCE)


@P2_QUANT_03
@pytest.mark.parametrize("strike", (90.0, 100.0, 110.0))
def test_american_put_carries_early_assignment_premium(strike: float) -> None:
    common = {
        "spot": 100.0,
        "strike": strike,
        "rate": 0.05,
        "tte_years": 1.0,
        "volatility": 0.2,
        "steps": 400,
    }
    american = crr_price("put", style="american", **common)
    european = crr_price("put", style="european", **common)
    assert american.status == "ok" and european.status == "ok"
    assert american.price > european.price


@P2_QUANT_03
@pytest.mark.parametrize(
    ("option_right", "spot", "strike", "rate", "tte_years", "volatility"),
    [
        ("call", 100.0, 100.0, 0.05, 1.0, 0.2),
        ("put", 100.0, 100.0, 0.05, 1.0, 0.2),
        ("call", 450.0, 470.0, 0.04, 0.25, 0.3),
        ("put", 450.0, 430.0, 0.04, 0.25, 0.3),
        ("put", 100.0, 120.0, 0.08, 2.0, 0.15),
        ("call", 100.0, 80.0, 0.01, 0.5, 0.4),
    ],
)
def test_american_price_never_below_european(
    option_right: str,
    spot: float,
    strike: float,
    rate: float,
    tte_years: float,
    volatility: float,
) -> None:
    common = {
        "spot": spot,
        "strike": strike,
        "rate": rate,
        "tte_years": tte_years,
        "volatility": volatility,
        "steps": 200,
    }
    american = crr_price(option_right, style="american", **common)
    european = crr_price(option_right, style="european", **common)
    assert american.status == "ok" and european.status == "ok"
    assert american.price >= european.price - 1e-9


@P2_QUANT_03
def test_american_call_without_dividends_equals_european() -> None:
    common = {
        "spot": 100.0,
        "strike": 100.0,
        "rate": 0.05,
        "tte_years": 1.0,
        "volatility": 0.2,
        "steps": 400,
    }
    american = crr_price("call", style="american", **common)
    european = crr_price("call", style="european", **common)
    assert american.status == "ok" and european.status == "ok"
    assert abs(american.price - european.price) < 1e-9


@P2_QUANT_03
def test_deep_itm_call_near_dividend_assigns_early() -> None:
    common = {
        "spot": 100.0,
        "strike": 80.0,
        "rate": 0.05,
        "tte_years": 0.5,
        "volatility": 0.2,
        "steps": 400,
        "dividend_times_years": (0.4,),
        "dividend_amounts": (4.0,),
    }
    american = crr_price("call", style="american", **common)
    european = crr_price("call", style="european", **common)
    assert american.status == "ok" and european.status == "ok"
    assert american.price > european.price + 1.0


@P2_QUANT_03
def test_crr_european_converges_to_black76() -> None:
    rate, tte, spot, strike, volatility = 0.05, 1.0, 100.0, 100.0, 0.2
    forward = spot * math.exp(rate * tte)
    reference = price_european(
        "call",
        forward=forward,
        strike=strike,
        discount_factor=math.exp(-rate * tte),
        tte_years=tte,
        volatility=volatility,
    ).price
    errors = []
    for steps in (100, 400, 1600):
        outcome = crr_price(
            "call",
            style="european",
            spot=spot,
            strike=strike,
            rate=rate,
            tte_years=tte,
            volatility=volatility,
            steps=steps,
        )
        errors.append(abs(outcome.price - reference))
    assert errors[0] > errors[1] > errors[2]
    assert errors[2] < CRR_CONVERGENCE_TOLERANCE


@P2_QUANT_03
def test_crr_escrowed_dividends_converge_to_adjusted_black76() -> None:
    spot, strike, rate, tte, volatility = 100.0, 80.0, 0.05, 0.5, 0.2
    div_time, div_amount = 0.4, 4.0
    pv_dividend = div_amount * math.exp(-rate * div_time)
    adjusted_forward = (spot - pv_dividend) * math.exp(rate * tte)
    reference = price_european(
        "call",
        forward=adjusted_forward,
        strike=strike,
        discount_factor=math.exp(-rate * tte),
        tte_years=tte,
        volatility=volatility,
    ).price
    outcome = crr_price(
        "call",
        style="european",
        spot=spot,
        strike=strike,
        rate=rate,
        tte_years=tte,
        volatility=volatility,
        steps=1600,
        dividend_times_years=(div_time,),
        dividend_amounts=(div_amount,),
    )
    assert outcome.status == "ok"
    assert abs(outcome.price - reference) < CRR_CONVERGENCE_TOLERANCE


@P2_QUANT_03
def test_crr_rejects_unstable_lattice_and_excess_dividends() -> None:
    unstable = crr_price(
        "call",
        style="american",
        spot=100.0,
        strike=100.0,
        rate=0.5,
        tte_years=1.0,
        volatility=0.001,
        steps=1,
    )
    assert unstable.status == "rejected"
    assert unstable.rejection.reason == "invalid-input"
    assert "lattice probability" in unstable.rejection.detail
    excess = crr_price(
        "call",
        style="american",
        spot=10.0,
        strike=8.0,
        rate=0.05,
        tte_years=0.5,
        volatility=0.2,
        steps=100,
        dividend_times_years=(0.25,),
        dividend_amounts=(11.0,),
    )
    assert excess.status == "rejected"
    assert excess.rejection.reason == "invalid-input"


@P2_QUANT_04
@pytest.mark.parametrize(
    ("option_right", "forward", "strike", "rate", "tte_years", "volatility"),
    [
        ("call", 100.0, 100.0, 0.0, 1.0, 0.05),
        ("put", 100.0, 95.0, 0.05, 0.5, 0.2),
        ("call", 6000.0, 6050.0, 0.04, 3.0 / 365.0, 0.2345),
        ("put", 6000.0, 6000.0, 0.043, 1.0 / 365.0, 0.15),
        ("call", 100.0, 120.0, 0.02, 2.0, 0.8),
    ],
)
def test_european_iv_round_trip(
    option_right: str,
    forward: float,
    strike: float,
    rate: float,
    tte_years: float,
    volatility: float,
) -> None:
    discount = math.exp(-rate * tte_years)
    price = price_european(
        option_right,
        forward=forward,
        strike=strike,
        discount_factor=discount,
        tte_years=tte_years,
        volatility=volatility,
    ).price
    solved = solve_iv_european(
        option_right,
        market_price=price,
        forward=forward,
        strike=strike,
        discount_factor=discount,
        tte_years=tte_years,
    )
    assert solved.status == "ok"
    assert solved.solver_iterations > 0
    assert abs(solved.implied_volatility - volatility) < 1e-8
    repriced = price_european(
        option_right,
        forward=forward,
        strike=strike,
        discount_factor=discount,
        tte_years=tte_years,
        volatility=solved.implied_volatility,
    ).price
    _assert_close(repriced, price, 1e-8)


@P2_QUANT_04
@pytest.mark.parametrize(
    ("strike", "market_price"),
    [(110.0, 10.0), (70.0, 0.0)],
)
def test_american_flat_vega_quotes_are_not_a_root(
    strike: float, market_price: float
) -> None:
    solved = solve_iv_american(
        "put",
        market_price=market_price,
        spot=100.0,
        strike=strike,
        rate=0.05,
        tte_years=1.0,
        steps=100,
    )
    assert solved.status == "rejected"
    assert solved.implied_volatility is None
    assert solved.rejection.reason == "no-solution"
    assert "not unique" in solved.rejection.detail


@P2_QUANT_04
def test_american_iv_rejects_none_dividends() -> None:
    solved = solve_iv_american(
        "put",
        market_price=10.0,
        spot=100.0,
        strike=110.0,
        rate=0.05,
        tte_years=1.0,
        dividend_times_years=None,
        dividend_amounts=None,
    )
    assert solved.status == "rejected"
    assert solved.rejection.reason == "invalid-input"
    one_sided = solve_iv_american(
        "call",
        market_price=8.0,
        spot=100.0,
        strike=100.0,
        rate=0.05,
        tte_years=1.0,
        dividend_amounts=None,
    )
    assert one_sided.status == "rejected"
    assert one_sided.rejection.reason == "invalid-input"


@P2_QUANT_04
def test_american_unique_put_round_trip_stays_ok() -> None:
    common = {
        "spot": 100.0,
        "strike": 110.0,
        "rate": 0.05,
        "tte_years": 1.0,
        "steps": 200,
    }
    price = crr_price("put", style="american", volatility=0.3, **common).price
    assert price > 10.0
    solved = solve_iv_american("put", market_price=price, **common)
    assert solved.status == "ok"
    assert abs(solved.implied_volatility - 0.3) < 1e-6
    repriced = crr_price(
        "put",
        style="american",
        volatility=solved.implied_volatility,
        **common,
    ).price
    _assert_close(repriced, price, 1e-8)


@P2_QUANT_04
def test_american_iv_round_trip() -> None:
    common = {
        "spot": 100.0,
        "strike": 100.0,
        "rate": 0.05,
        "tte_years": 0.5,
        "steps": 150,
        "dividend_times_years": (0.25,),
        "dividend_amounts": (1.5,),
    }
    price = crr_price("call", style="american", volatility=0.3, **common).price
    solved = solve_iv_american("call", market_price=price, **common)
    assert solved.status == "ok"
    assert abs(solved.implied_volatility - 0.3) < 1e-6
    repriced = crr_price(
        "call",
        style="american",
        volatility=solved.implied_volatility,
        **common,
    ).price
    _assert_close(repriced, price, 1e-8)


@P2_QUANT_04
def test_iv_rejects_arbitrage_bound_violations() -> None:
    below = solve_iv_european(
        "call",
        market_price=4.9,
        forward=105.0,
        strike=100.0,
        discount_factor=1.0,
        tte_years=1.0,
    )
    assert below.status == "rejected"
    assert below.rejection.reason == "arbitrage-bound-violation"
    above = solve_iv_european(
        "call",
        market_price=101.0,
        forward=100.0,
        strike=100.0,
        discount_factor=1.0,
        tte_years=1.0,
    )
    assert above.status == "rejected"
    assert above.rejection.reason == "arbitrage-bound-violation"
    above_put = solve_iv_european(
        "put",
        market_price=100.5,
        forward=95.0,
        strike=100.0,
        discount_factor=1.0,
        tte_years=1.0,
    )
    assert above_put.rejection.reason == "arbitrage-bound-violation"


@P2_QUANT_04
def test_iv_rejects_locked_or_crossed_market() -> None:
    base = {
        "option_right": "call",
        "market_price": 8.0,
        "forward": 100.0,
        "strike": 100.0,
        "discount_factor": 1.0,
        "tte_years": 1.0,
    }
    locked = solve_iv_european(**base, bid=8.0, ask=8.0)
    assert locked.status == "rejected"
    assert locked.rejection.reason == "locked-or-crossed-market"
    crossed = solve_iv_european(**base, bid=8.1, ask=8.0)
    assert crossed.status == "rejected"
    assert crossed.rejection.reason == "locked-or-crossed-market"
    two_sided = solve_iv_european(**{**base, "market_price": 7.965567455405804})
    with_quote = solve_iv_european(
        **{**base, "market_price": 7.965567455405804}, bid=7.9, ask=8.1
    )
    assert two_sided.status == "ok" and with_quote.status == "ok"
    assert two_sided.implied_volatility == with_quote.implied_volatility


@P2_QUANT_04
def test_iv_rejects_invalid_quotes() -> None:
    base = {
        "option_right": "call",
        "forward": 100.0,
        "strike": 100.0,
        "discount_factor": 1.0,
        "tte_years": 1.0,
    }
    negative = solve_iv_european(**base, market_price=-0.01)
    assert negative.rejection.reason == "invalid-quote"
    one_sided = solve_iv_european(**base, market_price=8.0, bid=7.9)
    assert one_sided.rejection.reason == "invalid-quote"
    outside = solve_iv_european(**base, market_price=9.0, bid=7.9, ask=8.1)
    assert outside.rejection.reason == "invalid-quote"


@P2_QUANT_04
def test_iv_rejects_non_positive_time_to_expiry() -> None:
    base = {
        "option_right": "call",
        "market_price": 8.0,
        "forward": 100.0,
        "strike": 100.0,
        "discount_factor": 1.0,
    }
    for tte in (0.0, -1.0):
        european = solve_iv_european(**base, tte_years=tte)
        assert european.status == "rejected"
        assert european.rejection.reason == "non-positive-time-to-expiry"
        american = solve_iv_american(
            "call",
            market_price=8.0,
            spot=100.0,
            strike=100.0,
            rate=0.05,
            tte_years=tte,
        )
        assert american.status == "rejected"
        assert american.rejection.reason == "non-positive-time-to-expiry"


@P2_QUANT_04
def test_iv_no_solution_cases() -> None:
    intrinsic = solve_iv_european(
        "call",
        market_price=5.0,
        forward=105.0,
        strike=100.0,
        discount_factor=1.0,
        tte_years=1.0,
    )
    assert intrinsic.status == "rejected"
    assert intrinsic.rejection.reason == "no-solution"
    near_upper = solve_iv_european(
        "call",
        market_price=99.9999,
        forward=100.0,
        strike=100.0,
        discount_factor=1.0,
        tte_years=1.0 / 365.0,
    )
    assert near_upper.status == "rejected"
    assert near_upper.rejection.reason == "no-solution"
    american_upper = solve_iv_american(
        "call",
        market_price=99.9999,
        spot=100.0,
        strike=100.0,
        rate=0.05,
        tte_years=1.0 / 365.0,
    )
    assert american_upper.status == "rejected"
    assert american_upper.rejection.reason == "no-solution"


def _provenance_fields(**overrides: object) -> dict[str, object]:
    fields: dict[str, object] = {
        "schema_version": "1.0.0",
        "record_id": "greeks:spxw-6000c-20261211",
        "correlation_id": "p2-quant-test",
        "origin": "internal",
        "source": INTERNAL_SOURCE,
        "formula_version": QUANT_MODEL_VERSION,
        "created_time_utc": VALUATION_UTC,
        "valuation_time_utc": VALUATION_UTC,
        "expiry_time_utc": _expiry_for_years(1.0 / 365.0),
        "underlying_source": "synthetic-fixture",
        "forward_source": "synthetic-forward",
        "rate": "0.043",
        "volatility_input": "0.15",
        "dividend_assumption": DividendAssumption(schema_version="1.0.0", model="none"),
        "exercise_style": "european",
        "settlement_convention": "AM",
        "day_count_convention": "act-365f",
        "timezone": "UTC",
        "tte_rule": "expiry-minus-valuation-act365f",
        "instrument_id": "instrument:spxw-6000c",
        "option_right": "call",
        "forward": "6000",
        "strike": "6000",
        "discount_factor": "0.99988",
        "time_to_expiry_years": exact_from_float(1.0 / 365.0),
    }
    fields.update(overrides)
    return fields


def _computed_greeks_record() -> GreeksRecord:
    tte = 1.0 / 365.0
    outcome = greeks_european(
        "call",
        forward=6000.0,
        strike=6000.0,
        discount_factor=math.exp(-0.043 * tte),
        rate=0.043,
        tte_years=tte,
        volatility=0.15,
    )
    assert outcome.status == "ok"
    return GreeksRecord(
        **_provenance_fields(
            discount_factor=exact_from_float(math.exp(-0.043 * tte)),
            price=exact_from_float(outcome.price),
            delta=exact_from_float(outcome.greeks.delta),
            gamma=exact_from_float(outcome.greeks.gamma),
            theta=exact_from_float(outcome.greeks.theta),
            vega=exact_from_float(outcome.greeks.vega),
            rho=exact_from_float(outcome.greeks.rho),
        )
    )


@P2_QUANT_05
def test_greeks_record_from_computation_is_versioned_and_complete() -> None:
    record = _computed_greeks_record()
    assert record.schema_version == "1.0.0"
    assert record.formula_version == QUANT_MODEL_VERSION
    assert record.origin == "internal"
    assert record.source == INTERNAL_SOURCE
    assert record.exercise_style == "european"
    assert record.settlement_convention == "AM"
    assert record.day_count_convention == "act-365f"
    assert record.timezone == "UTC"
    assert record.tte_rule == "expiry-minus-valuation-act365f"
    _assert_close(
        float(record.delta),
        math.exp(-0.043 / 365.0) * 0.5015661154771531,
        1e-9,
    )
    round_tripped = GreeksRecord.model_validate_json(record.model_dump_json())
    assert round_tripped == record


@P2_QUANT_05
def test_records_are_immutable_and_forbid_extra_fields() -> None:
    record = _computed_greeks_record()
    with pytest.raises(ValidationError):
        record.delta = Decimal("0.5")
    with pytest.raises(ValidationError):
        GreeksRecord(
            **_provenance_fields(
                price="18.79",
                delta="0.5",
                gamma="0.008",
                theta="-3.0",
                vega="125.0",
                rho="-0.5",
                unexpected_field="nope",
            )
        )


@P2_QUANT_05
def test_vendor_values_are_never_silently_substituted() -> None:
    internal = _computed_greeks_record()
    vendor = GreeksRecord(
        **_provenance_fields(
            record_id="greeks:vendor-spxw-6000c-20261211",
            origin="vendor",
            source="vendor-opra-synthetic",
            volatility_input="0.16",
            price="18.80",
            delta="0.51",
            gamma="0.0085",
            theta="-3.1",
            vega="125.5",
            rho="-0.51",
        )
    )
    assert internal.origin == "internal" and vendor.origin == "vendor"
    assert internal.source != vendor.source
    assert vendor.delta == Decimal("0.51")
    recomputed = _computed_greeks_record()
    assert vendor.delta == Decimal("0.51")
    assert recomputed.delta == internal.delta != vendor.delta
    assert internal != vendor


@P2_QUANT_05
def test_iv_record_validates_band_and_solution() -> None:
    tte = 3.0 / 365.0
    discount = math.exp(-0.04 * tte)
    price = price_european(
        "put",
        forward=6000.0,
        strike=6050.0,
        discount_factor=discount,
        tte_years=tte,
        volatility=0.2345,
    ).price
    solved = solve_iv_european(
        "put",
        market_price=price,
        forward=6000.0,
        strike=6050.0,
        discount_factor=discount,
        tte_years=tte,
    )
    assert solved.status == "ok"
    record = ImpliedVolatilityRecord(
        **_provenance_fields(
            record_id="iv:spxw-6050p-20261211",
            volatility_input=None,
            option_right="put",
            strike="6050",
            discount_factor=exact_from_float(discount),
            time_to_expiry_years=exact_from_float(tte),
            market_price=exact_from_float(price),
            band_lower=exact_from_float(discount * 50.0),
            band_upper=exact_from_float(discount * 6050.0),
            implied_volatility=exact_from_float(solved.implied_volatility),
            solver="brent-bracketed",
            solver_tolerance="1e-12",
            solver_iterations=solved.solver_iterations,
        )
    )
    assert record.solver == "brent-bracketed"
    with pytest.raises(ValidationError):
        ImpliedVolatilityRecord(
            **_provenance_fields(
                record_id="iv:bad-band",
                volatility_input=None,
                market_price="1.0",
                band_lower="10.0",
                band_upper="20.0",
                implied_volatility="0.2",
                solver="brent-bracketed",
                solver_tolerance="1e-12",
                solver_iterations=5,
            )
        )
    with pytest.raises(ValidationError):
        ImpliedVolatilityRecord(
            **_provenance_fields(
                record_id="iv:bad-vol-input",
                market_price="15.0",
                band_lower="10.0",
                band_upper="20.0",
                implied_volatility="0.2",
                solver="brent-bracketed",
                solver_tolerance="1e-12",
                solver_iterations=5,
            )
        )


@P2_QUANT_05
def test_exact_from_float_rejects_non_finite_and_bool() -> None:
    assert exact_from_float(0.1) == Decimal("0.1")
    for value in (math.inf, -math.inf, math.nan, True):
        with pytest.raises(ValueError):
            exact_from_float(value)


@P2_QUANT_05
def test_quant_records_registered_in_schema() -> None:
    schema_text = SCHEMA_PATH.read_text(encoding="utf-8")
    for model in QUANT_MODELS:
        assert f'"$defs/{model.__name__}"' in schema_text or (
            f'"{model.__name__}"' in schema_text
        )


@P2_QUANT_05
def test_repeated_computation_is_bit_identical() -> None:
    first = _computed_greeks_record().model_dump_json()
    second = _computed_greeks_record().model_dump_json()
    assert first == second
    common = {
        "spot": 100.0,
        "strike": 105.0,
        "rate": 0.05,
        "tte_years": 0.5,
        "volatility": 0.25,
        "steps": 200,
    }
    assert (
        crr_price("put", style="american", **common).price
        == crr_price("put", style="american", **common).price
    )
    solved_a = solve_iv_european(
        "call",
        market_price=7.965567455405804,
        forward=100.0,
        strike=100.0,
        discount_factor=1.0,
        tte_years=1.0,
    )
    solved_b = solve_iv_european(
        "call",
        market_price=7.965567455405804,
        forward=100.0,
        strike=100.0,
        discount_factor=1.0,
        tte_years=1.0,
    )
    assert solved_a.implied_volatility == solved_b.implied_volatility
    assert solved_a.solver_iterations == solved_b.solver_iterations


@P2_QUANT_06
@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"forward": math.nan}, "invalid-input"),
        ({"forward": math.inf}, "invalid-input"),
        ({"forward": -1.0}, "invalid-input"),
        ({"strike": 0.0}, "invalid-input"),
        ({"discount_factor": 0.0}, "invalid-input"),
        ({"discount_factor": 1.5}, "invalid-input"),
        ({"tte_years": 0.0}, "non-positive-time-to-expiry"),
        ({"tte_years": -0.5}, "non-positive-time-to-expiry"),
        ({"volatility": 0.0}, "invalid-input"),
        ({"volatility": math.nan}, "invalid-input"),
        ({"option_right": "straddle"}, "invalid-input"),
        ({"forward": True}, "invalid-input"),
    ],
)
def test_european_fail_closed_rejections(
    overrides: dict[str, object], reason: str
) -> None:
    inputs = {
        "forward": 100.0,
        "strike": 100.0,
        "discount_factor": 1.0,
        "tte_years": 1.0,
        "volatility": 0.2,
    }
    inputs.update(overrides)
    option_right = str(inputs.pop("option_right", "call"))
    priced = price_european(option_right, **inputs)
    assert priced.status == "rejected"
    assert priced.rejection.reason == reason
    with_greeks = greeks_european(option_right, rate=0.05, **inputs)
    assert with_greeks.status == "rejected"
    assert with_greeks.rejection.reason == reason
    assert with_greeks.greeks is None


@P2_QUANT_06
@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"spot": math.nan}, "invalid-input"),
        ({"spot": 0.0}, "invalid-input"),
        ({"strike": -1.0}, "invalid-input"),
        ({"volatility": math.inf}, "invalid-input"),
        ({"tte_years": 0.0}, "non-positive-time-to-expiry"),
        ({"tte_years": -1.0}, "non-positive-time-to-expiry"),
        ({"steps": 0}, "invalid-input"),
        ({"steps": 100_001}, "invalid-input"),
        ({"steps": 10.5}, "invalid-input"),
        ({"continuous_yield": -0.01}, "invalid-input"),
        ({"dividend_times_years": (0.2,), "dividend_amounts": ()}, "invalid-input"),
        (
            {"dividend_times_years": (0.3, 0.2), "dividend_amounts": (1.0, 1.0)},
            "invalid-input",
        ),
        (
            {"dividend_times_years": (0.75,), "dividend_amounts": (1.0,)},
            "invalid-input",
        ),
        ({"style": "bermudan"}, "invalid-input"),
    ],
)
def test_crr_fail_closed_rejections(overrides: dict[str, object], reason: str) -> None:
    inputs = {
        "style": "american",
        "spot": 100.0,
        "strike": 100.0,
        "rate": 0.05,
        "tte_years": 0.5,
        "volatility": 0.2,
        "steps": 100,
    }
    inputs.update(overrides)
    outcome = crr_price("call", **inputs)
    assert outcome.status == "rejected"
    assert outcome.rejection.reason == reason


@P2_QUANT_06
def test_extreme_inputs_fail_closed_without_raising() -> None:
    extreme = {
        "forward": 1e-300,
        "strike": 100.0,
        "discount_factor": 1.0,
        "tte_years": 5e-324,
        "volatility": 1e-200,
    }
    priced = price_european("call", **extreme)
    assert priced.status == "rejected"
    assert priced.rejection.reason == "invalid-input"
    with_greeks = greeks_european("call", rate=0.05, **extreme)
    assert with_greeks.status == "rejected"
    assert with_greeks.rejection.reason == "invalid-input"
    lattice = crr_price(
        "call",
        style="american",
        spot=100.0,
        strike=100.0,
        rate=0.05,
        tte_years=1.0,
        volatility=1e300,
        steps=10,
    )
    assert lattice.status == "rejected"
    assert lattice.rejection.reason == "invalid-input"


@P2_QUANT_06
@pytest.mark.parametrize(("strike", "hours"), [(4075.0, 1.0), (3075.0, 3.0)])
def test_deep_otm_spx_puts_do_not_raise(strike: float, hours: float) -> None:
    tte = hours / 24.0 / 365.0
    rate = 0.04
    discount = math.exp(-rate * tte)
    priced = price_european(
        "put",
        forward=5000.0,
        strike=strike,
        discount_factor=discount,
        tte_years=tte,
        volatility=0.5,
    )
    assert priced.status == "ok"
    assert priced.price == 0.0
    with_greeks = greeks_european(
        "put",
        forward=5000.0,
        strike=strike,
        discount_factor=discount,
        rate=rate,
        tte_years=tte,
        volatility=0.5,
    )
    assert with_greeks.status == "ok"
    assert with_greeks.price == 0.0
    assert with_greeks.greeks.rho == 0.0
    for market_price in (0.0, 1e-12, 0.01, 1.0):
        solved = solve_iv_european(
            "put",
            market_price=market_price,
            forward=5000.0,
            strike=strike,
            discount_factor=discount,
            tte_years=tte,
        )
        assert solved.status in ("ok", "rejected")
        if solved.status == "rejected":
            assert solved.rejection.reason in (
                "no-solution",
                "arbitrage-bound-violation",
            )


@P2_QUANT_06
def test_price_rounding_clamps_only_sub_tolerance_artifacts() -> None:
    from ceres_quant.black76 import _accept_price
    from ceres_quant.models import PRICE_ROUNDING_TOLERANCE, clamp_price_artifact

    assert PRICE_ROUNDING_TOLERANCE == 1e-12
    assert clamp_price_artifact(-2.1e-320) == 0.0
    assert clamp_price_artifact(-1e-15) == 0.0
    assert clamp_price_artifact(-1e-6) == -1e-6
    assert _accept_price(-2.1e-320) == 0.0
    rejected = _accept_price(-1e-6)
    assert rejected.reason == "invalid-input"


@P2_QUANT_04
@pytest.mark.parametrize(
    "market_price",
    (1e-212, 1e-200, 1e-180, 1e-300, 1e-320, 4.151530614711552e-186),
)
def test_near_zero_iv_residual_does_not_raise(market_price: float) -> None:
    solved = solve_iv_european(
        "call",
        market_price=market_price,
        forward=100.0,
        strike=10000.0,
        discount_factor=math.exp(-0.01 * 10.0),
        tte_years=10.0,
    )
    assert solved.status == "rejected"
    assert solved.rejection.reason == "no-solution"


@P2_QUANT_04
def test_brent_zero_denominator_does_not_raise() -> None:
    from ceres_quant.implied_vol import _brent_root

    def flat_then_rise(point: float) -> float:
        if point < 0.5:
            return -1e-320
        return 1.0

    root = _brent_root(flat_then_rise, 0.0, 1.0, 1e-12, 50)
    assert root is not None


@P2_QUANT_04
def test_american_iv_rejects_bad_dividends_without_raising() -> None:
    mismatched = solve_iv_american(
        "call",
        market_price=5.0,
        spot=100.0,
        strike=100.0,
        rate=0.05,
        tte_years=1.0,
        dividend_times_years=(0.5,),
        dividend_amounts=(1.0, 2.0),
    )
    assert mismatched.status == "rejected"
    assert mismatched.rejection.reason == "invalid-input"
    non_numeric = solve_iv_american(
        "call",
        market_price=5.0,
        spot=100.0,
        strike=100.0,
        rate=0.05,
        tte_years=1.0,
        dividend_times_years=("soon",),
        dividend_amounts=(1.0,),
    )
    assert non_numeric.status == "rejected"
    assert non_numeric.rejection.reason == "invalid-input"
    past_expiry = solve_iv_american(
        "call",
        market_price=5.0,
        spot=100.0,
        strike=100.0,
        rate=0.05,
        tte_years=1.0,
        dividend_times_years=(1.5,),
        dividend_amounts=(1.0,),
    )
    assert past_expiry.status == "rejected"
    assert past_expiry.rejection.reason == "invalid-input"


@P2_QUANT_04
@pytest.mark.parametrize("max_iterations", (True, 1.5, 0, -1))
def test_max_iterations_must_be_a_positive_int(max_iterations: object) -> None:
    european = solve_iv_european(
        "call",
        market_price=8.0,
        forward=100.0,
        strike=100.0,
        discount_factor=1.0,
        tte_years=1.0,
        max_iterations=max_iterations,
    )
    assert european.status == "rejected"
    assert european.rejection.reason == "invalid-input"
    american = solve_iv_american(
        "call",
        market_price=8.0,
        spot=100.0,
        strike=100.0,
        rate=0.05,
        tte_years=1.0,
        max_iterations=max_iterations,
    )
    assert american.status == "rejected"
    assert american.rejection.reason == "invalid-input"


@P2_QUANT_04
@pytest.mark.parametrize("market_price", (0.5, 5.0, 10.0, 15.0, 19.0, 19.9))
def test_american_put_below_intrinsic_is_arbitrage(market_price: float) -> None:
    solved = solve_iv_american(
        "put",
        market_price=market_price,
        spot=100.0,
        strike=120.0,
        rate=0.05,
        tte_years=1.0,
        steps=100,
    )
    assert solved.status == "rejected"
    assert solved.rejection.reason == "arbitrage-bound-violation"


@P2_QUANT_04
@pytest.mark.parametrize("steps", (0, -1, 100_001, True, 1.5))
def test_american_iv_rejects_bad_steps(steps: object) -> None:
    solved = solve_iv_american(
        "call",
        market_price=8.0,
        spot=100.0,
        strike=100.0,
        rate=0.05,
        tte_years=1.0,
        steps=steps,
    )
    assert solved.status == "rejected"
    assert solved.rejection.reason == "invalid-input"


@P2_QUANT_06
def test_greeks_reject_inconsistent_discount_and_negative_rates() -> None:
    mismatched = greeks_european(
        "call",
        forward=100.0,
        strike=100.0,
        discount_factor=1.0,
        rate=0.05,
        tte_years=1.0,
        volatility=0.2,
    )
    assert mismatched.status == "rejected"
    assert mismatched.rejection.reason == "invalid-input"
    assert "discount_factor" in mismatched.rejection.detail
    consistent = greeks_european(
        "call",
        forward=100.0,
        strike=100.0,
        discount_factor=math.exp(-0.05),
        rate=0.05,
        tte_years=1.0,
        volatility=0.2,
    )
    assert consistent.status == "ok"
    negative_greeks = greeks_european(
        "call",
        forward=100.0,
        strike=100.0,
        discount_factor=1.0,
        rate=-0.01,
        tte_years=1.0,
        volatility=0.2,
    )
    assert negative_greeks.status == "rejected"
    assert "cannot be negative" in negative_greeks.rejection.detail
    lattice = crr_price(
        "call",
        style="american",
        spot=100.0,
        strike=100.0,
        rate=-0.01,
        tte_years=1.0,
        volatility=0.2,
        steps=50,
    )
    assert lattice.status == "rejected"
    assert "cannot be negative" in lattice.rejection.detail
    american = solve_iv_american(
        "call",
        market_price=5.0,
        spot=100.0,
        strike=100.0,
        rate=-0.01,
        tte_years=1.0,
    )
    assert american.status == "rejected"
    assert "cannot be negative" in american.rejection.detail
    european = solve_iv_european(
        "call",
        market_price=5.0,
        forward=100.0,
        strike=100.0,
        discount_factor=1.01,
        tte_years=1.0,
    )
    assert european.status == "rejected"
    assert european.rejection.reason == "invalid-input"
    with pytest.raises(ValidationError):
        GreeksRecord(
            **_provenance_fields(
                rate="-0.01",
                price="1",
                delta="0.5",
                gamma="0.01",
                theta="-1",
                vega="1",
                rho="-0.01",
            )
        )


@P2_QUANT_06
def test_authority_scan_covers_ceres_quant() -> None:
    spec = importlib.util.spec_from_file_location(
        "ceres_p1_auth_tests",
        Path(__file__).resolve().parent / "test_p1_auth.py",
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    scanned_names = tuple(path.name for path in module.SCANNED_SOURCE_DIRS)
    assert "ceres_quant" in scanned_names
    module.scan_source_tree(SOURCE_ROOT / "ceres_quant")


@P2_QUANT_06
def test_ceres_quant_imports_are_stdlib_math_and_contracts_only() -> None:
    allowed = {
        "__future__",
        "math",
        "decimal",
        "typing",
        "collections",
        "pydantic",
        "ceres_contracts",
    }
    for path in sorted((SOURCE_ROOT / "ceres_quant").rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] in allowed, (
                        f"{path.name}: {alias.name}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                assert node.module.split(".")[0] in allowed, (
                    f"{path.name}: {node.module}"
                )


@P2_QUANT_04
def test_american_iv_solves_root_above_invalid_low_vol_lattice() -> None:
    spot = 100.0
    strike = 100.0 * math.exp(0.05)
    rate = 0.05
    volatility = 0.004
    priced = crr_price(
        "call",
        style="american",
        spot=spot,
        strike=strike,
        rate=rate,
        tte_years=1.0,
        volatility=volatility,
        steps=200,
    )
    assert priced.status == "ok"
    solved = solve_iv_american(
        "call",
        market_price=priced.price,
        spot=spot,
        strike=strike,
        rate=rate,
        tte_years=1.0,
        steps=200,
    )
    assert solved.status == "ok"
    assert solved.implied_volatility is not None
    assert abs(solved.implied_volatility - volatility) < 1e-4


@P2_QUANT_01
def test_extreme_forward_strike_ratio_is_typed_rejection() -> None:
    priced = price_european(
        "call",
        forward=1e-300,
        strike=1e300,
        discount_factor=1.0,
        tte_years=1.0,
        volatility=0.2,
    )
    assert priced.status == "rejected"
    assert priced.rejection.reason == "invalid-input"
    assert "extreme" in priced.rejection.detail
    greeks = greeks_european(
        "call",
        forward=1e-300,
        strike=1e300,
        discount_factor=1.0,
        rate=0.0,
        tte_years=1.0,
        volatility=0.2,
    )
    assert greeks.status == "rejected"
    assert greeks.rejection.reason == "invalid-input"
    assert "extreme" in greeks.rejection.detail


@P2_QUANT_02
def test_discount_consistency_uses_true_relative_tolerance() -> None:
    from ceres_quant.models import discount_factor_consistent

    assert discount_factor_consistent(1e-9, 20.0, 1.0) is False
    rejected = greeks_european(
        "call",
        forward=100.0,
        strike=100.0,
        discount_factor=1e-9,
        rate=20.0,
        tte_years=1.0,
        volatility=0.2,
    )
    assert rejected.status == "rejected"
    assert rejected.rejection.reason == "invalid-input"
    assert "discount_factor" in rejected.rejection.detail

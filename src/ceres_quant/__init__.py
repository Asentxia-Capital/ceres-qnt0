"""CERES deterministic options pricing, Greeks, and implied volatility engine.

Pure offline math: standard-library ``math`` only, no network, no provider or
order surfaces. European index options (SPX/SPXW) use Black-76 with an
explicit forward, discount factor, volatility, and Act/365F
time-to-expiration convention. American-style ETF/equity options (SPY/QQQ)
use a Cox-Ross-Rubinstein lattice with explicit continuous-yield and
discrete-escrowed dividend handling. Implied volatility uses a bounded,
bracketed Brent solver with typed rejection reasons.
"""

from .binomial import MAX_CRR_STEPS, crr_price
from .black76 import greeks_european, price_european
from .implied_vol import (
    DEFAULT_AMERICAN_STEPS,
    DEFAULT_MAX_ITERATIONS,
    DEFAULT_VOL_LOWER,
    DEFAULT_VOL_UPPER,
    DEFAULT_XTOL,
    solve_iv_american,
    solve_iv_european,
)
from .models import (
    DAY_COUNT_ACT_365F,
    INTERNAL_SOURCE,
    NS_PER_YEAR_ACT_365F,
    QUANT_MODEL_VERSION,
    QUANT_MODELS,
    TTE_RULE,
    UTC_TIMEZONE,
    DividendAssumption,
    Greeks,
    GreeksOutcome,
    GreeksRecord,
    ImpliedVolatilityOutcome,
    ImpliedVolatilityRecord,
    PriceOutcome,
    PricingRejection,
    QuantProvenance,
    exact_from_float,
    years_between_utc_ns,
)

__all__ = [
    "DAY_COUNT_ACT_365F",
    "DEFAULT_AMERICAN_STEPS",
    "DEFAULT_MAX_ITERATIONS",
    "DEFAULT_VOL_LOWER",
    "DEFAULT_VOL_UPPER",
    "DEFAULT_XTOL",
    "INTERNAL_SOURCE",
    "MAX_CRR_STEPS",
    "NS_PER_YEAR_ACT_365F",
    "QUANT_MODELS",
    "QUANT_MODEL_VERSION",
    "TTE_RULE",
    "UTC_TIMEZONE",
    "DividendAssumption",
    "Greeks",
    "GreeksOutcome",
    "GreeksRecord",
    "ImpliedVolatilityOutcome",
    "ImpliedVolatilityRecord",
    "PriceOutcome",
    "PricingRejection",
    "QuantProvenance",
    "crr_price",
    "exact_from_float",
    "greeks_european",
    "price_european",
    "solve_iv_american",
    "solve_iv_european",
    "years_between_utc_ns",
]

"""Advisory plans for the joined daily movers. Nothing here is sized.

A plan is a suggestion the owner can read. It carries no contract count.
Premium, implied volatility, and delta are copied from ``ceres_quant``.
The American lattice supplies the premium and the implied volatility. The
European Greek function supplies delta at that volatility, because the
lattice call returns a price and not a Greek. A failed solve omits the plan.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import math
from collections.abc import Sequence
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext
from pathlib import Path
from typing import Literal

from pydantic import Field, model_validator

from ceres_contracts.contracts import CeresBaseModel, NanosecondTimestamp
from ceres_features.catalog import FeatureSpec
from ceres_features.price_structure import wilder_atr
from ceres_feed_thetadata.models import EodBar, LoaderError
from ceres_quant import (
    DEFAULT_AMERICAN_STEPS,
    QUANT_MODEL_VERSION,
    crr_price,
    exact_from_float,
    greeks_european,
    solve_iv_american,
    years_between_utc_ns,
)
from ceres_registry import (
    CalendarCoverageError,
    Registry,
    RegistryError,
    UnverifiedFactError,
)
from ceres_replay.models import canonical_payload_bytes

from .availability import effective_available_utc
from .config import RankingConfig, load_ranking_config, ranking_config_sha256
from .flow import RankedTicker, join_price_and_flow
from .intake import intake_record
from .models import (
    MOVERS_UNIVERSE,
    AdvisoryPlan,
    OptionContract,
    RankingError,
    SessionBar,
)

PlanDirection = Literal["up", "down"]
_LEVEL = Decimal("0.00000001")
_LIQUIDITY_NOTE = (
    "Liquidity uses end-of-day volume only. No bid or ask is on the bar, "
    "so this is not a quote check."
)
_MANUAL_NOTE = "The owner enters every trade by hand."
_ACTIONABLE = frozenset({"confirmed", "price-only", "flow-only"})

PLAN_FEATURE_SPECS = (
    FeatureSpec(
        name="rank.advisory_plan",
        group="chain",
        definition=(
            "One unsized long call or long put for a directional joined row, "
            "or no plan."
        ),
        inputs=(
            "joined price and flow row",
            "available option end-of-day bars",
            "ceres_quant American premium and European delta",
            "registry session calendar",
        ),
        event_time_rule=(
            "Option bars whose availability is after as_of_utc do not qualify. "
            "The plan expires at the next registry session end."
        ),
        warm_up="The price ranker's own warm-up. A short trend stays intraday.",
        missing_data_behavior=(
            "Abstained, conflict, flat, red, unknown, or unsolved rows publish no plan."
        ),
        cadence="Once per completed RTH session.",
        version="feature:1",
        tests=("tests/test_m3_advisory_plans.py",),
        owner="CERES",
        rationale="The desk can read a contract without a size.",
        limitations=(
            "Volume is the only liquidity check. The plan is not sized "
            "and is not a forecast."
        ),
        expected_range="One plan or none. size_state is not-sized.",
    ),
)


class PlannedTicker(RankedTicker):
    """The joined row plus an optional advisory plan."""

    plan: AdvisoryPlan | None = None
    plan_reasons: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_plan_row(self) -> PlannedTicker:
        if self.plan_reasons != tuple(sorted(set(self.plan_reasons))):
            raise ValueError("plan reasons must be sorted and unique")
        if self.plan is None and not self.plan_reasons:
            raise ValueError("a missing plan publishes a reason")
        if self.plan is not None and self.plan_reasons:
            raise ValueError("a published plan has no refusal reason")
        if self.tradability != "abstain":
            if self.tradability != "degraded" or self.precedence_code != "DEGRADED":
                raise ValueError("a published plan row stays degraded")
            if "DELAYED_SOURCE" not in self.reason_codes:
                raise ValueError("a published plan row records DELAYED_SOURCE")
        elif self.plan is not None:
            raise ValueError("an abstention has no plan")
        return self


class AdvisorySnapshot(CeresBaseModel):
    """Frozen desk page. ``no_trade`` is true when every plan is absent."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    snapshot_id: str = Field(min_length=1)
    snapshot_sha256: str = Field(pattern=r"^[0-9a-f]{64}\z")
    inputs_sha256: str = Field(pattern=r"^[0-9a-f]{64}\z")
    price_snapshot_sha256: str = Field(pattern=r"^[0-9a-f]{64}\z")
    config_sha256: str = Field(pattern=r"^[0-9a-f]{64}\z")
    as_of_utc: NanosecondTimestamp
    correlation_id: str = Field(min_length=1)
    sentinel: Literal["GREEN", "AMBER", "RED", "UNKNOWN"]
    no_trade: bool
    rows: tuple[PlannedTicker, ...]

    @model_validator(mode="after")
    def validate_snapshot(self) -> AdvisorySnapshot:
        symbols = tuple(row.ticker for row in self.rows)
        if symbols != MOVERS_UNIVERSE:
            raise ValueError("the desk page lists QQQ and SPY once")
        published = any(row.plan is not None for row in self.rows)
        if self.no_trade is published:
            raise ValueError("no_trade is true only when every plan is absent")
        for row in self.rows:
            plan = row.plan
            if plan is None:
                continue
            if plan.expires_at_utc <= self.as_of_utc:
                raise ValueError("a published plan must expire after as_of_utc")
            if plan.quant_values.expiry_time_utc <= self.as_of_utc:
                raise ValueError("a published contract must expire after as_of_utc")
        return self


def build_advisory_plans(
    records: Sequence[object],
    *,
    option_bars: Sequence[object] = (),
    registry: Registry,
    as_of_utc: int,
    correlation_id: str,
    rate: Decimal | None = None,
    flow_alerts: object | None = None,
    flow_admitted: bool = False,
    flow_availability_delay_ns: int | None = None,
    sentinel: str = "GREEN",
    config: RankingConfig | None = None,
    governance_dir: Path | None = None,
) -> AdvisorySnapshot:
    """Join price and flow, then attach an unsized plan where one qualifies."""
    ranking = config or load_ranking_config()
    if ranking.allow_spreads is not False:
        raise RankingError("spreads-refused")
    if rate is not None and (type(rate) is not Decimal or not rate.is_finite()):
        raise RankingError("quant-rate-rejected")
    if rate is not None and rate < 0:
        raise RankingError("quant-rate-rejected")
    joined = join_price_and_flow(
        records,
        registry=registry,
        as_of_utc=as_of_utc,
        correlation_id=correlation_id,
        flow_alerts=flow_alerts,
        flow_admitted=flow_admitted,
        flow_availability_delay_ns=flow_availability_delay_ns,
        sentinel=sentinel,
        config=ranking,
        governance_dir=governance_dir,
    )
    history = _histories(records, registry, as_of_utc, governance_dir)
    bars = _option_bars(option_bars)
    planned = [
        _plan_row(
            row,
            ranking=ranking,
            history=history.get(row.ticker, ()),
            bars=bars,
            registry=registry,
            as_of_utc=as_of_utc,
            rate=rate,
            sentinel=sentinel,
            governance_dir=governance_dir,
        )
        for row in joined.rows
    ]
    rows = tuple(sorted(planned, key=lambda item: item.ticker))
    inputs = _inputs_sha256(
        ranking=ranking,
        rate=rate,
        bars=bars,
        join_inputs=joined.inputs_sha256,
    )
    draft = {
        "schema_version": "1.0.0",
        "inputs_sha256": inputs,
        "price_snapshot_sha256": joined.price_snapshot_sha256,
        "config_sha256": ranking_config_sha256(ranking),
        "as_of_utc": as_of_utc,
        "correlation_id": correlation_id,
        "sentinel": sentinel,
        "no_trade": all(row.plan is None for row in rows),
        "rows": [row.model_dump(mode="json") for row in rows],
    }
    digest = hashlib.sha256(canonical_payload_bytes(draft)).hexdigest()
    draft["snapshot_sha256"] = digest
    draft["snapshot_id"] = f"advisory:{digest}"
    return AdvisorySnapshot.model_validate(draft)


def _inputs_sha256(
    *,
    ranking: RankingConfig,
    rate: Decimal | None,
    bars: tuple[EodBar, ...],
    join_inputs: str,
) -> str:
    payload = {
        "join_inputs_sha256": join_inputs,
        "option_bars": [bar.canonical_body() for bar in bars],
        "plan_config_sha256": ranking_config_sha256(ranking),
        "quant": {
            "delta_model": "black76-european",
            "dividend_model": "none",
            "formula_version": QUANT_MODEL_VERSION,
            "iv_model": "crr-american",
            "premium_model": "crr-american",
            "rate": None if rate is None else format(rate, "f"),
            "steps": DEFAULT_AMERICAN_STEPS,
        },
    }
    return hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()


def _option_bars(option_bars: Sequence[object]) -> tuple[EodBar, ...]:
    found: list[EodBar] = []
    for bar in option_bars:
        if not isinstance(bar, EodBar) or bar.asset != "option":
            raise RankingError("option-bars-malformed")
        found.append(bar)
    found.sort(key=lambda bar: bar.canonical_body())
    return tuple(found)


def _histories(
    records: Sequence[object],
    registry: Registry,
    as_of_utc: int,
    governance_dir: Path | None,
) -> dict[str, tuple[SessionBar, ...]]:
    grouped: dict[str, dict[dt.date, SessionBar]] = {
        symbol: {} for symbol in MOVERS_UNIVERSE
    }
    for record in records:
        intake = intake_record(record)
        bar = intake.bar
        if bar is None or bar.canonical_symbol not in grouped:
            continue
        try:
            ready = effective_available_utc(
                registry,
                bar.canonical_symbol,
                bar.session_date,
                as_of_utc=as_of_utc,
                received_time_utc=bar.received_time_utc,
                caller_available_utc=bar.available_time_utc,
                governance_dir=governance_dir,
            )
        except (
            RankingError,
            RegistryError,
            UnverifiedFactError,
            CalendarCoverageError,
            LoaderError,
        ):
            continue
        if ready > as_of_utc:
            continue
        current = grouped[bar.canonical_symbol].get(bar.session_date)
        if current is None or bar.sequence_number >= current.sequence_number:
            grouped[bar.canonical_symbol][bar.session_date] = bar
    return {
        symbol: tuple(sorted(days.values(), key=lambda item: item.session_date))
        for symbol, days in grouped.items()
    }


def _plan_row(
    row: RankedTicker,
    *,
    ranking: RankingConfig,
    history: tuple[SessionBar, ...],
    bars: tuple[EodBar, ...],
    registry: Registry,
    as_of_utc: int,
    rate: Decimal | None,
    sentinel: str,
    governance_dir: Path | None,
) -> PlannedTicker:
    payload = row.model_dump(mode="json")
    reason = _refusal(row, sentinel)
    if reason is not None:
        payload["plan"] = None
        payload["plan_reasons"] = [reason]
        return PlannedTicker.model_validate(payload)
    direction: PlanDirection = "up" if _direction(row) == "up" else "down"
    if row.session_date is not None:
        history = tuple(bar for bar in history if bar.session_date <= row.session_date)
    session = _session_bar(history, row.session_date)
    horizon = _horizon(row, history, direction)
    levels = None if session is None else _levels(session, history, ranking, direction)
    if session is None or levels is None:
        payload["plan"] = None
        payload["plan_reasons"] = ["PLAN_LEVELS_UNAVAILABLE"]
        return PlannedTicker.model_validate(payload)
    found = _target_session(
        registry,
        row.ticker,
        session.session_date,
        as_of_utc,
        ranking.max_target_session_lag_days,
    )
    if isinstance(found, str):
        payload["plan"] = None
        payload["plan_reasons"] = [found]
        return PlannedTicker.model_validate(payload)
    trade_day, expires_at, lag = found
    if expires_at <= as_of_utc:
        payload["plan"] = None
        payload["plan_reasons"] = ["PLAN_EXPIRED"]
        return PlannedTicker.model_validate(payload)
    if rate is None:
        payload["plan"] = None
        payload["plan_reasons"] = ["PLAN_QUANT_INPUT_MISSING"]
        return PlannedTicker.model_validate(payload)
    window = ranking.swing_dte if horizon == "swing" else ranking.intraday_dte
    chosen, quant_failed = _select_contract(
        bars,
        ticker=row.ticker,
        right="call" if direction == "up" else "put",
        session_date=session.session_date,
        trade_day=trade_day,
        dte_window=window,
        min_volume=ranking.min_option_volume,
        delta_band=ranking.delta_band,
        registry=registry,
        as_of_utc=as_of_utc,
        rate=rate,
        spot=session.close,
        valuation=session.event_time_utc,
        governance_dir=governance_dir,
    )
    if chosen is None:
        payload["plan"] = None
        payload["plan_reasons"] = [
            "PLAN_QUANT_FAILED" if quant_failed else "PLAN_NO_CONTRACT"
        ]
        return PlannedTicker.model_validate(payload)
    contract, quant, dte = chosen
    low, high, stop, targets = levels
    payload["plan"] = {
        "schema_version": "1.0.0",
        "horizon": horizon,
        "right": "call" if direction == "up" else "put",
        "contract": {
            "schema_version": "1.0.0",
            "root": contract.root,
            "expiry": contract.expiry.isoformat(),
            "strike": format(contract.strike, "f"),
        },
        "dte": dte,
        "entry_band_underlying": {
            "schema_version": "1.0.0",
            "low": format(low, "f"),
            "high": format(high, "f"),
        },
        "stop_underlying": format(stop, "f"),
        "target_ladder_underlying": [format(target, "f") for target in targets],
        "premium_stop_pct": format(ranking.premium_stop_pct, "f"),
        "quant_values": quant,
        "liquidity_note": _LIQUIDITY_NOTE,
        "size_state": "not-sized",
        "target_session": trade_day.isoformat(),
        "session_lag_trading_days": lag,
        "max_target_session_lag_days": ranking.max_target_session_lag_days,
        "expires_at_utc": expires_at,
        "actionability": "suggestion-owner-manual",
        "manual_execution_note": _MANUAL_NOTE,
    }
    payload["plan_reasons"] = []
    return PlannedTicker.model_validate(payload)


def _refusal(row: RankedTicker, sentinel: str) -> str | None:
    red = sentinel in {"RED", "UNKNOWN"}
    if red or row.precedence_code == "SENTINEL_RED_OR_UNKNOWN":
        return "PLAN_SENTINEL"
    if row.tradability == "abstain":
        return "PLAN_ABSTAINED"
    if row.agreement not in _ACTIONABLE:
        return "PLAN_AGREEMENT_REFUSED"
    if _direction(row) is None:
        return "PLAN_AGREEMENT_REFUSED"
    return None


def _direction(row: RankedTicker) -> PlanDirection | None:
    if row.agreement == "flow-only":
        if row.flow_direction in {"up", "down"}:
            return row.flow_direction
        return None
    if row.price_direction in {"up", "down"}:
        return row.price_direction
    return None


def _session_bar(
    history: tuple[SessionBar, ...], session_date: dt.date | None
) -> SessionBar | None:
    if session_date is None:
        return None
    for bar in history:
        if bar.session_date == session_date:
            return bar
    return None


def _span_trend(previous: SessionBar, bar: SessionBar) -> str:
    close_up = bar.close > previous.close
    close_down = bar.close < previous.close
    high_up = bar.high > previous.high
    high_down = bar.high < previous.high
    low_up = bar.low > previous.low
    low_down = bar.low < previous.low
    if (
        bar.close == previous.close
        and bar.high == previous.high
        and bar.low == previous.low
    ):
        return "unchanged"
    if close_up and high_up and low_up:
        return "up"
    if close_down and high_down and low_down:
        return "down"
    return "mixed"


def _horizon(
    row: RankedTicker, history: tuple[SessionBar, ...], direction: PlanDirection
) -> Literal["intraday", "swing"]:
    if row.agreement != "confirmed" or len(history) <= 20:
        return "intraday"
    trend_5 = _span_trend(history[-6], history[-1])
    trend_20 = _span_trend(history[-21], history[-1])
    if trend_5 == direction and trend_20 == direction:
        return "swing"
    return "intraday"


def _target_session(
    registry: Registry,
    symbol: str,
    session_date: dt.date,
    as_of_utc: int,
    max_lag: int,
) -> tuple[dt.date, int, int] | str:
    """Next open session whose RTH end is after ``as_of_utc``, or a reason.

    The lag counts open sessions after ``session_date`` through that session.
    A calendar or registry failure is ``PLAN_CALENDAR_UNAVAILABLE``. A lag
    above ``max_lag`` is ``PLAN_STALE_TARGET``.
    """
    day = session_date + dt.timedelta(days=1)
    lag = 0
    for _ in range(12):
        try:
            window = registry.rth_bounds_utc(symbol, day, as_of_utc)
        except (CalendarCoverageError, RegistryError, UnverifiedFactError):
            return "PLAN_CALENDAR_UNAVAILABLE"
        if window is not None:
            lag += 1
            if window[1] > as_of_utc:
                if lag > max_lag:
                    return "PLAN_STALE_TARGET"
                return day, window[1], lag
        day += dt.timedelta(days=1)
    return "PLAN_EXPIRED"


def _levels(
    session: SessionBar,
    history: tuple[SessionBar, ...],
    ranking: RankingConfig,
    direction: PlanDirection,
) -> tuple[Decimal, Decimal, Decimal, tuple[Decimal, Decimal]] | None:
    ranges: list[Decimal] = []
    previous: SessionBar | None = None
    for bar in history:
        if previous is not None:
            ranges.append(
                max(
                    bar.high - bar.low,
                    abs(bar.high - previous.close),
                    abs(bar.low - previous.close),
                )
            )
        previous = bar
        if bar.session_date == session.session_date:
            break
    atrs = wilder_atr(ranges, ranking.atr_period)
    if not atrs or atrs[-1] <= 0:
        return None
    atr = atrs[-1]
    low = session.low.quantize(_LEVEL)
    high = session.high.quantize(_LEVEL)
    with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
        if direction == "up":
            stop = low - ranking.stop_atr_mult * atr
            targets = tuple(high + mult * atr for mult in ranking.target_atr_mults)
        else:
            stop = high + ranking.stop_atr_mult * atr
            targets = tuple(low - mult * atr for mult in ranking.target_atr_mults)
    stop = stop.quantize(_LEVEL)
    ladder = tuple(target.quantize(_LEVEL) for target in targets)
    first, second = ladder
    if direction == "up":
        ordered = stop < low <= high < first < second
    else:
        ordered = stop > high >= low > first > second
    if not ordered or stop <= 0 or any(target <= 0 for target in ladder):
        return None
    return low, high, stop, ladder


def _select_contract(
    bars: tuple[EodBar, ...],
    *,
    ticker: str,
    right: Literal["call", "put"],
    session_date: dt.date,
    trade_day: dt.date,
    dte_window: tuple[int, int],
    min_volume: int,
    delta_band: tuple[Decimal, Decimal],
    registry: Registry,
    as_of_utc: int,
    rate: Decimal,
    spot: Decimal,
    valuation: int,
    governance_dir: Path | None,
) -> tuple[tuple[OptionContract, dict[str, object], int] | None, bool]:
    latest: dict[tuple[str, dt.date, str], EodBar] = {}
    for bar in bars:
        if bar.canonical_symbol != ticker or bar.right != right:
            continue
        if (
            bar.expiration is None
            or bar.strike is None
            or bar.session_date != session_date
        ):
            continue
        if not _bar_ready(bar, registry, as_of_utc, governance_dir):
            continue
        key = (bar.right, bar.expiration, format(bar.strike, "f"))
        held = latest.get(key)
        if held is None or (bar.session_date, bar.sequence_number) >= (
            held.session_date,
            held.sequence_number,
        ):
            latest[key] = bar
    low, high = delta_band
    midpoint = (low + high) / 2
    ranked: list[
        tuple[tuple[Decimal, int, int, Decimal], OptionContract, dict[str, object], int]
    ] = []
    saw_quant_failure = False
    for bar in latest.values():
        assert bar.expiration is not None and bar.strike is not None
        dte = (bar.expiration - trade_day).days
        if dte < dte_window[0] or dte > dte_window[1] or bar.volume < min_volume:
            continue
        clock = _expiry_clock(registry, ticker, bar.expiration, as_of_utc)
        if clock is None or clock <= valuation or clock <= as_of_utc:
            continue
        solved = _quote(
            right=right,
            spot=spot,
            strike=bar.strike,
            rate=rate,
            market=bar.close,
            valuation=valuation,
            expiry_clock=clock,
        )
        if solved is None:
            saw_quant_failure = True
            continue
        premium, volatility, delta, iterations = solved
        absolute = abs(delta)
        if absolute < low or absolute > high:
            continue
        contract = OptionContract(root=ticker, expiry=bar.expiration, strike=bar.strike)
        quant = {
            "schema_version": "1.0.0",
            "formula_version": QUANT_MODEL_VERSION,
            "source": "ceres-quant",
            "premium_model": "crr-american",
            "iv_model": "crr-american",
            "delta_model": "black76-european",
            "style": "american",
            "steps": DEFAULT_AMERICAN_STEPS,
            "rate": format(rate, "f"),
            "spot": format(spot, "f"),
            "strike": format(bar.strike, "f"),
            "implied_volatility": format(volatility, "f"),
            "premium": format(premium, "f"),
            "delta": format(delta, "f"),
            "solver": "brent-bracketed",
            "solver_iterations": iterations,
            "dividend_model": "none",
            "valuation_time_utc": valuation,
            "expiry_time_utc": clock,
        }
        ranked.append(
            (
                (abs(absolute - midpoint), -bar.volume, dte, bar.strike),
                contract,
                quant,
                dte,
            )
        )
    if not ranked:
        return None, saw_quant_failure
    ranked.sort(key=lambda item: item[0])
    _key, contract, quant, dte = ranked[0]
    return (contract, quant, dte), False


def _bar_ready(
    bar: EodBar,
    registry: Registry,
    as_of_utc: int,
    governance_dir: Path | None,
) -> bool:
    try:
        ready = effective_available_utc(
            registry,
            bar.canonical_symbol,
            bar.session_date,
            as_of_utc=as_of_utc,
            received_time_utc=bar.received_time_utc,
            caller_available_utc=bar.available_time_utc,
            governance_dir=governance_dir,
        )
    except (
        RankingError,
        RegistryError,
        UnverifiedFactError,
        CalendarCoverageError,
        LoaderError,
    ):
        return False
    return ready <= as_of_utc


def _expiry_clock(
    registry: Registry, symbol: str, expiration: dt.date, as_of_utc: int
) -> int | None:
    try:
        window = registry.rth_bounds_utc(symbol, expiration, as_of_utc)
    except (CalendarCoverageError, RegistryError, UnverifiedFactError):
        return None
    if window is None:
        return None
    return window[1]


def _quote(
    *,
    right: Literal["call", "put"],
    spot: Decimal,
    strike: Decimal,
    rate: Decimal,
    market: Decimal,
    valuation: int,
    expiry_clock: int,
) -> tuple[Decimal, Decimal, Decimal, int] | None:
    """Copy premium, IV, and delta from quant. Return None when quant refuses."""
    tte = years_between_utc_ns(valuation, expiry_clock)
    if tte <= 0.0:
        return None
    rate_float = float(rate)
    spot_float = float(spot)
    strike_float = float(strike)
    market_float = float(market)
    if not all(math.isfinite(item) for item in (rate_float, spot_float, strike_float)):
        return None
    solved = solve_iv_american(
        right,
        market_price=market_float,
        spot=spot_float,
        strike=strike_float,
        rate=rate_float,
        tte_years=tte,
        steps=DEFAULT_AMERICAN_STEPS,
    )
    if (
        solved.status != "ok"
        or solved.implied_volatility is None
        or solved.solver_iterations is None
    ):
        return None
    priced = crr_price(
        right,
        style="american",
        spot=spot_float,
        strike=strike_float,
        rate=rate_float,
        tte_years=tte,
        volatility=solved.implied_volatility,
        steps=DEFAULT_AMERICAN_STEPS,
    )
    if priced.status != "ok" or priced.price is None:
        return None
    discount = math.exp(-rate_float * tte)
    forward = spot_float * math.exp(rate_float * tte)
    greeks = greeks_european(
        right,
        forward=forward,
        strike=strike_float,
        discount_factor=discount,
        rate=rate_float,
        tte_years=tte,
        volatility=solved.implied_volatility,
    )
    if greeks.status != "ok" or greeks.greeks is None:
        return None
    try:
        premium = exact_from_float(priced.price)
        volatility = exact_from_float(solved.implied_volatility)
        delta = exact_from_float(greeks.greeks.delta)
    except ValueError:
        return None
    return premium, volatility, delta, solved.solver_iterations

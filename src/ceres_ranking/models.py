"""Immutable daily-movers price snapshot. Flow join lives in ``flow.py``."""

from __future__ import annotations

import datetime as dt
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import Field, model_validator

from ceres_contracts.contracts import (
    CeresBaseModel,
    ExactDecimal,
    NanosecondTimestamp,
)
from ceres_features.catalog import FeatureSpec

TrendState = Literal["up", "down", "mixed", "unchanged"]
Tradability = Literal["active", "degraded", "abstain"]


class RankingError(ValueError):
    """The ranking request itself is unusable."""


MOVERS_UNIVERSE = ("QQQ", "SPY")

MOVER_FEATURE_SPECS = (
    FeatureSpec(
        name="rank.session_return",
        group="price",
        definition="Session close divided by the prior session close, minus one.",
        inputs=("completed RTH close", "prior completed RTH close"),
        event_time_rule="The current session is excluded from every baseline.",
        warm_up="One prior completed session. A missing prior publishes nothing.",
        missing_data_behavior="Missing closes abstain. They are not replaced with 0.",
        cadence="Once per completed RTH session.",
        version="feature:1",
        tests=("tests/test_m1_daily_movers.py",),
        owner="CERES",
        rationale="Daily return is the ranking key.",
        limitations="This is a descriptive return, not a forecast or a trade plan.",
        expected_range=(
            "Finite exact decimal when both closes exist "
            "and the prior close is positive."
        ),
    ),
    FeatureSpec(
        name="rank.gap",
        group="price",
        definition="Session open divided by the prior session close, minus one.",
        inputs=("completed RTH open", "prior completed RTH close"),
        event_time_rule="Uses only the prior completed close.",
        warm_up="One prior completed session.",
        missing_data_behavior=(
            "A missing open or prior close abstains. Not coerced to 0."
        ),
        cadence="Once per completed RTH session.",
        version="feature:1",
        tests=("tests/test_m1_daily_movers.py",),
        owner="CERES",
        rationale="The overnight gap is reported beside the session return.",
        limitations="No claim is made that the gap will fill.",
        expected_range=(
            "Finite exact decimal when both prices exist "
            "and the prior close is positive."
        ),
    ),
    FeatureSpec(
        name="rank.move_vs_atr",
        group="price",
        definition=(
            "Current true range divided by Wilder ATR of the prior true ranges. "
            "The current range is not inside the ATR."
        ),
        inputs=("completed RTH OHLC", "prior completed RTH closes", "atr_period"),
        event_time_rule="ATR is known at the prior session close.",
        warm_up=(
            "atr_period prior true ranges, which need atr_period + 1 earlier sessions."
        ),
        missing_data_behavior="Short history or a zero ATR abstains. No zero fill.",
        cadence="Once per completed RTH session.",
        version="feature:1",
        tests=("tests/test_m1_daily_movers.py",),
        owner="CERES",
        rationale="Move size is scaled by recent range instead of raw points.",
        limitations="Wilder ATR is a smoother, not a forecast.",
        expected_range="Positive exact decimal when ATR is positive.",
    ),
    FeatureSpec(
        name="rank.relative_volume",
        group="price",
        definition="Session volume divided by the median of the prior RVOL window.",
        inputs=(
            "completed RTH volume",
            "prior session volumes",
            "rvol_median_sessions",
        ),
        event_time_rule="The current volume is excluded from the median.",
        warm_up="rvol_median_sessions prior sessions.",
        missing_data_behavior=(
            "A missing volume or a zero median abstains. Not coerced to 0."
        ),
        cadence="Once per completed RTH session.",
        version="feature:1",
        tests=("tests/test_m1_daily_movers.py",),
        owner="CERES",
        rationale="Relative volume compares the session with its own recent median.",
        limitations="The median is not a liquidity forecast.",
        expected_range="Nonnegative exact decimal when the median is positive.",
    ),
    FeatureSpec(
        name="rank.trend_state",
        group="state",
        definition=(
            "up when close, high, and low are all above the prior session; "
            "down when all three are below; unchanged when close, high, and low match; "
            "otherwise mixed."
        ),
        inputs=("completed RTH high, low, close", "prior high, low, close"),
        event_time_rule="Compared only with the previous completed session.",
        warm_up="One prior completed session.",
        missing_data_behavior="Missing prices leave the state unpublished, not filled.",
        cadence="Once per completed RTH session.",
        version="feature:1",
        tests=("tests/test_m1_daily_movers.py",),
        owner="CERES",
        rationale="A descriptive label for the session structure.",
        limitations="The label is not a direction, entry, or exit.",
        expected_range="up, down, mixed, or unchanged.",
    ),
)


class SessionBar(CeresBaseModel):
    """One completed stock session. Option fields are not accepted."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    canonical_symbol: str = Field(min_length=1)
    source_symbol: str = Field(min_length=1)
    session_date: dt.date
    open: ExactDecimal
    high: ExactDecimal
    low: ExactDecimal
    close: ExactDecimal
    volume: ExactDecimal
    event_time_utc: NanosecondTimestamp
    provider_time_utc: NanosecondTimestamp
    received_time_utc: NanosecondTimestamp
    available_time_utc: NanosecondTimestamp
    sequence_number: int = Field(strict=True, ge=0)
    source: str = Field(min_length=1)

    @model_validator(mode="after")
    def validate_bar(self) -> SessionBar:
        if not (
            self.event_time_utc
            <= self.provider_time_utc
            <= self.received_time_utc
            <= self.available_time_utc
        ):
            raise ValueError("bar timestamp ordering is invalid")
        if (
            self.volume < 0
            or self.open <= 0
            or self.high <= 0
            or self.low <= 0
            or self.close <= 0
        ):
            raise ValueError("prices must be positive and volume nonnegative")
        if not (
            self.low <= min(self.open, self.close)
            and self.high >= max(self.open, self.close)
        ):
            raise ValueError("OHLC ordering is invalid")
        return self


class MoverRow(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    canonical_symbol: str = Field(min_length=1)
    source_symbol: str | None = None
    session_date: dt.date | None = None
    session: str = Field(min_length=1)
    tradability: Tradability
    precedence_code: str = Field(min_length=1)
    reason_codes: tuple[str, ...] = ()
    skipped_reasons: tuple[str, ...] = ()
    rank: int | None = Field(default=None, strict=True, ge=1)
    session_return: ExactDecimal | None = None
    gap: ExactDecimal | None = None
    move_vs_atr: ExactDecimal | None = None
    relative_volume: ExactDecimal | None = None
    trend_state: TrendState | None = None
    registry_revision: str | None = None

    @model_validator(mode="after")
    def validate_row(self) -> MoverRow:
        if self.reason_codes != tuple(sorted(set(self.reason_codes))):
            raise ValueError("reason codes must be sorted and unique")
        if self.skipped_reasons != tuple(sorted(set(self.skipped_reasons))):
            raise ValueError("skipped reasons must be sorted and unique")
        metrics = (
            self.session_return,
            self.gap,
            self.move_vs_atr,
            self.relative_volume,
        )
        if self.tradability == "active":
            if self.trend_state is None:
                raise ValueError("an active row needs a trend state")
            if any(value is None for value in metrics) or self.reason_codes:
                raise ValueError("an active row publishes every metric and no reason")
            if self.precedence_code != "ACTIVE":
                raise ValueError("an active row uses the ACTIVE rule")
        elif (
            self.rank is not None
            or self.trend_state is not None
            or any(value is not None for value in metrics)
            or not self.reason_codes
        ):
            raise ValueError("an abstention publishes reasons and no metrics")
        return self


class MoversSnapshot(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    snapshot_id: str = Field(min_length=1)
    snapshot_sha256: str = Field(pattern=r"^[0-9a-f]{64}\z")
    config_sha256: str = Field(pattern=r"^[0-9a-f]{64}\z")
    atr_period: int = Field(strict=True, ge=1)
    rvol_median_sessions: int = Field(strict=True, ge=1)
    as_of_utc: NanosecondTimestamp
    correlation_id: str = Field(min_length=1)
    universe: tuple[str, ...]
    rows: tuple[MoverRow, ...]
    registry_revisions: tuple[str, ...] = ()
    skipped_reasons: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_snapshot(self) -> MoversSnapshot:
        if self.universe != MOVERS_UNIVERSE:
            raise ValueError("the movers universe is QQQ and SPY")
        symbols = tuple(row.canonical_symbol for row in self.rows)
        if symbols != tuple(sorted(symbols)) or len(symbols) != len(set(symbols)):
            raise ValueError("rows must be unique and sorted by symbol")
        if symbols != self.universe:
            raise ValueError("the snapshot must contain each universe symbol once")
        if self.registry_revisions != tuple(sorted(set(self.registry_revisions))):
            raise ValueError("registry revisions must be sorted and unique")
        if self.skipped_reasons != tuple(sorted(set(self.skipped_reasons))):
            raise ValueError("skipped reasons must be sorted and unique")
        active = [row for row in self.rows if row.tradability == "active"]
        if any(row.rank is None for row in active):
            raise ValueError("an active row needs a rank")
        ranks = tuple(sorted(row.rank for row in active))
        if ranks != tuple(range(1, len(active) + 1)):
            raise ValueError("active ranks must be contiguous from 1")
        return self


class OptionContract(CeresBaseModel):
    """One long call or long put. No spread legs and no contract count."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    root: str = Field(min_length=1)
    expiry: dt.date
    strike: ExactDecimal


class UnderlyingBand(CeresBaseModel):
    """Low and high of the underlying entry zone."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    low: ExactDecimal
    high: ExactDecimal

    @model_validator(mode="after")
    def validate_band(self) -> UnderlyingBand:
        if self.low <= 0 or self.high < self.low:
            raise ValueError("entry band must be positive and ordered")
        return self


class QuantValues(CeresBaseModel):
    """Premium, IV, and delta copied from ``ceres_quant`` outcomes.

    Equity plans copy the American lattice premium and implied volatility,
    and the European delta at that volatility. SPXW plans copy Black-76
    premium, implied volatility, and delta. This record does not recompute
    either number.
    """

    schema_version: Literal["1.0.0"] = "1.0.0"
    formula_version: Literal["quant:1"] = "quant:1"
    source: Literal["ceres-quant"] = "ceres-quant"
    premium_model: Literal["crr-american", "black76-european"] = "crr-american"
    iv_model: Literal["crr-american", "black76-european"] = "crr-american"
    delta_model: Literal["black76-european"] = "black76-european"
    style: Literal["american", "european"] = "american"
    steps: int | None = Field(default=None, strict=True, ge=1)
    rate: ExactDecimal
    spot: ExactDecimal
    strike: ExactDecimal
    implied_volatility: ExactDecimal
    premium: ExactDecimal
    delta: ExactDecimal
    solver: Literal["brent-bracketed"] = "brent-bracketed"
    solver_iterations: int = Field(strict=True, ge=0)
    dividend_model: Literal["none"] = "none"
    valuation_time_utc: NanosecondTimestamp
    expiry_time_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_values(self) -> QuantValues:
        if self.style == "american":
            if self.premium_model != "crr-american" or self.iv_model != "crr-american":
                raise ValueError("american premium and iv use the CRR lattice")
            if self.steps is None:
                raise ValueError("american premium records lattice steps")
        elif (
            self.premium_model != "black76-european"
            or self.iv_model != "black76-european"
            or self.steps is not None
        ):
            raise ValueError("european premium and iv use Black-76 without a lattice")
        if self.valuation_time_utc >= self.expiry_time_utc:
            raise ValueError("valuation must precede the option expiry clock")
        if self.premium < 0 or self.implied_volatility <= 0:
            raise ValueError("premium and volatility must be usable")
        if self.rate < 0 or self.spot <= 0 or self.strike <= 0:
            raise ValueError("rate, spot, and strike must be usable")
        return self


class AdvisoryPlan(CeresBaseModel):
    """One unsized advisory plan. The owner enters every trade by hand."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    horizon: Literal["intraday", "swing"]
    right: Literal["call", "put"]
    contract: OptionContract
    dte: int = Field(strict=True, ge=0)
    entry_band_underlying: UnderlyingBand
    stop_underlying: ExactDecimal
    target_ladder_underlying: tuple[ExactDecimal, ExactDecimal]
    premium_stop_pct: ExactDecimal
    quant_values: QuantValues
    liquidity_note: str = Field(min_length=1)
    size_state: Literal["not-sized"] = "not-sized"
    target_session: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}\z")
    session_lag_trading_days: int = Field(strict=True, ge=0)
    max_target_session_lag_days: int = Field(default=1, strict=True, ge=1)
    expires_at_utc: NanosecondTimestamp
    actionability: Literal["suggestion-owner-manual"] = "suggestion-owner-manual"
    manual_execution_note: str = Field(min_length=1)

    @model_validator(mode="after")
    def validate_plan(self) -> AdvisoryPlan:
        if self.stop_underlying <= 0:
            raise ValueError("stop must be positive")
        if any(target <= 0 for target in self.target_ladder_underlying):
            raise ValueError("targets must be positive")
        if not 0 < self.premium_stop_pct <= 1:
            raise ValueError("premium stop percent must be inside (0, 1]")
        band = self.entry_band_underlying
        first, second = self.target_ladder_underlying
        if self.right == "call":
            ordered = self.stop_underlying < band.low <= band.high < first < second
        else:
            ordered = self.stop_underlying > band.high >= band.low > first > second
        if not ordered:
            raise ValueError("stop must sit outside the entry band")
        if self.session_lag_trading_days == 0 and not (
            self.dte == 0 and self.horizon == "intraday"
        ):
            raise ValueError("only a same-day intraday plan may have zero session lag")
        if self.session_lag_trading_days > self.max_target_session_lag_days:
            raise ValueError("session lag exceeds the plan cap")
        try:
            named = dt.date.fromisoformat(self.target_session)
        except ValueError as error:
            raise ValueError("target session must be an ISO date") from error
        instant = dt.datetime.fromtimestamp(
            self.expires_at_utc // 1_000_000_000, tz=dt.UTC
        )
        expiry_day = instant.astimezone(ZoneInfo("America/New_York")).date()
        if expiry_day != named:
            raise ValueError("expires_at_utc must fall on target_session")
        return self

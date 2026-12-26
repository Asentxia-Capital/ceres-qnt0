"""Advisory SPX references derived from an admitted, completed cash-session tape."""

from collections.abc import Sequence
from decimal import Decimal
from typing import Literal

from pydantic import Field

from ceres_contracts.contracts import CeresBaseModel, ExactDecimal

from .models import FeatureValue
from .price_structure import (
    SegmentedBar,
    SegmentedBars,
    _continuous,
    _fixed_decimal,
    _groups,
    spx_opening_gap,
    true_ranges,
    wilder_atr,
)

LevelState = Literal["untested", "testing", "broken", "retest-held", "invalidated"]
_MIN_WIDTH_PCT = Decimal("0.20")
_RSI_PERIOD = 14
_DAILY_PERIOD = 5
_DISPLAY_PRECISION = 6


class DeskFreshValue(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    value: ExactDecimal
    fresh_until_utc: str = Field(pattern=r"^\d{1,19}$")


def desk_fresh_value(feature: FeatureValue) -> DeskFreshValue | None:
    if (
        feature.status != "OK"
        or feature.value is None
        or feature.fresh_until_utc is None
    ):
        return None
    return DeskFreshValue(
        value=round(feature.value, _DISPLAY_PRECISION) or Decimal(0),
        fresh_until_utc=str(feature.fresh_until_utc),
    )


class CompletedSessionOHLC(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    session_date: str
    open: ExactDecimal
    high: ExactDecimal
    low: ExactDecimal
    close: ExactDecimal


class CommittedOpeningRange(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    minutes: Literal[30, 60]
    high: ExactDecimal
    low: ExactDecimal
    width_pct: ExactDecimal
    meets_min_width: bool
    high_state: LevelState | None
    low_state: LevelState | None


class CommittedDeskStructure(CeresBaseModel):
    """Versioned additive payload shared by both authorized bridge projections."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    session_date: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}$")
    bar_end_utc: str | None = Field(default=None, pattern=r"^\d{1,19}$")
    or30: CommittedOpeningRange | None = None
    or60: CommittedOpeningRange | None = None
    prior_day: CompletedSessionOHLC | None = None
    daily_sma5: ExactDecimal | None = None
    rsi14: ExactDecimal | None = None
    opening_gap: DeskFreshValue | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


def _ohlc(session: Sequence[SegmentedBar]) -> CompletedSessionOHLC:
    bars = tuple(item.observation.body for item in session)
    return CompletedSessionOHLC(
        session_date=session[0].session_date,
        open=bars[0].open.value,
        high=max(bar.high.value for bar in bars),
        low=min(bar.low.value for bar in bars),
        close=bars[-1].close.value,
    )


def _rsi14(closes: Sequence[Decimal]) -> Decimal | None:
    changes = tuple(b - a for a, b in zip(closes, closes[1:], strict=False))
    if len(changes) < _RSI_PERIOD:
        return None
    seed = changes[:_RSI_PERIOD]
    gain = sum((max(change, Decimal(0)) for change in seed), Decimal(0)) / _RSI_PERIOD
    loss = sum((max(-change, Decimal(0)) for change in seed), Decimal(0)) / _RSI_PERIOD
    for change in changes[_RSI_PERIOD:]:
        gain = (gain * (_RSI_PERIOD - 1) + max(change, Decimal(0))) / _RSI_PERIOD
        loss = (loss * (_RSI_PERIOD - 1) + max(-change, Decimal(0))) / _RSI_PERIOD
    total = gain + loss
    if not total:
        return Decimal(50)
    return round(100 * gain / total, _DISPLAY_PRECISION) or Decimal(0)


def _edge_state(
    side: Literal["high", "low"],
    edge: Decimal,
    opening: Sequence[SegmentedBar],
    session: Sequence[SegmentedBar],
    by_bar: Sequence[Decimal | None],
    buffer: Decimal,
) -> LevelState:
    published = max(item.observation.available_time_utc for item in opening)
    state: LevelState = "untested"
    for item, atr in zip(session[len(opening) :], by_bar[len(opening) :], strict=True):
        observation = item.observation
        bar = observation.body
        if published >= bar.start_time_utc:
            continue
        outside = bar.close.value > edge if side == "high" else bar.close.value < edge
        touched = bar.low.value <= edge if side == "high" else bar.high.value >= edge
        if state in {"broken", "retest-held"}:
            if not outside:
                return "invalidated"
            if touched:
                state = "retest-held"
        else:
            excursion = (
                bar.high.value >= edge if side == "high" else bar.low.value <= edge
            )
            if (
                atr is not None
                and outside
                and abs(bar.close.value - edge) >= buffer * atr
            ):
                state = "broken"
            elif excursion:
                state = "testing"
    return state


def _range(
    minutes: Literal[30, 60],
    session: Sequence[SegmentedBar],
    by_bar: Sequence[Decimal | None],
    buffer: Decimal,
    causal_order: bool,
) -> CommittedOpeningRange | None:
    count = minutes // 5
    opening = session[:count]
    if len(opening) != count or not _continuous(opening):
        return None
    prices = _ohlc(opening)
    if prices.open <= 0 or prices.low <= 0:
        return None
    width_percent_numerator = (prices.high - prices.low) * 100
    return CommittedOpeningRange(
        minutes=minutes,
        high=prices.high,
        low=prices.low,
        width_pct=round(width_percent_numerator / prices.open, _DISPLAY_PRECISION)
        or Decimal(0),
        meets_min_width=width_percent_numerator >= _MIN_WIDTH_PCT * prices.open,
        high_state=_edge_state("high", prices.high, opening, session, by_bar, buffer)
        if causal_order
        else None,
        low_state=_edge_state("low", prices.low, opening, session, by_bar, buffer)
        if causal_order
        else None,
    )


@_fixed_decimal
def committed_desk_structure(seg: SegmentedBars) -> CommittedDeskStructure | None:
    if seg.blocked_status is not None or seg.current_date is None:
        return None
    groups = _groups(
        tuple(
            item
            for item in seg.bars
            if item.session == "rth"
            and item.observation.available_time_utc <= seg.as_of_utc
            and item.observation.body.end_time_utc <= seg.as_of_utc
        )
    )
    by_date = {group[0].session_date: group for group in groups}
    session = by_date.get(seg.current_date, ())
    if not _continuous(session):
        session = ()
    # A late earlier receipt can affect a present indicator, but cannot
    # retroactively support a break on an earlier bar.
    observed_through = 0
    monotonic_session = []
    for item in session:
        observed_through = max(observed_through, item.observation.available_time_utc)
        if observed_through != item.observation.available_time_utc:
            break
        monotonic_session.append(item)
    bodies = tuple(item.observation.body for item in monotonic_session)
    period = seg.config.atr_period
    by_bar = (None,) * min(len(bodies), period) + wilder_atr(
        true_ranges(bodies), period
    )
    # Keep fixed range prices even if receipt order prevents a causal state read.
    causal_order = len(monotonic_session) == len(session)
    complete = {
        date: _ohlc(group)
        for date, group in by_date.items()
        if _continuous(group, complete=True)
        and group[-1].session_end_utc <= seg.as_of_utc
    }
    days = seg.prior_rth_dates
    prior = complete.get(days[-1]) if days else None
    latest = (*days, seg.current_date) if seg.current_date in complete else days
    wanted = latest[-_DAILY_PERIOD:]
    closes = [complete[day].close for day in wanted if day in complete]
    # OR references may use a session-wide freshness budget. The gap requires
    # the normal completed-bar clock and the registered cash-session boundary.
    gap = None
    if session and seg.cash_rth_revision is not None:
        current_tape = seg.model_copy(
            update={
                "capability": seg.capability.model_copy(
                    update={
                        "max_age_ns": min(
                            seg.capability.max_age_ns, seg.config.bar_duration_ns
                        )
                    }
                ),
            }
        )
        gap = desk_fresh_value(spx_opening_gap(current_tape))
    return CommittedDeskStructure(
        session_date=seg.current_date,
        bar_end_utc=str(session[-1].observation.body.end_time_utc) if session else None,
        or30=_range(30, session, by_bar, seg.config.buffer_atr_mult, causal_order),
        or60=_range(60, session, by_bar, seg.config.buffer_atr_mult, causal_order),
        prior_day=prior,
        daily_sma5=sum(closes, Decimal(0)) / _DAILY_PERIOD
        if len(closes) == _DAILY_PERIOD
        else None,
        rsi14=_rsi14(tuple(item.observation.body.close.value for item in session)),
        opening_gap=gap,
    )

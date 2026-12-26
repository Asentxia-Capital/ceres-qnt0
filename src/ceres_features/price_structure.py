"""Completed-bar structure primitives; PROPOSAL per WP-11 blueprint sections 7/8.1."""

from __future__ import annotations

import datetime as dt
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext
from functools import wraps
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import Field, model_validator

from ceres_contracts.contracts import (
    Bar,
    CeresBaseModel,
    ExactDecimal,
    NanosecondTimestamp,
)
from ceres_features.bindings import FeatureBindings, sentinel_permits_analysis
from ceres_features.canonical import inputs_sha256, to_exact_decimal
from ceres_features.config import StreamCapability
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    FeatureStatus,
    FeatureValue,
)

_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
_NS = 1_000_000_000


def _fixed_decimal(function):
    @wraps(function)
    def run(*args, **kwargs):
        with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
            return function(*args, **kwargs)

    return run


class PriceStructureConfig(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    atr_period: int = Field(default=14, strict=True, ge=1)
    atr_fast_period: int = Field(strict=True, ge=1)
    atr_slow_period: int = Field(strict=True, ge=1)
    yz_sessions: int = Field(default=20, strict=True, ge=2)
    periods_per_year: int = Field(default=252, strict=True, ge=1)
    swing_left: int = Field(default=2, strict=True, ge=1)
    swing_right: int = Field(default=2, strict=True, ge=1)
    reclaim_bars: int = Field(default=3, strict=True, ge=1)
    orb_bars: int = Field(strict=True, ge=1)
    bar_duration_ns: int = Field(strict=True, gt=0)
    buffer_atr_mult: ExactDecimal
    session_kind: Literal["rth", "gth", "curb", "overnight", "globex"] = "rth"

    @model_validator(mode="after")
    def check_config(self) -> PriceStructureConfig:
        if self.atr_fast_period >= self.atr_slow_period or self.buffer_atr_mult < 0:
            raise ValueError(
                "fast period must precede slow; buffer must be nonnegative"
            )
        return self


class PriceInputs(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    as_of_utc: NanosecondTimestamp
    capability: StreamCapability
    config: PriceStructureConfig
    observations: tuple[AdmittedObservation, ...]


class SegmentedBar(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    observation: AdmittedObservation
    session: str
    session_date: str
    session_start_utc: NanosecondTimestamp
    session_end_utc: NanosecondTimestamp
    calendar_revision: str


class SegmentedBars(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    as_of_utc: NanosecondTimestamp
    capability: StreamCapability
    config: PriceStructureConfig
    current_date: str | None = None
    cash_rth_revision: str | None = None
    bars: tuple[SegmentedBar, ...] = ()
    prior_rth_dates: tuple[str, ...] = ()
    reason_codes: tuple[str, ...] = ()
    blocked_status: FeatureStatus | None = None


class PriceFeatures(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    features: tuple[FeatureValue, ...]


class SessionOHLC(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    open: ExactDecimal
    high: ExactDecimal
    low: ExactDecimal
    close: ExactDecimal
    previous_close: ExactDecimal

    @model_validator(mode="after")
    def check_prices(self) -> SessionOHLC:
        if min(self.open, self.high, self.low, self.close, self.previous_close) <= 0:
            raise ValueError("log prices must be positive")
        if (
            not self.low
            <= min(self.open, self.close)
            <= max(self.open, self.close)
            <= self.high
        ):
            raise ValueError("invalid session prices")
        return self


class SwingPivot(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    side: Literal["high", "low"]
    pivot_index: int
    confirmed_index: int
    available_time_utc: NanosecondTimestamp
    value: ExactDecimal


def _local_stamp(day: dt.date, clock: str, zone: ZoneInfo) -> int:
    local = dt.datetime.combine(day, dt.time.fromisoformat(clock), zone)
    elapsed = local.astimezone(dt.UTC) - _EPOCH
    return (elapsed.days * 86400 + elapsed.seconds) * _NS


def _local_date(timestamp: int, zone: ZoneInfo) -> dt.date:
    return (
        (_EPOCH + dt.timedelta(microseconds=timestamp // 1000)).astimezone(zone).date()
    )


def _bounds(bindings: FeatureBindings, symbol: str, timestamp: int, kind: str):
    """Candidate boundaries come only from data; bindings decide actual membership."""
    resolved = bindings.calendar(symbol, timestamp).value
    if resolved is None:
        return None
    doc = resolved.document
    zone = ZoneInfo(doc.timezone)
    day = _local_date(timestamp, zone)
    candidates: set[int] = set()
    candidates.add(resolved.effective_from_utc)
    if resolved.effective_to_utc is not None:
        candidates.add(resolved.effective_to_utc)
    for offset in range(-8, 9):
        start_day = day + dt.timedelta(days=offset)
        candidates.add(_local_stamp(start_day, dt.time.min.isoformat(), zone))
        for spec in doc.sessions:
            if spec.status != "verified":
                continue
            for window in spec.windows:
                if window.start_weekday != start_day.weekday():
                    continue
                end_day = start_day + dt.timedelta(
                    days=(window.end_weekday - window.start_weekday) % 7
                )
                candidates.add(_local_stamp(start_day, window.start_local, zone))
                candidates.add(_local_stamp(end_day, window.end_local, zone))
    dated = [
        window
        for holiday in doc.holidays
        for override in (holiday.rth, holiday.gth, holiday.curb)
        for window in override.windows
    ]
    dated += [
        window
        for exception in doc.session_exceptions
        for key in sorted(exception.overrides)
        for window in exception.overrides[key].windows
    ]
    for window in dated:
        candidates.add(
            _local_stamp(
                dt.date.fromisoformat(window.start_date), window.start_local, zone
            )
        )
        candidates.add(
            _local_stamp(dt.date.fromisoformat(window.end_date), window.end_local, zone)
        )
    left = right = None
    for point in sorted(candidates, reverse=True):
        if point > timestamp:
            continue
        now = bindings.is_session_open(symbol, kind, point).value
        prior = bindings.is_session_open(symbol, kind, point - 1).value
        if now is None or prior is None:
            return None
        if now is True and prior is False:
            left = point
            break
    for point in sorted(candidates):
        if point <= timestamp:
            continue
        prior = bindings.is_session_open(symbol, kind, point - 1).value
        now = bindings.is_session_open(symbol, kind, point).value
        if now is None or prior is None:
            return None
        if prior is True and now is False:
            right = point
            break
    if left is None or right is None:
        return None
    return left, right, _local_date(left, zone).isoformat(), doc.revision_id


def _intervening_session(bindings, symbol, kind, left_end, right_start):
    resolved = bindings.calendar(symbol, right_start).value
    if resolved is None:
        return "SESSION_UNKNOWN"
    doc = resolved.document
    zone = ZoneInfo(doc.timezone)
    day = _local_date(left_end, zone) - dt.timedelta(days=1)
    final = _local_date(right_start, zone)
    candidates = set()
    while day <= final:
        for spec in doc.sessions:
            if spec.kind == kind:
                for window in spec.windows:
                    if window.start_weekday == day.weekday():
                        candidates.add(_local_stamp(day, window.start_local, zone))
        day += dt.timedelta(days=1)
    overrides = [
        getattr(h, kind) for h in doc.holidays if kind in {"rth", "gth", "curb"}
    ]
    overrides += [
        e.overrides[kind] for e in doc.session_exceptions if kind in e.overrides
    ]
    for override in overrides:
        for window in override.windows:
            candidates.add(
                _local_stamp(
                    dt.date.fromisoformat(window.start_date), window.start_local, zone
                )
            )
    for point in sorted(candidates):
        if left_end <= point < right_start:
            opened = bindings.is_session_open(symbol, kind, point).value
            if opened is None:
                return "SESSION_UNKNOWN"
            if opened:
                return "INGEST_GAP"
    return None


def segment_bars(inputs: PriceInputs, bindings: FeatureBindings) -> SegmentedBars:
    """One already-admitted stream at an explicit clock; no bar synthesis."""
    key = inputs.capability.stream
    base = dict(
        as_of_utc=inputs.as_of_utc, capability=inputs.capability, config=inputs.config
    )
    current = bindings.session_at(key.canonical_symbol, inputs.as_of_utc)
    calendar = bindings.calendar(key.canonical_symbol, inputs.as_of_utc).value
    if current.value is None or calendar is None:
        return SegmentedBars(
            **base,
            blocked_status="INSUFFICIENT_DATA",
            reason_codes=("SESSION_UNKNOWN",),
        )
    zone = ZoneInfo(calendar.document.timezone)
    today = _local_date(inputs.as_of_utc, zone)
    reasons: set[str] = set()
    bars: list[SegmentedBar] = []
    visible = sorted(
        (o for o in inputs.observations if o.available_time_utc <= inputs.as_of_utc),
        key=lambda o: o.slot,
    )
    slots: set[int] = set()
    periods: set[tuple[int, int]] = set()
    known_bounds: list[tuple[str, tuple[int, int, str, str]]] = []
    for obs in visible:
        if (
            obs.stream != key
            or key.record_type != "bar"
            or not isinstance(obs.body, Bar)
        ):
            raise FeatureIntegrityError("price inputs require one admitted bar stream")
        bar = obs.body
        if (
            obs.slot in slots
            or (bar.start_time_utc, bar.end_time_utc) in periods
            or bar.bar_id != obs.record_id
            or bar.source != key.source
            or bar.available_time_utc != obs.available_time_utc
            or bar.event_time_utc != obs.event_time_utc
        ):
            raise FeatureIntegrityError("bar identity or slot mismatch")
        slots.add(obs.slot)
        periods.add((bar.start_time_utc, bar.end_time_utc))
        if bar.end_time_utc > inputs.as_of_utc:
            continue
        if obs.ingest_gap:
            return SegmentedBars(
                **base, blocked_status="SEQUENCE_GAP", reason_codes=("INGEST_GAP",)
            )
        if not obs.analysis_permitted or not sentinel_permits_analysis(
            obs.sentinel_status, obs.certainty_multiplier
        ):
            return SegmentedBars(
                **base,
                blocked_status="SENTINEL_ABSTAIN",
                reason_codes=("SENTINEL_ABSTAIN",),
            )
        first = bindings.session_at(key.canonical_symbol, bar.start_time_utc).value
        last = bindings.session_at(key.canonical_symbol, bar.end_time_utc - 1).value
        if first is None or last is None:
            return SegmentedBars(
                **base,
                blocked_status="INSUFFICIENT_DATA",
                reason_codes=("SESSION_UNKNOWN",),
            )
        if first != last:
            reasons.add("SESSION_STRADDLE")
            continue
        if first in {"closed", "maintenance", "midday-halt"}:
            continue
        if bar.end_time_utc - bar.start_time_utc != inputs.config.bar_duration_ns:
            return SegmentedBars(
                **base,
                blocked_status="INSUFFICIENT_DATA",
                reason_codes=("BAR_DURATION_MISMATCH",),
            )
        bound = next(
            (
                b
                for kind, b in known_bounds
                if kind == first and b[0] <= bar.start_time_utc < b[1]
            ),
            None,
        )
        if bound is None:
            bound = _bounds(bindings, key.canonical_symbol, bar.start_time_utc, first)
            if bound is not None:
                known_bounds.append((first, bound))
        if bound is None or bar.end_time_utc > bound[1]:
            return SegmentedBars(
                **base,
                blocked_status="INSUFFICIENT_DATA",
                reason_codes=("SESSION_UNKNOWN",),
            )
        bars.append(
            SegmentedBar(
                observation=obs,
                session=first,
                session_start_utc=bound[0],
                session_end_utc=bound[1],
                session_date=bound[2],
                calendar_revision=bound[3],
            )
        )
    if any(
        a.observation.body.start_time_utc >= b.observation.body.start_time_utc
        for a, b in zip(bars, bars[1:], strict=False)
    ):
        raise FeatureIntegrityError("bar slots must preserve chronological positions")
    for group in _groups(bars):
        if any(
            a.observation.body.end_time_utc != b.observation.body.start_time_utc
            for a, b in zip(group, group[1:], strict=False)
        ):
            return SegmentedBars(
                **base, blocked_status="SEQUENCE_GAP", reason_codes=("INGEST_GAP",)
            )
    for kind in sorted({b.session for b in bars}):
        groups = _groups(tuple(b for b in bars if b.session == kind))
        for left, right in zip(groups, groups[1:], strict=False):
            if (
                left[-1].observation.body.end_time_utc != left[-1].session_end_utc
                or right[0].observation.body.start_time_utc
                != right[0].session_start_utc
            ):
                return SegmentedBars(
                    **base, blocked_status="SEQUENCE_GAP", reason_codes=("INGEST_GAP",)
                )
            gap = _intervening_session(
                bindings,
                key.canonical_symbol,
                kind,
                left[-1].session_end_utc,
                right[0].session_start_utc,
            )
            if gap:
                return SegmentedBars(
                    **base,
                    blocked_status="SEQUENCE_GAP"
                    if gap == "INGEST_GAP"
                    else "INSUFFICIENT_DATA",
                    reason_codes=(gap,),
                )
    prior_dates: list[str] = []
    day = today
    # Walk only the bounded calendar coverage, never an arbitrary history length.
    lower = dt.date.fromisoformat(calendar.document.coverage_start)
    while len(prior_dates) < max(14, inputs.config.yz_sessions + 1) and day > lower:
        day -= dt.timedelta(days=1)
        opened = bindings.exchange_open(
            key.canonical_symbol, day, inputs.as_of_utc
        ).value
        if opened is None:
            break
        if opened:
            prior_dates.append(day.isoformat())
    return SegmentedBars(
        **base,
        current_date=today.isoformat(),
        cash_rth_revision=(
            calendar.document.revision_id
            if key.canonical_symbol == "SPX"
            and calendar.document.series_id == "us-cash-equities"
            else None
        ),
        bars=tuple(bars),
        prior_rth_dates=tuple(reversed(prior_dates)),
        reason_codes=tuple(sorted(reasons)),
    )


@_fixed_decimal
def true_ranges(bars: Sequence[Bar]) -> tuple[Decimal, ...]:
    return tuple(
        max(
            bar.high.value - bar.low.value,
            abs(bar.high.value - previous.close.value),
            abs(bar.low.value - previous.close.value),
        )
        for previous, bar in zip(bars, bars[1:], strict=False)
    )


@_fixed_decimal
def wilder_atr(ranges: Sequence[Decimal], period: int) -> tuple[Decimal, ...]:
    if type(period) is not int or period < 1:
        raise ValueError("ATR period must be positive")
    if len(ranges) < period:
        return ()
    with localcontext() as context:
        context.prec = 28
        values = [sum(ranges[:period], Decimal(0)) / period]
        for value in ranges[period:]:
            values.append(((period - 1) * values[-1] + value) / period)
        return tuple(values)


@_fixed_decimal
def yang_zhang(
    sessions: Sequence[SessionOHLC], periods_per_year: int = 252
) -> tuple[Decimal, Decimal | None]:
    n = len(sessions)
    if n < 2 or type(periods_per_year) is not int or periods_per_year < 1:
        raise ValueError("Yang-Zhang needs two sessions and positive annualization")
    overnight = [math.log(float(s.open / s.previous_close)) for s in sessions]
    intraday = [math.log(float(s.close / s.open)) for s in sessions]
    rs = [
        math.log(float(s.high / s.close)) * math.log(float(s.high / s.open))
        + math.log(float(s.low / s.close)) * math.log(float(s.low / s.open))
        for s in sessions
    ]

    def variance(values):
        mean = math.fsum(values) / n
        return math.fsum((v - mean) ** 2 for v in values) / (n - 1)

    var_o, var_c = variance(overnight), variance(intraday)
    weight = 0.34 / (1.34 + (n + 1) / (n - 1))
    total = math.fsum((var_o, weight * var_c, (1 - weight) * math.fsum(rs) / n))
    if total < 0 or not math.isfinite(total):
        raise ValueError("invalid Yang-Zhang variance")
    return to_exact_decimal(math.sqrt(total * periods_per_year)), (
        to_exact_decimal(var_o / total) if total else None
    )


def confirmed_swings(
    bars: Sequence[Bar], left: int = 2, right: int = 2
) -> tuple[SwingPivot, ...]:
    if type(left) is not int or type(right) is not int or min(left, right) < 1:
        raise ValueError("swing windows must be positive")
    result = []
    for i in range(left, len(bars) - right):
        neighbors = [bars[j] for j in range(i - left, i + right + 1) if j != i]
        for side in ("high", "low"):
            value = getattr(bars[i], side).value
            strict = (
                all(value > b.high.value for b in neighbors)
                if side == "high"
                else all(value < b.low.value for b in neighbors)
            )
            if strict:
                result.append(
                    SwingPivot(
                        side=side,
                        pivot_index=i,
                        confirmed_index=i + right,
                        available_time_utc=max(
                            b.available_time_utc for b in bars[i - left : i + right + 1]
                        ),
                        value=value,
                    )
                )
    return tuple(result)


def _selected(seg: SegmentedBars) -> tuple[SegmentedBar, ...]:
    return tuple(b for b in seg.bars if b.session == seg.config.session_kind)


def _value(
    seg: SegmentedBars,
    name: str,
    value: Decimal | None,
    used: Sequence[SegmentedBar],
    reason: str = "WARM_UP",
    *,
    expires_before_utc: int | None = None,
) -> FeatureValue:
    reasons = set(seg.reason_codes)
    status: FeatureStatus = seg.blocked_status or "OK"
    if value is None or not used:
        status = seg.blocked_status or "INSUFFICIENT_DATA"
        reasons.add(reason)
        value = None
    observations = tuple(b.observation for b in used)
    newest = max((o.event_time_utc for o in observations), default=None)
    fresh = (
        None
        if newest is None
        else newest + seg.capability.declared_delay_ns + seg.capability.max_age_ns
    )
    if fresh is not None and expires_before_utc is not None:
        fresh = min(fresh, expires_before_utc - 1)
    if value is not None:
        if name.startswith(("price.atr_", "price.yz_", "price.noise_")):
            try:
                value = to_exact_decimal(float(value))
            except (ValueError, OverflowError):
                value, status = None, "INSUFFICIENT_DATA"
                reasons.add("NONFINITE_RESULT")
        if fresh is not None and fresh < seg.as_of_utc:
            status, value = "STALE_INPUT", None
            reasons.add("STALE_INPUT")
        elif seg.capability.declared_delay_ns or any(
            o.sentinel_status == "AMBER" for o in observations
        ):
            reasons.add(
                "DELAYED_SOURCE"
                if seg.capability.declared_delay_ns
                else "SENTINEL_AMBER"
            )
        if status == "OK" and reasons:
            status = "DEGRADED"
    return FeatureValue(
        name=name,
        status=status,
        value=value,
        reason_codes=tuple(sorted(reasons)),
        newest_input_event_time_utc=newest,
        input_watermark_utc=max(
            (o.available_time_utc for o in observations), default=None
        ),
        fresh_until_utc=fresh,
        inputs_sha256=inputs_sha256(observations) if observations else None,
    )


def _groups(bars: Sequence[SegmentedBar]) -> tuple[tuple[SegmentedBar, ...], ...]:
    grouped: dict[int, list[SegmentedBar]] = {}
    for bar in bars:
        grouped.setdefault(bar.session_start_utc, []).append(bar)
    return tuple(tuple(grouped[key]) for key in sorted(grouped))


def _continuous(group: Sequence[SegmentedBar], *, complete: bool = False) -> bool:
    return (
        bool(group)
        and group[0].observation.body.start_time_utc == group[0].session_start_utc
        and all(
            a.observation.body.end_time_utc == b.observation.body.start_time_utc
            for a, b in zip(group, group[1:], strict=False)
        )
        and (
            not complete
            or group[-1].observation.body.end_time_utc == group[-1].session_end_utc
        )
    )


@_fixed_decimal
def spx_opening_gap(seg: SegmentedBars) -> FeatureValue:
    name = "price.spx_opening_gap_pct"
    revision = seg.cash_rth_revision
    if revision is None:
        return _value(seg, name, None, (), "CASH_RTH_CALENDAR_UNAVAILABLE")
    rth = tuple(b for b in seg.bars if b.session == "rth")
    today = tuple(
        b
        for b in rth
        if b.session_date == seg.current_date and seg.as_of_utc < b.session_end_utc
    )
    if (
        not today
        or today[0].observation.body.start_time_utc != today[0].session_start_utc
    ):
        return _value(seg, name, None, (), "CURRENT_RTH_OPEN_UNAVAILABLE")
    if not seg.prior_rth_dates:
        return _value(seg, name, None, (), "PRIOR_RTH_CLOSE_UNAVAILABLE")
    prior = next(
        (
            b
            for b in reversed(rth)
            if b.session_date == seg.prior_rth_dates[-1]
            and b.observation.body.end_time_utc == b.session_end_utc
        ),
        None,
    )
    if prior is None:
        return _value(seg, name, None, (), "PRIOR_RTH_CLOSE_UNAVAILABLE")
    opening = today[0]
    if {
        prior.calendar_revision,
        opening.calendar_revision,
        today[-1].calendar_revision,
    } != {revision}:
        return _value(seg, name, None, (), "CASH_RTH_CALENDAR_REVISION_MISMATCH")
    used = (prior, opening) if len(today) == 1 else (prior, opening, today[-1])
    open_price = opening.observation.body.open.value
    close_price = prior.observation.body.close.value
    gap = (
        (open_price / close_price - 1) * 100
        if min(open_price, close_price) > 0
        else None
    )
    return _value(
        seg,
        name,
        gap,
        used,
        "INVALID_OPEN_OR_CLOSE",
        expires_before_utc=opening.session_end_utc,
    )


@_fixed_decimal
def price_volatility(seg: SegmentedBars) -> PriceFeatures:
    selected = _selected(seg)
    bars = tuple(b.observation.body for b in selected)
    ranges = true_ranges(bars)
    features = [
        _value(seg, "price.true_range", ranges[-1] if ranges else None, selected[-2:])
    ]
    if (
        seg.capability.stream.canonical_symbol == "SPX"
        and seg.config.session_kind == "rth"
    ):
        features.append(spx_opening_gap(seg))
    config = seg.config
    periods = sorted(
        {config.atr_period, config.atr_fast_period, config.atr_slow_period}
    )
    atrs = {p: wilder_atr(ranges, p) for p in periods}
    for period in periods:
        features.append(
            _value(
                seg,
                f"price.atr_{period}",
                atrs[period][-1] if atrs[period] else None,
                selected,
            )
        )
    fast, slow = atrs[config.atr_fast_period], atrs[config.atr_slow_period]
    ratio = fast[-1] / slow[-1] if fast and slow and slow[-1] else None
    features.append(
        _value(seg, "price.atr_ratio_fast_slow", ratio, selected, "ATR_RATIO_UNDEFINED")
    )
    groups = tuple(
        g for g in _groups(selected) if g[0].session_end_utc <= seg.as_of_utc
    )
    recent = groups[-(config.yz_sessions + 1) :]
    if config.session_kind == "rth":
        expected = list(seg.prior_rth_dates)
        if groups and groups[-1][0].session_date == seg.current_date:
            expected.append(seg.current_date)
        wanted = tuple(expected[-(config.yz_sessions + 1) :])
        if tuple(g[0].session_date for g in recent) != wanted:
            recent = ()
    sigma = share = None
    used: tuple[SegmentedBar, ...] = ()
    if len(recent) == config.yz_sessions + 1 and all(
        _continuous(g, complete=True) for g in recent
    ):
        try:
            sessions = [
                SessionOHLC(
                    open=g[0].observation.body.open.value,
                    high=max(b.observation.body.high.value for b in g),
                    low=min(b.observation.body.low.value for b in g),
                    close=g[-1].observation.body.close.value,
                    previous_close=prev[-1].observation.body.close.value,
                )
                for prev, g in zip(recent, recent[1:], strict=False)
            ]
            sigma, share = yang_zhang(sessions, config.periods_per_year)
        except (ValueError, OverflowError):
            pass
        used = tuple(b for g in recent for b in g)
    features.extend(
        (
            _value(seg, "price.yz_sigma_ann", sigma, used),
            _value(
                seg,
                "price.yz_overnight_share",
                share,
                used,
                "YZ_SHARE_UNDEFINED" if sigma == 0 else "WARM_UP",
            ),
        )
    )
    return PriceFeatures(features=tuple(sorted(features, key=lambda f: f.name)))


@_fixed_decimal
def orb_noise_area(seg: SegmentedBars) -> PriceFeatures:
    groups = _groups(tuple(b for b in seg.bars if b.session == "rth"))
    today = next((g for g in groups if g[0].session_date == seg.current_date), ())
    opening = today[: seg.config.orb_bars]
    ready = len(opening) == seg.config.orb_bars and _continuous(opening)
    high = max(b.observation.body.high.value for b in opening) if ready else None
    low = min(b.observation.body.low.value for b in opening) if ready else None
    features = [
        _value(seg, name, value, opening)
        for name, value in (
            ("price.orb_high", high),
            ("price.orb_low", low),
            ("price.orb_width", high - low if ready else None),
        )
    ]
    upper = lower = None
    history = {
        g[0].session_date: g for g in groups if g[0].session_date != seg.current_date
    }
    prior = [history.get(day, ()) for day in seg.prior_rth_dates[-14:]]
    m = len(today) - 1
    used: tuple[SegmentedBar, ...] = ()
    if (
        m >= 0
        and _continuous(today)
        and len(prior) == 14
        and all(_continuous(g, complete=True) and len(g) > m for g in prior)
        and today[0].observation.body.open.value > 0
        and all(g[0].observation.body.open.value > 0 for g in prior)
    ):
        sigma = (
            sum(
                (
                    abs(
                        g[m].observation.body.close.value
                        / g[0].observation.body.open.value
                        - 1
                    )
                    for g in prior
                ),
                Decimal(0),
            )
            / 14
        )
        current_open = today[0].observation.body.open.value
        previous_close = prior[-1][-1].observation.body.close.value
        upper = max(current_open, previous_close) * (1 + sigma)
        lower = min(current_open, previous_close) * (1 - sigma)
        used = tuple(b for g in prior for b in g) + tuple(today)
    features.extend(
        (
            _value(seg, "price.noise_upper", upper, used, "NOISE_HISTORY_INCOMPLETE"),
            _value(seg, "price.noise_lower", lower, used, "NOISE_HISTORY_INCOMPLETE"),
        )
    )
    return PriceFeatures(features=tuple(sorted(features, key=lambda f: f.name)))


@_fixed_decimal
def breakout_states(
    bars: Sequence[Bar],
    levels: Sequence[Sequence[tuple[str, Decimal, int]]],
    atr_by_bar: Sequence[Decimal | None],
    buffer: Decimal,
    reclaim_bars: int,
) -> tuple[int | None, ...]:
    """Level side is high/low; its timestamp must strictly precede bar start."""
    active: dict[tuple[str, Decimal, int], int] = {}
    codes: list[int | None] = []
    for i, bar in enumerate(bars):
        atr = atr_by_bar[i]
        if atr is None:
            codes.append(None)
            continue
        code = 0
        reclaimed = set()
        for level in sorted(active):
            side, value, _ = level
            age = i - active[level]
            inside = (
                bar.close.value <= value if side == "high" else bar.close.value >= value
            )
            if 0 < age <= reclaim_bars and inside:
                code = 3
                reclaimed.add(level)
        active = {
            key: active[key]
            for key in sorted(active)
            if key not in reclaimed and i - active[key] < reclaim_bars
        }
        for level in sorted(levels[i]):
            side, value, confirmed = level
            if confirmed >= bar.start_time_utc:
                continue
            close = bar.close.value
            beyond = (
                close > value + buffer * atr
                if side == "high"
                else close < value - buffer * atr
            )
            wick = (
                bar.high.value > value and close <= value
                if side == "high"
                else bar.low.value < value and close >= value
            )
            if beyond:
                code = max(code, 2)
                active.setdefault(level, i)
            elif wick:
                code = max(code, 1)
        codes.append(code)
    return tuple(codes)


def swings_and_breakouts(seg: SegmentedBars) -> PriceFeatures:
    selected = _selected(seg)
    bars = tuple(b.observation.body for b in selected)
    config = seg.config
    pivots = confirmed_swings(bars, config.swing_left, config.swing_right)
    features = []
    for side in ("high", "low"):
        matches = [p for p in pivots if p.side == side]
        last = matches[-1] if matches else None
        features.extend(
            (
                _value(
                    seg,
                    f"price.swing_{side}_last",
                    last.value if last else None,
                    selected,
                ),
                _value(
                    seg,
                    f"price.bars_since_swing_{side}",
                    Decimal(len(bars) - 1 - last.pivot_index) if last else None,
                    selected,
                ),
            )
        )
    levels: list[list[tuple[str, Decimal, int]]] = []
    for i, bar in enumerate(bars):
        candidates = []
        for side in ("high", "low"):
            known = [
                p
                for p in pivots
                if p.side == side
                and p.confirmed_index < i
                and p.available_time_utc < bar.start_time_utc
            ]
            if known:
                p = known[-1]
                candidates.append((side, p.value, p.available_time_utc))
        group = tuple(
            b
            for b in selected[:i]
            if b.session_start_utc == selected[i].session_start_utc
        )
        opening = group[: config.orb_bars]
        if (
            selected[i].session == "rth"
            and len(opening) == config.orb_bars
            and _continuous(opening)
        ):
            confirmed = max(b.observation.available_time_utc for b in opening)
            candidates.extend(
                (
                    (
                        "high",
                        max(b.observation.body.high.value for b in opening),
                        confirmed,
                    ),
                    (
                        "low",
                        min(b.observation.body.low.value for b in opening),
                        confirmed,
                    ),
                )
            )
        levels.append(candidates)
    atr = wilder_atr(true_ranges(bars), config.atr_period)
    by_bar = (None,) * min(len(bars), config.atr_period) + atr
    codes = breakout_states(
        bars, levels, by_bar, config.buffer_atr_mult, config.reclaim_bars
    )
    code = codes[-1] if codes else None
    if code != 3 and (
        not bars or not any(t < bars[-1].start_time_utc for _, _, t in levels[-1])
    ):
        code = None
    features.append(
        _value(
            seg,
            "price.breakout_state",
            Decimal(code) if code is not None else None,
            selected,
            "LEVEL_OR_ATR_UNAVAILABLE",
        )
    )
    return PriceFeatures(features=tuple(sorted(features, key=lambda f: f.name)))


def evaluate_price_structure(
    inputs: PriceInputs, bindings: FeatureBindings
) -> PriceFeatures:
    seg = segment_bars(inputs, bindings)
    features = (
        price_volatility(seg).features
        + orb_noise_area(seg).features
        + swings_and_breakouts(seg).features
    )
    return PriceFeatures(features=tuple(sorted(features, key=lambda f: f.name)))


@dataclass(frozen=True)
class SessionSegmentationNode:
    bindings: FeatureBindings
    node_id: str = "session_segmentation"
    dependencies: tuple[str, ...] = ("price_inputs",)

    def evaluate(self, inputs: Mapping[str, CeresBaseModel]) -> SegmentedBars:
        value = inputs["price_inputs"]
        if not isinstance(value, PriceInputs):
            raise FeatureIntegrityError("price_inputs has an invalid model")
        return segment_bars(value, self.bindings)


@dataclass(frozen=True)
class PriceStructureNode:
    node_id: Literal["price_vol_atr_yz", "orb_noise_area", "swings_and_breakouts"]

    @property
    def dependencies(self) -> tuple[str, ...]:
        return (
            ("session_segmentation", "price_vol_atr_yz")
            if self.node_id == "swings_and_breakouts"
            else ("session_segmentation",)
        )

    def evaluate(self, inputs: Mapping[str, CeresBaseModel]) -> PriceFeatures:
        seg = inputs["session_segmentation"]
        if not isinstance(seg, SegmentedBars):
            raise FeatureIntegrityError("segmentation has an invalid model")
        functions = {
            "price_vol_atr_yz": price_volatility,
            "orb_noise_area": orb_noise_area,
            "swings_and_breakouts": swings_and_breakouts,
        }
        return functions[self.node_id](seg)

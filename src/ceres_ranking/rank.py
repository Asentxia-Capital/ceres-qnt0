"""Rank SPY and QQQ from completed sessions. Offline and deterministic."""

from __future__ import annotations

import datetime as dt
import hashlib
from collections import defaultdict
from collections.abc import Sequence
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext
from pathlib import Path

from ceres_features.ood import BarPoint, evaluate_novelty, publish_score, sample_median
from ceres_features.price_structure import wilder_atr
from ceres_features.state_engine import select_precedence, tradability_for
from ceres_feed_thetadata.models import LoaderError
from ceres_registry import (
    CalendarCoverageError,
    DefinitionNotEffective,
    Registry,
    UnverifiedFactError,
)
from ceres_replay.models import canonical_payload_bytes

from .availability import effective_available_utc
from .config import RankingConfig, load_ranking_config, ranking_config_sha256
from .intake import Intake, intake_record
from .models import (
    MOVERS_UNIVERSE,
    MoverRow,
    MoversSnapshot,
    RankingError,
    SessionBar,
    TrendState,
)

_NS = 1_000_000_000
_ENGINE_CODES = frozenset(
    {
        "ACTIVE",
        "CORE_INPUT_UNAVAILABLE",
        "DEGRADED",
        "OOD_ABSTAIN",
        "SENTINEL_RED_OR_UNKNOWN",
        "STALE_PRIMARY",
    }
)
_GATE_CODES = frozenset(
    {
        "ENTITLEMENT_ABSENT",
        "ENTITLEMENT_MIXED",
        "STREAM_MISMATCH",
        "SYMBOL_MISMATCH",
    }
)


def _utc_date(as_of_utc: int) -> dt.date:
    seconds, _remainder = divmod(as_of_utc, _NS)
    return dt.datetime.fromtimestamp(seconds, tz=dt.UTC).date()


def _minimum_sessions(config: RankingConfig) -> int:
    return max(
        config.rvol_median_sessions + 1,
        config.atr_period + 2,
        config.novelty.minimum_samples + 2,
    )


def _target_sessions(config: RankingConfig) -> int:
    return max(_minimum_sessions(config), config.novelty.window + 2)


def _completed_days(
    registry: Registry,
    symbol: str,
    as_of_utc: int,
    count: int,
    governance_dir: Path | None = None,
) -> tuple[tuple[tuple[dt.date, int, int], ...], str | None, str]:
    """Newest-last sessions whose free end-of-day availability is at or before as_of."""
    found: list[tuple[dt.date, int, int]] = []
    saw_closed = False
    saw_unfinished = False
    unknown = False
    day = _utc_date(as_of_utc)
    steps = 0
    limit = count * 3
    while len(found) < count and steps < limit:
        steps += 1
        try:
            bounds = registry.rth_bounds_utc(symbol, day, as_of_utc)
        except (UnverifiedFactError, DefinitionNotEffective):
            unknown = True
            break
        except CalendarCoverageError:
            break
        if bounds is None:
            saw_closed = True
        elif bounds[1] > as_of_utc:
            saw_unfinished = True
        elif _feed_ready(registry, symbol, day, as_of_utc, bounds[1], governance_dir):
            found.append((day, bounds[0], bounds[1]))
        day -= dt.timedelta(days=1)
    found.reverse()
    if len(found) >= count:
        return tuple(found), None, "rth"
    if found:
        return tuple(found), "INSUFFICIENT_HISTORY", "rth"
    if unknown:
        return (), "SESSION_UNKNOWN", "unknown"
    if saw_unfinished:
        return (), "SESSION_NOT_COMPLETE", "rth"
    if saw_closed:
        return (), "SESSION_CLOSED", "closed"
    return (), "SESSION_UNKNOWN", "unknown"


def _feed_ready(
    registry: Registry,
    symbol: str,
    day: dt.date,
    as_of_utc: int,
    close_utc: int,
    governance_dir: Path | None = None,
) -> bool:
    """True when the free end-of-day rule releases this session at or before as_of."""
    try:
        ready = effective_available_utc(
            registry,
            symbol,
            day,
            as_of_utc=as_of_utc,
            received_time_utc=close_utc,
            governance_dir=governance_dir,
        )
    except (
        LoaderError,
        DefinitionNotEffective,
        UnverifiedFactError,
        CalendarCoverageError,
    ):
        return False
    return ready <= as_of_utc


def _true_range(previous: SessionBar, bar: SessionBar) -> Decimal:
    return max(
        bar.high - bar.low,
        abs(bar.high - previous.close),
        abs(bar.low - previous.close),
    )


def _ratio(numerator: Decimal, denominator: Decimal) -> Decimal | None:
    if denominator <= 0:
        return None
    with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
        return numerator / denominator


def _trend(previous: SessionBar, bar: SessionBar) -> TrendState:
    close_up = bar.close > previous.close
    close_down = bar.close < previous.close
    high_up = bar.high > previous.high
    high_down = bar.high < previous.high
    low_up = bar.low > previous.low
    low_down = bar.low < previous.low
    same_close = bar.close == previous.close
    same_high = bar.high == previous.high
    same_low = bar.low == previous.low
    if same_close and same_high and same_low:
        return "unchanged"
    if close_up and high_up and low_up:
        return "up"
    if close_down and high_down and low_down:
        return "down"
    return "mixed"


def _abstain(
    *,
    symbol: str,
    source_symbol: str | None,
    session_date: dt.date | None,
    session: str,
    reasons: tuple[str, ...],
    revision: str | None,
    engine_codes: tuple[str, ...] = (),
    skipped_reasons: tuple[str, ...] = (),
) -> MoverRow:
    gates = [code for code in reasons if code in _GATE_CODES]
    if gates:
        code = gates[0]
        tradability = tradability_for(code)
    else:
        active = [code for code in engine_codes if code in _ENGINE_CODES]
        if not active:
            active = ["CORE_INPUT_UNAVAILABLE"]
        rule = select_precedence(active)
        code = rule.code
        tradability = rule.tradability
    return MoverRow(
        canonical_symbol=symbol,
        source_symbol=source_symbol,
        session_date=session_date,
        session=session,
        tradability=tradability,
        precedence_code=code,
        reason_codes=tuple(sorted(set(reasons))),
        skipped_reasons=skipped_reasons,
        registry_revision=revision,
    )


def _metrics(
    bars: tuple[SessionBar, ...],
    config: RankingConfig,
) -> tuple[Decimal, Decimal, Decimal, Decimal, TrendState] | tuple[str, ...]:
    ranges = tuple(
        _true_range(previous, bar)
        for previous, bar in zip(bars, bars[1:], strict=False)
    )
    prior_ranges = ranges[:-1]
    if len(prior_ranges) < config.atr_period:
        return ("INSUFFICIENT_HISTORY",)
    atr_values = wilder_atr(prior_ranges, config.atr_period)
    if not atr_values or atr_values[-1] <= 0:
        return ("ZERO_ATR",)
    move = _ratio(ranges[-1], atr_values[-1])
    previous = bars[-2]
    current = bars[-1]
    session_return = _ratio(current.close - previous.close, previous.close)
    gap = _ratio(current.open - previous.close, previous.close)
    prior_volume = tuple(bar.volume for bar in bars[:-1])
    baseline = prior_volume[-config.rvol_median_sessions :]
    if len(baseline) < config.rvol_median_sessions:
        return ("INSUFFICIENT_HISTORY",)
    median = sample_median(baseline)
    if median <= 0:
        return ("ZERO_VOLUME_BASELINE",)
    relative = _ratio(current.volume, median)
    if session_return is None or gap is None:
        return ("ZERO_PRIOR_CLOSE",)
    if move is None or relative is None:
        return ("NON_PUBLISHABLE",)
    published = tuple(
        publish_score(value) for value in (session_return, gap, move, relative)
    )
    if any(value is None for value in published):
        return ("NON_PUBLISHABLE",)
    return (*published, _trend(previous, current))


def _score_returns(
    bars: tuple[SessionBar, ...],
    config: RankingConfig,
) -> tuple[str, ...] | None:
    points: list[BarPoint] = []
    for index, (previous, bar) in enumerate(zip(bars, bars[1:], strict=False), start=1):
        change = _ratio(bar.close - previous.close, previous.close)
        if change is None:
            return ("ZERO_PRIOR_CLOSE",)
        published = publish_score(change)
        if published is None:
            return ("NON_PUBLISHABLE",)
        points.append(BarPoint(bar_index=index, value=published))
    decision = evaluate_novelty(tuple(points), config.novelty)
    if decision.status == "OK":
        return None
    if decision.status == "OOD_ABSTAIN":
        return decision.reason_codes + ("OOD_ABSTAIN",)
    return decision.reason_codes + ("INSUFFICIENT_HISTORY",)


def _bars_for(
    days: tuple[tuple[dt.date, int, int], ...],
    grouped: dict[dt.date, list[SessionBar]],
) -> tuple[SessionBar, ...] | tuple[str, ...]:
    reasons: list[str] = []
    selected: list[SessionBar] = []
    for index, (day, _start, _end) in enumerate(days):
        matches = grouped.get(day, [])
        if len(matches) > 1:
            reasons.append("DUPLICATE_SESSION")
        elif not matches and index == len(days) - 1:
            reasons.append("STALE_PRIMARY")
        elif not matches:
            reasons.append("INSUFFICIENT_HISTORY")
        else:
            selected.append(matches[0])
    if reasons:
        return tuple(sorted(set(reasons)))
    return tuple(selected)


def _rank_symbol(
    symbol: str,
    intakes: Sequence[Intake],
    *,
    registry: Registry,
    as_of_utc: int,
    config: RankingConfig,
    governance_dir: Path | None = None,
) -> MoverRow:
    revision: str | None = None
    source_symbol: str | None = None
    try:
        resolved = registry.select_instrument(symbol, as_of_utc)
    except DefinitionNotEffective:
        return _abstain(
            symbol=symbol,
            source_symbol=None,
            session_date=None,
            session="unknown",
            reasons=("SYMBOL_NOT_REGISTERED",),
            revision=None,
        )
    revision = resolved.document.revision_id
    source_symbol = resolved.document.source_symbol
    skips = tuple(sorted({item.reason for item in intakes if item.reason}))
    usable = tuple(
        item for item in intakes if item.bar is not None and item.reason is None
    )
    if not usable and skips:
        return _abstain(
            symbol=symbol,
            source_symbol=source_symbol,
            session_date=None,
            session="unknown",
            reasons=skips,
            revision=revision,
            skipped_reasons=skips,
        )
    days, short_reason, session_name = _completed_days(
        registry,
        symbol,
        as_of_utc,
        _target_sessions(config),
        governance_dir,
    )
    minimum = _minimum_sessions(config)
    if len(days) < minimum:
        reason = short_reason or "INSUFFICIENT_HISTORY"
        return _abstain(
            symbol=symbol,
            source_symbol=source_symbol,
            session_date=days[-1][0] if days else None,
            session=session_name,
            reasons=(reason,),
            revision=revision,
            engine_codes=_engine_for(reason),
            skipped_reasons=skips,
        )
    window = days[-(config.novelty.window + 2) :]
    if len(window) < minimum:
        return _abstain(
            symbol=symbol,
            source_symbol=source_symbol,
            session_date=window[-1][0] if window else None,
            session=session_name,
            reasons=("INSUFFICIENT_HISTORY",),
            revision=revision,
            engine_codes=("CORE_INPUT_UNAVAILABLE",),
            skipped_reasons=skips,
        )
    visible: dict[dt.date, list[SessionBar]] = defaultdict(list)
    for item in usable:
        bar = item.bar
        if bar is None:
            continue
        try:
            ready = effective_available_utc(
                registry,
                symbol,
                bar.session_date,
                as_of_utc=as_of_utc,
                received_time_utc=bar.received_time_utc,
                caller_available_utc=bar.available_time_utc,
                governance_dir=governance_dir,
            )
        except (
            LoaderError,
            DefinitionNotEffective,
            UnverifiedFactError,
            CalendarCoverageError,
        ):
            continue
        if ready <= as_of_utc:
            visible[bar.session_date].append(bar)
    aligned = _bars_for(window, visible)
    board = window[-1][0]
    if aligned and isinstance(aligned[0], str):
        reasons = tuple(item for item in aligned if isinstance(item, str))
        return _abstain(
            symbol=symbol,
            source_symbol=source_symbol,
            session_date=board,
            session="rth",
            reasons=reasons,
            revision=revision,
            engine_codes=_engine_for_many(reasons),
            skipped_reasons=skips,
        )
    novelty = _score_returns(aligned, config)
    if novelty is not None:
        return _abstain(
            symbol=symbol,
            source_symbol=source_symbol,
            session_date=board,
            session="rth",
            reasons=novelty,
            revision=revision,
            engine_codes=_engine_for_many(novelty),
            skipped_reasons=skips,
        )
    measured = _metrics(aligned, config)
    if isinstance(measured[0], str):
        reasons = tuple(item for item in measured if isinstance(item, str))
        return _abstain(
            symbol=symbol,
            source_symbol=source_symbol,
            session_date=board,
            session="rth",
            reasons=reasons,
            revision=revision,
            engine_codes=("CORE_INPUT_UNAVAILABLE",),
            skipped_reasons=skips,
        )
    session_return, gap, move, relative, trend = measured
    return MoverRow(
        canonical_symbol=symbol,
        source_symbol=source_symbol,
        session_date=board,
        session="rth",
        tradability="active",
        precedence_code="ACTIVE",
        session_return=session_return,
        gap=gap,
        move_vs_atr=move,
        relative_volume=relative,
        trend_state=trend,
        skipped_reasons=skips,
        registry_revision=revision,
    )


def _engine_for(reason: str) -> tuple[str, ...]:
    return _engine_for_many((reason,))


def _engine_for_many(reasons: tuple[str, ...]) -> tuple[str, ...]:
    codes: list[str] = []
    if "STALE_PRIMARY" in reasons:
        codes.append("STALE_PRIMARY")
    if "OOD_ABSTAIN" in reasons:
        codes.append("OOD_ABSTAIN")
    if not codes:
        codes.append("CORE_INPUT_UNAVAILABLE")
    return tuple(codes)


def _abs_metric(value: Decimal | None) -> Decimal:
    if value is None:
        raise RankingError("active row is missing a metric")
    return abs(value)


def _with_ranks(rows: tuple[MoverRow, ...]) -> tuple[MoverRow, ...]:
    active = sorted(
        (row for row in rows if row.tradability == "active"),
        key=lambda row: (
            -_abs_metric(row.session_return),
            -_abs_metric(row.move_vs_atr),
            row.canonical_symbol,
        ),
    )
    ranked = {
        row.canonical_symbol: row.model_copy(update={"rank": index})
        for index, row in enumerate(active, start=1)
    }
    ordered = tuple(ranked.get(row.canonical_symbol, row) for row in rows)
    return tuple(sorted(ordered, key=lambda row: row.canonical_symbol))


def rank_daily_movers(
    records: Sequence[object],
    *,
    registry: Registry,
    as_of_utc: int,
    correlation_id: str,
    config: RankingConfig | None = None,
    governance_dir: Path | None = None,
) -> MoversSnapshot:
    """Rank the SPY and QQQ universe. Missing data stays missing.

    ``governance_dir`` is the directory that holds the versioned capability
    and timestamp contracts. An installed wheel has no checkout ``config/``
    beside it, so the caller supplies that directory. A missing contract
    raises ``RankingError`` and is not replaced with a built-in clock.
    """
    if type(as_of_utc) is not int or as_of_utc < 0:
        raise RankingError("as_of_utc must be a nonnegative nanosecond count")
    if not isinstance(correlation_id, str) or not correlation_id.strip():
        raise RankingError("correlation-missing")
    ranking = config or load_ranking_config()
    grouped: dict[str, list[Intake]] = {symbol: [] for symbol in MOVERS_UNIVERSE}
    unscoped: list[str] = []
    for record in records:
        parsed = intake_record(record)
        if parsed.symbol not in grouped:
            unscoped.append(parsed.reason or "UNSUPPORTED_RECORD")
            continue
        grouped[parsed.symbol].append(parsed)
    rows = tuple(
        _rank_symbol(
            symbol,
            grouped[symbol],
            registry=registry,
            as_of_utc=as_of_utc,
            config=ranking,
            governance_dir=governance_dir,
        )
        for symbol in MOVERS_UNIVERSE
    )
    ranked = _with_ranks(rows)
    revisions = tuple(
        sorted({row.registry_revision for row in ranked if row.registry_revision})
    )
    skipped = tuple(
        sorted(set(unscoped).union(*(row.skipped_reasons for row in ranked)))
    )
    draft = {
        "schema_version": "1.0.0",
        "config_sha256": ranking_config_sha256(ranking),
        "atr_period": ranking.atr_period,
        "rvol_median_sessions": ranking.rvol_median_sessions,
        "as_of_utc": as_of_utc,
        "correlation_id": correlation_id,
        "universe": list(MOVERS_UNIVERSE),
        "rows": [row.model_dump(mode="json") for row in ranked],
        "registry_revisions": list(revisions),
        "skipped_reasons": list(skipped),
    }
    digest = hashlib.sha256(canonical_payload_bytes(draft)).hexdigest()
    draft["snapshot_sha256"] = digest
    draft["snapshot_id"] = f"movers:{digest}"
    return MoversSnapshot.model_validate(draft)

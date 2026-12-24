"""Bounded quote-only SPX history/stream source; no storage or policy grants.

The caller supplies an authority check and a verified downstream consumer.
The CLI constructs them from authoritative configuration; diagnostics never
become canonical observations. All provider payloads remain in memory here.
"""

from __future__ import annotations

import datetime as dt
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from types import MappingProxyType
from typing import Protocol
from zoneinfo import ZoneInfo

from ceres_registry.timeutil import server_now_ns

from .feed import _number, vendor_update_ns
from .history import (
    HistoryFetchResult,
    ParsedKlineBar,
    decode_spx_kline_bar,
    fetch_completed_spx_5m_bars,
)
from .models import FeedError
from .samples import SpxCurrentSample

NY = ZoneInfo("America/New_York")
FIVE_MINUTES = 300_000_000_000


@dataclass(frozen=True)
class CashSession:
    day: dt.date
    opens: int
    closes: int
    evidence_ref: str

    def __post_init__(self):
        if (
            type(self.opens) is not int
            or type(self.closes) is not int
            or not 0 < self.closes - self.opens <= 86400000000000
            or (self.closes - self.opens) % FIVE_MINUTES
            or not self.evidence_ref
        ):
            raise FeedError("cash-session-invalid")

    @property
    def expected_bars(self) -> int:
        return (self.closes - self.opens) // FIVE_MINUTES

    def contains(self, bar: ParsedKlineBar) -> bool:
        # Inclusive end admits the final closing bar on a verified early-close session.
        return (
            self.opens <= bar.start_time_utc < bar.end_time_utc <= self.closes
            and (bar.end_time_utc - self.opens) % FIVE_MINUTES == 0
        )


@dataclass(frozen=True)
class SpxTick:
    event_time_utc: int
    received_time_utc: int
    price: Decimal = field(repr=False)
    raw: Mapping[str, object] = field(repr=False)


@dataclass(frozen=True)
class StreamBatch:
    completed: tuple[ParsedKlineBar, ...] = field(repr=False)
    forming: tuple[ParsedKlineBar, ...] = field(repr=False)
    tick: SpxTick | None = field(repr=False)
    received_time_utc: int
    pages: int
    raw_bars: tuple[Mapping[str, object], ...] = field(default=(), repr=False)
    latest_cache_bar: ParsedKlineBar | None = field(default=None, repr=False)


class StreamGateway(Protocol):
    def history_kline(
        self,
        code: str,
        *,
        start: str,
        end: str,
        max_count: int,
        page_req_key: object | None = None,
    ): ...
    def current(
        self,
    ) -> SpxCurrentSample: ...
    def close(self) -> None: ...


def decode_tick(
    rows: Sequence[Mapping[str, object]], received: int, max_age_ns: int
) -> SpxTick:
    if len(rows) != 1 or rows[0].get("code") != "US..SPX":
        raise FeedError("stream-quote-symbol-invalid")
    row = rows[0]
    stamp = row.get("update_time")
    if (
        stamp is None
        and isinstance(row.get("data_date"), str)
        and isinstance(row.get("data_time"), str)
    ):
        stamp = row["data_date"] + " " + row["data_time"]
    if not isinstance(stamp, str):
        raise FeedError("stream-quote-clock-invalid")
    event = vendor_update_ns(stamp)
    if not 0 <= received - event <= max_age_ns:
        raise FeedError("stream-quote-stale-or-future")
    price = _number(row.get("last_price"))
    if price <= 0:
        raise FeedError("stream-quote-price-invalid")
    return SpxTick(event, received, price, MappingProxyType(dict(row)))


def run_spx_stream(
    gateway: StreamGateway,
    *,
    start_date: dt.date,
    end_date: dt.date,
    session_for: Callable[[dt.date, int], CashSession | None],
    authorize: Callable[[int], None],
    consume: Callable[[StreamBatch], None],
    max_polls: int = 300,
    interval_seconds: float = 2,
    max_pages: int = 10,
    clock: Callable[[], int] = server_now_ns,
    sleep: Callable[[float], None] = time.sleep,
    max_quote_age_ns: int = 15_000_000_000,
) -> dict[str, int | bool]:
    """Bootstrap then stream with immutable completed-bar identities and cleanup.

    Current cache stamps are decoded under the same explicit end-stamp contract.
    A session callback must use the approved cash calendar, never option hours.
    Neither a new receipt nor a later poll may rewrite an already completed bar.
    """
    completed: dict[int, ParsedKlineBar] = {}
    accepted = polls = 0
    closed = False

    def filter_session(bar: ParsedKlineBar, now: int) -> bool:
        day = (
            dt.datetime.fromtimestamp(bar.end_time_utc / 1e9, dt.UTC)
            .astimezone(NY)
            .date()
        )
        session = session_for(day, now)
        return session is not None and session.contains(bar)

    try:
        if (
            type(max_polls) is not int
            or not 1 <= max_polls <= 10000
            or type(max_pages) is not int
            or not 1 <= max_pages <= 100
            or not 2 <= interval_seconds <= 60
            or start_date > end_date
        ):
            raise FeedError("stream-bounds-invalid")
        now = clock()
        authorize(now)

        class AuthorizedHistory:
            def history_kline(self, *args, **kwargs):
                authorize(clock())
                return gateway.history_kline(*args, **kwargs)

        history: HistoryFetchResult = fetch_completed_spx_5m_bars(
            AuthorizedHistory(),
            start_date=start_date,
            end_date=end_date,
            now_utc_ns=now,
            max_pages=max_pages,
            page_size=100,
            receipt_clock=clock,
        )
        initial = tuple(
            bar for bar in history.completed_bars if filter_session(bar, now)
        )
        forming = tuple(bar for bar in history.forming_bars if filter_session(bar, now))
        # Require every completed slot in the explicitly requested cash sessions.
        # Never infer 78 bars on an early close or turn a gap into a new sequence.
        seen = {bar.end_time_utc for bar in initial}
        requested = start_date
        while requested <= end_date:
            session = session_for(requested, clock())
            if session is not None:
                last = min(session.closes, now - 1)
                expected = set(
                    range(session.opens + FIVE_MINUTES, last + 1, FIVE_MINUTES)
                )
                if not expected.issubset(seen):
                    raise FeedError("stream-bootstrap-history-gap")
            requested += dt.timedelta(days=1)
        authorize(clock())
        consume(StreamBatch(initial, forming, None, clock(), history.pages_fetched))
        for bar in initial:
            completed[bar.end_time_utc] = bar
        accepted += len(initial)
        for poll in range(max_polls):
            now = clock()
            authorize(now)
            day = dt.datetime.fromtimestamp(now / 1e9, dt.UTC).astimezone(NY).date()
            session = session_for(day, now)
            if session is None or now > session.closes + max_quote_age_ns:
                break
            if now < session.opens:
                raise FeedError("cash-session-not-open")
            final_poll = now >= session.closes
            sample = gateway.current()
            if (
                type(sample) is not SpxCurrentSample
                or sample.quote_received_time_utc > clock()
            ):
                raise FeedError("stream-response-receipts-invalid")
            rows, quote_rows = sample.bars, sample.quotes
            bar_received = sample.bar_received_time_utc
            received = sample.quote_received_time_utc
            if len(rows) > 1000:
                raise FeedError("stream-row-bound-exceeded")
            by_end = {}
            for row in rows:
                bar = decode_spx_kline_bar(
                    row, now_utc_ns=bar_received, received_time_utc=bar_received
                )
                if not filter_session(bar, received):
                    continue
                existing = by_end.get(bar.end_time_utc)
                if existing is not None and economic_values(
                    existing
                ) != economic_values(bar):
                    raise FeedError("stream-conflicting-duplicate")
                by_end[bar.end_time_utc] = bar
            new = []
            tail = []
            for bar in sorted(by_end.values(), key=lambda value: value.end_time_utc):
                if bar.is_forming:
                    if bar.start_time_utc <= bar_received < bar.end_time_utc:
                        tail.append(bar)
                    else:
                        raise FeedError("stream-future-forming-bar")
                    continue
                old = completed.get(bar.end_time_utc)
                if old is not None:
                    if economic_values(old) != economic_values(bar):
                        raise FeedError("stream-completed-correction-refused")
                elif completed and bar.end_time_utc < max(completed):
                    raise FeedError("stream-late-gap-fill-refused")
                else:
                    new.append(bar)
            if len(tail) > 1:
                raise FeedError("stream-multiple-forming-bars")
            expected = set(
                range(
                    session.opens + FIVE_MINUTES,
                    min(session.closes, bar_received) + 1,
                    FIVE_MINUTES,
                )
            )
            available = set(completed) | {bar.end_time_utc for bar in new}
            if not expected.issubset(available):
                raise FeedError("stream-current-history-gap")
            tick = decode_tick(quote_rows, received, max_quote_age_ns)
            authorize(clock())
            consume(
                StreamBatch(
                    tuple(new),
                    tuple(tail),
                    tick,
                    received,
                    0,
                    tuple(rows),
                    max(by_end.values(), key=lambda item: item.end_time_utc)
                    if by_end
                    else None,
                )
            )
            for bar in new:
                completed[bar.end_time_utc] = bar
            accepted += len(new)
            polls += 1
            if final_poll:
                break
            if poll + 1 < max_polls:
                sleep(interval_seconds)
    finally:
        try:
            gateway.close()
            closed = True
        except Exception:
            raise FeedError("stream-cleanup-unconfirmed") from None
    return {"polls": polls, "completed_bars": accepted, "context_closed": closed}


def economic_values(bar: ParsedKlineBar):
    return (
        bar.start_time_utc,
        bar.end_time_utc,
        bar.open,
        bar.high,
        bar.low,
        bar.close,
        bar.volume,
    )

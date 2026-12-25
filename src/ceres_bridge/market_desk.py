"""Bounded synthetic market-desk fixture. This module never opens a provider."""

import datetime as dt
import math
from dataclasses import dataclass
from functools import lru_cache
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
MAX_BARS = 300
ONE_MINUTE = 60_000
START = dt.date(2026, 10, 26)
EARLY_CLOSE = dt.date(2026, 11, 27)
HOLIDAY = dt.date(2026, 11, 26)
ALL_INTERVALS = ("1m", "5m", "15m", "1h", "1D")
INTERVAL_MINUTES = {"1m": 1, "5m": 5, "15m": 15, "1h": 60}


def _time(day: dt.date, hour: int, minute: int, second: int = 0) -> int:
    stamp = dt.datetime.combine(day, dt.time(hour, minute, second), NY)
    return int(stamp.timestamp() * 1000)


AS_OF_MS = _time(EARLY_CLOSE, 12, 42, 30)


@dataclass(frozen=True)
class Instrument:
    ticker: str
    name: str
    kind: str
    venue: str
    base_cents: int
    intervals: tuple[str, ...]


INSTRUMENTS = (
    Instrument("AAPL", "Apple", "stock", "NASDAQ", 18400, ALL_INTERVALS),
    Instrument("SPY", "SPDR S&P 500 ETF", "etf", "NYSE Arca", 48800, ALL_INTERVALS),
    Instrument("SPX", "S&P 500 Index", "index", "Cboe", 492000, ("5m",)),
)


def demo_catalog() -> dict:
    return {
        "source": "synthetic",
        "session": "RTH",
        "adjustment": "unadjusted",
        "zone": "America/New_York",
        "as_of_ms": AS_OF_MS,
        "default_ticker": "SPY",
        "instruments": [
            {
                "ticker": item.ticker,
                "name": item.name,
                "kind": item.kind,
                "venue": item.venue,
                "intervals": item.intervals,
                "default_interval": "5m",
            }
            for item in INSTRUMENTS
        ],
    }


def _sessions():
    for offset in range((EARLY_CLOSE - START).days + 1):
        day = START + dt.timedelta(days=offset)
        if day.weekday() < 5 and day != HOLIDAY:
            yield (
                day,
                _time(day, 9, 30),
                _time(day, 13 if day == EARLY_CLOSE else 16, 0),
            )


def _price(instrument: Instrument, day: dt.date, minute: float) -> int:
    offset = (day - START).days
    phase = offset / 3 + minute / 26 + instrument.base_cents / 1000
    return (
        instrument.base_cents
        + round(instrument.base_cents * 0.00024 * offset)
        + round(instrument.base_cents * 0.0022 * math.sin(phase))
        + round(instrument.base_cents * 0.0004 * math.sin(minute / 4))
    )


@lru_cache(maxsize=11)
def _bars(instrument: Instrument, interval: str) -> tuple[dict, ...]:
    candles = []
    for day, opens, closes in _sessions():
        session_minutes = (closes - opens) // ONE_MINUTE
        step = session_minutes if interval == "1D" else INTERVAL_MINUTES[interval]
        for start in range(0, session_minutes, step):
            start_ms = opens + start * ONE_MINUTE
            if start_ms > AS_OF_MS:
                break
            end = min(start + step, session_minutes)
            end_ms = opens + end * ONE_MINUTE
            last_minute = min(end, (AS_OF_MS - opens) // ONE_MINUTE)
            prices = [_price(instrument, day, i) for i in range(start, last_minute + 1)]
            if end_ms > AS_OF_MS:
                prices.append(_price(instrument, day, (AS_OF_MS - opens) / ONE_MINUTE))
            wick = max(2, instrument.base_cents // 5500)
            candles.append(
                {
                    "start_ms": start_ms,
                    "end_ms": end_ms,
                    "trading_date": day.isoformat(),
                    "open": prices[0] / 100,
                    "high": (max(prices) + wick) / 100,
                    "low": (min(prices) - wick) / 100,
                    "close": prices[-1] / 100,
                    "forming": end_ms > AS_OF_MS,
                }
            )
    return tuple(candles[-MAX_BARS:])


def demo_series(ticker: str, interval: str) -> tuple[int, dict]:
    instrument = next((item for item in INSTRUMENTS if item.ticker == ticker), None)
    if instrument is None:
        return 404, {"status": "symbol-unavailable"}
    if interval not in instrument.intervals:
        return 404, {"status": "timeframe-unavailable"}
    return 200, {
        "source": "synthetic",
        "session": "RTH",
        "adjustment": "unadjusted",
        "ticker": ticker,
        "interval": interval,
        "as_of_ms": AS_OF_MS,
        "bars": _bars(instrument, interval),
    }

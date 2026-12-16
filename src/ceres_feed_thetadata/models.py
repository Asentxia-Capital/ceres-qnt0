"""In-memory free end-of-day records. Nothing here is written to disk."""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass
from decimal import Decimal
from typing import Literal

Asset = Literal["stock", "option"]
# Owner ceiling. The subscriptions page does not publish a FREE concurrency integer.
IN_FLIGHT_CEILING = 4


class LoaderError(ValueError):
    """Fail-closed refusal from the free end-of-day loader."""


@dataclass(frozen=True)
class TerminalConfig:
    max_in_flight: int
    terminal_host: str
    terminal_port: int

    def __post_init__(self) -> None:
        if (
            type(self.max_in_flight) is not int
            or not 1 <= self.max_in_flight <= IN_FLIGHT_CEILING
        ):
            raise LoaderError("in-flight-cap")

    def base_url(self) -> str:
        if self.terminal_host != "127.0.0.1":
            raise LoaderError("terminal-host-refused")
        if type(self.terminal_port) is not int or not 1 <= self.terminal_port <= 65535:
            raise LoaderError("terminal-port-refused")
        return f"http://{self.terminal_host}:{self.terminal_port}"


@dataclass(frozen=True)
class EodBar:
    """Normalized end-of-day report. NBBO quote fields are not retained."""

    asset: Asset
    session_date: dt.date
    canonical_symbol: str
    source_symbol: str
    expiration: dt.date | None
    strike: Decimal | None
    right: str | None
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    vendor_count: int
    close_utc: int
    next_rth_open_utc: int
    formula_time_utc: int
    event_time_utc: int
    provider_time_utc: int
    received_time_utc: int
    available_time_utc: int
    sequence_number: int

    def canonical_body(self) -> str:
        payload = {
            "asset": self.asset,
            "available_time_utc": self.available_time_utc,
            "canonical_symbol": self.canonical_symbol,
            "close": format(self.close, "f"),
            "close_utc": self.close_utc,
            "event_time_utc": self.event_time_utc,
            "expiration": None
            if self.expiration is None
            else self.expiration.isoformat(),
            "formula_time_utc": self.formula_time_utc,
            "high": format(self.high, "f"),
            "low": format(self.low, "f"),
            "next_rth_open_utc": self.next_rth_open_utc,
            "open": format(self.open, "f"),
            "provider_time_utc": self.provider_time_utc,
            "received_time_utc": self.received_time_utc,
            "right": self.right,
            "sequence_number": self.sequence_number,
            "session_date": self.session_date.isoformat(),
            "source_symbol": self.source_symbol,
            "strike": None if self.strike is None else format(self.strike, "f"),
            "vendor_count": self.vendor_count,
            "volume": self.volume,
        }
        return json.dumps(payload, sort_keys=True, separators=(",", ":"))

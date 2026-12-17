"""Opt-in live-alerting quotes. Strict replay and canonical events stay blocked.

The diagnostic client does not call this module. A caller must pass
``opt_in=True``. Vendor IV and greek fields on a snapshot row are not copied.
"""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Mapping
from decimal import Decimal
from typing import Literal

from pydantic import model_validator

from ceres_contracts.contracts import CeresBaseModel, ExactDecimal, NanosecondTimestamp
from ceres_registry.timeutil import source_clock_status

from .feed import FeedError, _number, vendor_update_ns
from .models import INDEX_CODES

_SPXW_CODE = re.compile(r"US\.SPXW(\d{2})(\d{2})(\d{2})([CP])(\d+)\Z")


class LiveAlertingQuote(CeresBaseModel):
    """One SPX or SPXW snapshot admitted for live alerting only."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    canonical_symbol: Literal["SPX", "SPXW"]
    source: Literal["moomoo"] = "moomoo"
    vendor_update_time_utc: NanosecondTimestamp
    source_time_utc: NanosecondTimestamp
    received_time_utc: NanosecondTimestamp
    timestamp_origin: Literal["source_unknown"] = "source_unknown"
    admission: Literal["live-alerting-only"] = "live-alerting-only"
    strict_replay_eligible: Literal[False] = False
    canonical_admission: Literal["blocked"] = "blocked"
    market_event: None = None
    last_price: ExactDecimal | None = None
    bid_price: ExactDecimal | None = None
    ask_price: ExactDecimal | None = None
    strike: ExactDecimal | None = None
    right: Literal["call", "put"] | None = None
    expiration: dt.date | None = None

    @model_validator(mode="after")
    def validate_quote(self) -> LiveAlertingQuote:
        if self.source_time_utc != self.vendor_update_time_utc:
            raise ValueError("source time is the vendor update time")
        if self.canonical_symbol == "SPX":
            if self.last_price is None or self.last_price <= 0:
                raise ValueError("SPX admission needs a positive last price")
            if any(
                value is not None
                for value in (
                    self.bid_price,
                    self.ask_price,
                    self.strike,
                    self.right,
                    self.expiration,
                )
            ):
                raise ValueError("SPX admission carries the index price only")
        elif (
            self.last_price is not None
            or self.bid_price is None
            or self.ask_price is None
            or self.strike is None
            or self.right is None
            or self.expiration is None
            or self.bid_price <= 0
            or self.ask_price < self.bid_price
            or self.strike <= 0
        ):
            raise ValueError("SPXW admission needs a usable two-sided quote")
        return self


def _spxw_code(code: str) -> tuple[dt.date, Literal["call", "put"], Decimal] | None:
    matched = _SPXW_CODE.fullmatch(code)
    if matched is None:
        return None
    year, month, day, right, scaled = matched.groups()
    try:
        expiration = dt.date(2000 + int(year), int(month), int(day))
    except ValueError:
        return None
    strike = Decimal(scaled) / Decimal(1000)
    if strike <= 0:
        return None
    side: Literal["call", "put"] = "call" if right == "C" else "put"
    return expiration, side, strike


def admit_live_alerting_snapshot(
    row: Mapping[str, object],
    *,
    received_time_utc: int,
    opt_in: bool = False,
) -> LiveAlertingQuote:
    """Admit one live SPX or SPXW snapshot. Default ``opt_in`` refuses."""
    if opt_in is not True:
        raise FeedError("live-alerting-opt-in-required")
    if not isinstance(row, Mapping):
        raise FeedError("snapshot-malformed")
    if type(received_time_utc) is not int or not 0 <= received_time_utc < 2**63:
        raise FeedError("invalid-receipt-time")
    code = row.get("code")
    if not isinstance(code, str):
        raise FeedError("snapshot-malformed")
    updated = vendor_update_ns(row.get("update_time"))
    clock = source_clock_status(updated)
    if clock == "clock-skew":
        raise FeedError("vendor-time-in-future")
    if clock == "stale-feed":
        raise FeedError("vendor-time-stale")
    if code in INDEX_CODES:
        if INDEX_CODES[code] != "SPX":
            raise FeedError("symbol-not-supported")
        price = _number(row.get("last_price"))
        if price <= 0:
            raise FeedError("quote-unusable")
        return LiveAlertingQuote(
            canonical_symbol="SPX",
            vendor_update_time_utc=updated,
            source_time_utc=updated,
            received_time_utc=received_time_utc,
            last_price=price,
        )
    parsed = _spxw_code(code)
    if parsed is None:
        raise FeedError("symbol-not-supported")
    expiration, right, strike = parsed
    if row.get("option_valid") is False:
        raise FeedError("quote-unusable")
    bid = _number(row.get("bid_price"))
    ask = _number(row.get("ask_price"))
    if bid <= 0 or ask < bid:
        raise FeedError("quote-unusable")
    return LiveAlertingQuote(
        canonical_symbol="SPXW",
        vendor_update_time_utc=updated,
        source_time_utc=updated,
        received_time_utc=received_time_utc,
        bid_price=bid,
        ask_price=ask,
        strike=strike,
        right=right,
        expiration=expiration,
    )

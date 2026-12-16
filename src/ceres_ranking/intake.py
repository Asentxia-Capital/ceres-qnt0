"""Turn loader bars and stored records into stock session bars.

Option prices are refused before any strike or right is copied.
"""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass
from decimal import Decimal

from pydantic import ValidationError

from ceres_contracts.storage_contracts import StorageRecord
from ceres_feed_thetadata.models import EodBar

from .models import SessionBar

_PRICE_FIELDS = ("open", "high", "low", "close")
_TIME_FIELDS = (
    "event_time_utc",
    "provider_time_utc",
    "received_time_utc",
    "available_time_utc",
)


@dataclass(frozen=True)
class Intake:
    symbol: str
    bar: SessionBar | None = None
    reason: str | None = None


def _price(value: object) -> Decimal | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = Decimal(value)
    except ArithmeticError:
        return None
    if not parsed.is_finite():
        return None
    return parsed


def _volume(value: object) -> Decimal | None:
    if isinstance(value, bool) or isinstance(value, float):
        return None
    if type(value) is int:
        return Decimal(value)
    if isinstance(value, str):
        return _price(value)
    return None


def _timestamp(value: object) -> int | None:
    if type(value) is not int or value < 0:
        return None
    return value


def _option_marked(payload: dict[str, object]) -> bool:
    asset = payload.get("asset")
    if asset not in {None, "stock"}:
        return True
    for field in ("strike", "right", "expiration"):
        if payload.get(field) not in {None, ""}:
            return True
    return False


def _from_fields(payload: dict[str, object], source: str) -> Intake:
    symbol = payload.get("canonical_symbol")
    if not isinstance(symbol, str) or not symbol:
        return Intake(symbol="", reason="VALUE_BODY_INCOMPLETE")
    if _option_marked(payload):
        return Intake(symbol=symbol, reason="OPTION_INPUT_REFUSED")
    source_symbol = payload.get("source_symbol")
    session_text = payload.get("session_date")
    if not isinstance(source_symbol, str) or not isinstance(session_text, str):
        return Intake(symbol=symbol, reason="VALUE_BODY_INCOMPLETE")
    try:
        session_date = dt.date.fromisoformat(session_text)
    except ValueError:
        return Intake(symbol=symbol, reason="VALUE_BODY_INCOMPLETE")
    prices = {name: _price(payload.get(name)) for name in _PRICE_FIELDS}
    volume = _volume(payload.get("volume"))
    times = {name: _timestamp(payload.get(name)) for name in _TIME_FIELDS}
    sequence = payload.get("sequence_number", 0)
    if (
        any(value is None for value in prices.values())
        or volume is None
        or any(value is None for value in times.values())
        or type(sequence) is not int
        or sequence < 0
    ):
        return Intake(symbol=symbol, reason="VALUE_BODY_INCOMPLETE")
    try:
        bar = SessionBar(
            canonical_symbol=symbol,
            source_symbol=source_symbol,
            session_date=session_date,
            open=prices["open"],
            high=prices["high"],
            low=prices["low"],
            close=prices["close"],
            volume=volume,
            event_time_utc=times["event_time_utc"],
            provider_time_utc=times["provider_time_utc"],
            received_time_utc=times["received_time_utc"],
            available_time_utc=times["available_time_utc"],
            sequence_number=sequence,
            source=source,
        )
    except ValidationError:
        return Intake(symbol=symbol, reason="OHLC_INVALID")
    return Intake(symbol=symbol, bar=bar)


def intake_eod_bar(bar: EodBar) -> Intake:
    """Accept one free-loader stock bar. An option bar is refused unread."""
    if bar.asset != "stock":
        return Intake(symbol=bar.canonical_symbol, reason="OPTION_INPUT_REFUSED")
    return _from_fields(
        {
            "asset": bar.asset,
            "canonical_symbol": bar.canonical_symbol,
            "source_symbol": bar.source_symbol,
            "session_date": bar.session_date.isoformat(),
            "open": format(bar.open, "f"),
            "high": format(bar.high, "f"),
            "low": format(bar.low, "f"),
            "close": format(bar.close, "f"),
            "volume": bar.volume,
            "event_time_utc": bar.event_time_utc,
            "provider_time_utc": bar.provider_time_utc,
            "received_time_utc": bar.received_time_utc,
            "available_time_utc": bar.available_time_utc,
            "sequence_number": bar.sequence_number,
        },
        "thetadata",
    )


def intake_storage_record(record: StorageRecord) -> Intake:
    """Read a stored value body. The envelope alone has no prices."""
    claimed = record.canonical_symbol or ""
    if record.value_body_json is None:
        return Intake(symbol=claimed, reason="VALUE_BODY_MISSING")
    try:
        payload = json.loads(record.value_body_json)
    except json.JSONDecodeError:
        return Intake(symbol=claimed, reason="VALUE_BODY_INCOMPLETE")
    if not isinstance(payload, dict):
        return Intake(symbol=claimed, reason="VALUE_BODY_INCOMPLETE")
    parsed = _from_fields(payload, record.source)
    if parsed.reason == "OPTION_INPUT_REFUSED":
        return Intake(symbol=claimed or parsed.symbol, reason=parsed.reason)
    if (
        parsed.bar is not None
        and record.canonical_symbol is not None
        and record.canonical_symbol != parsed.bar.canonical_symbol
    ):
        return Intake(symbol=record.canonical_symbol, reason="SYMBOL_MISMATCH")
    if parsed.symbol == "" and claimed:
        return Intake(symbol=claimed, reason=parsed.reason)
    if (
        parsed.bar is not None
        and record.available_time_utc > parsed.bar.available_time_utc
    ):
        # Replay admits a stored record at the envelope time. A later envelope
        # cutoff must not be replaced by the earlier value-body stamp.
        return Intake(
            symbol=parsed.symbol,
            bar=parsed.bar.model_copy(
                update={"available_time_utc": record.available_time_utc}
            ),
        )
    return parsed


def intake_session_bar(bar: SessionBar) -> Intake:
    return Intake(symbol=bar.canonical_symbol, bar=bar)


def intake_record(record: object) -> Intake:
    if isinstance(record, SessionBar):
        return intake_session_bar(record)
    if isinstance(record, EodBar):
        return intake_eod_bar(record)
    if isinstance(record, StorageRecord):
        return intake_storage_record(record)
    return Intake(symbol="", reason="UNSUPPORTED_RECORD")

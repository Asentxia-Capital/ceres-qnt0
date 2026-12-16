"""Deterministic fill-side tags. Premium size does not add votes."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from decimal import Decimal

from pydantic import ValidationError

from ceres_contracts.contracts import parse_exact_decimal

from .errors import FlowError
from .models import AlertTag, DirectionScore
from .timeutil import require_ns, vendor_time_ns

_MAX_NS = 2**63 - 1

_ID_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-"


def score_flow_payload(
    payload: object,
    *,
    as_of_utc: int,
    availability_delay_ns: int,
    requested_ticker: str,
) -> DirectionScore:
    """Score one vendor page. Availability delay and `as_of_utc` are injected."""
    as_of = require_ns(as_of_utc)
    delay = require_ns(availability_delay_ns)
    if not isinstance(payload, Mapping):
        raise FlowError("invalid-payload")
    rows = payload.get("data")
    if not isinstance(rows, list):
        raise FlowError("invalid-payload")
    scored: list[AlertTag] = []
    malformed = 0
    excluded = 0
    excluded_ticker = 0
    for row in rows:
        try:
            scored.append(
                classify_alert(
                    row,
                    as_of_utc=as_of,
                    availability_delay_ns=delay,
                    requested_ticker=requested_ticker,
                )
            )
        except FlowError as error:
            if error.code == "malformed":
                malformed += 1
            elif error.code == "excluded":
                excluded += 1
            elif error.code == "excluded-ticker":
                excluded_ticker += 1
            else:
                raise
        except ValidationError:
            malformed += 1
    _reject_duplicate_ids(scored)
    bullish = sum(1 for tag in scored if tag.sign == 1)
    bearish = sum(1 for tag in scored if tag.sign == -1)
    unclassified = sum(1 for tag in scored if tag.sign == 0)
    if bullish == 0 and bearish == 0 and unclassified == 0:
        direction = "insufficient"
    elif bullish == 0 and bearish == 0:
        direction = "unclassified"
    elif bearish == 0:
        direction = "bullish-tagged"
    elif bullish == 0:
        direction = "bearish-tagged"
    else:
        direction = "mixed"
    return DirectionScore(
        as_of_utc=as_of,
        direction=direction,
        bullish_count=bullish,
        bearish_count=bearish,
        unclassified_count=unclassified,
        excluded_after_as_of_count=excluded,
        excluded_ticker_count=excluded_ticker,
        malformed_count=malformed,
        net_sign=bullish - bearish,
        input_sha256=_inputs_sha256(scored),
    )


def classify_alert(
    alert: object,
    *,
    as_of_utc: int,
    availability_delay_ns: int,
    requested_ticker: str | None = None,
) -> AlertTag:
    """Tag one alert. It votes only after the injected availability delay."""
    as_of = require_ns(as_of_utc)
    delay = require_ns(availability_delay_ns)
    if not isinstance(alert, Mapping):
        raise FlowError("malformed")
    vendor_time = _vendor_time(alert.get("created_at"))
    if delay > _MAX_NS - vendor_time or vendor_time + delay > as_of:
        raise FlowError("excluded")
    right = alert.get("type")
    if right not in ("call", "put"):
        raise FlowError("malformed")
    multileg = alert.get("has_multileg")
    if type(multileg) is not bool:
        raise FlowError("malformed")
    ticker = _symbol(alert.get("ticker"), 6)
    if requested_ticker is not None and ticker != requested_ticker:
        raise FlowError("excluded-ticker")
    chain = _token(alert.get("option_chain"), 64)
    ask = _premium(alert.get("total_ask_side_prem"))
    bid = _premium(alert.get("total_bid_side_prem"))
    alert_id = _alert_id(alert, ticker, chain, right, vendor_time, ask, bid)
    sign, label, fill_side = _sign(right, multileg, ask, bid)
    return AlertTag(
        alert_id=alert_id,
        ticker=ticker,
        option_chain=chain,
        right=right,
        vendor_time_utc=vendor_time,
        ask_side_premium=ask,
        bid_side_premium=bid,
        multileg=multileg,
        sign=sign,
        label=label,
        fill_side=fill_side,
    )


def _vendor_time(value: object) -> int:
    if type(value) is not str:
        raise FlowError("malformed")
    try:
        return vendor_time_ns(value)
    except FlowError as error:
        if error.code == "vendor-time":
            raise FlowError("malformed") from None
        raise


def _sign(
    right: str, multileg: bool, ask: Decimal, bid: Decimal
) -> tuple[int, str, str]:
    if multileg or ask == bid:
        return 0, "unclassified", "unclassified"
    if ask > bid:
        if right == "call":
            return 1, "call-ask", "ask"
        return -1, "put-ask", "ask"
    if right == "call":
        return -1, "call-bid", "bid"
    return 1, "put-bid", "bid"


def _premium(value: object) -> Decimal:
    # The flow-alert example quotes side premiums. An untyped schema ref is
    # not evidence that a JSON number is exact, so only decimal strings count.
    if type(value) is not str:
        raise FlowError("malformed")
    try:
        parsed = parse_exact_decimal(value)
    except ValueError:
        raise FlowError("malformed") from None
    if parsed < 0:
        raise FlowError("malformed")
    return parsed


def _symbol(value: object, limit: int) -> str:
    if (
        type(value) is not str
        or not value.isascii()
        or not value.isalpha()
        or not value.isupper()
        or not 1 <= len(value) <= limit
    ):
        raise FlowError("malformed")
    return value


def _token(value: object, limit: int) -> str:
    if type(value) is not str or not 1 <= len(value) <= limit:
        raise FlowError("malformed")
    if any(char not in _ID_ALPHABET for char in value):
        raise FlowError("malformed")
    return value


def _alert_id(
    alert: Mapping[str, object],
    ticker: str,
    chain: str,
    right: str,
    vendor_time: int,
    ask: Decimal,
    bid: Decimal,
) -> str:
    if "id" not in alert:
        return _derived_id(ticker, chain, right, vendor_time, ask, bid)
    return _token(alert["id"], 80)


def _derived_id(
    ticker: str,
    chain: str,
    right: str,
    vendor_time: int,
    ask: Decimal,
    bid: Decimal,
) -> str:
    payload = {
        "ask_side_premium": str(ask),
        "bid_side_premium": str(bid),
        "option_chain": chain,
        "right": right,
        "ticker": ticker,
        "vendor_time_utc": vendor_time,
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("ascii")
    return hashlib.sha256(raw).hexdigest()


def _reject_duplicate_ids(tags: list[AlertTag]) -> None:
    ordered = sorted(tags, key=lambda tag: tag.alert_id)
    for previous, current in zip(ordered, ordered[1:], strict=False):
        if previous.alert_id == current.alert_id:
            raise FlowError("duplicate-alert")


def _inputs_sha256(tags: list[AlertTag]) -> str:
    ordered = sorted(tags, key=lambda tag: (tag.vendor_time_utc, tag.alert_id))
    rows = [tag.model_dump(mode="json") for tag in ordered]
    raw = json.dumps(rows, sort_keys=True, separators=(",", ":")).encode("ascii")
    return hashlib.sha256(raw).hexdigest()

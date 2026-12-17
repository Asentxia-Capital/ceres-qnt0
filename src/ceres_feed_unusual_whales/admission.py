"""Offline Unusual Whales admission. This module does not open a connection."""

from __future__ import annotations

import threading
from typing import NamedTuple

from ceres_contracts.provider_governance import (
    APPROVED_VERIFICATION_STATUSES,
    EOD_SOURCE_ROLES,
    EntitlementRegistry,
    ProviderEntitlement,
    ProviderTimestampContract,
    SourceCapabilityMatrix,
    SourceCapabilityRow,
    TimestampContractRegistry,
    require_registered_source,
)

from .errors import FlowError
from .models import FlowConfig
from .timeutil import require_ns

_NS_PER_SECOND = 1_000_000_000
_MAX_NS = 2**63 - 1

_TICKET_LOCK = threading.Lock()
_LIVE_TICKETS: dict[int, int] = {}
_NEXT_TICKET = 0


class _AdmissionTicket:
    """One private read token. A copy has a different identity and is refused."""

    __slots__ = ("_id",)

    def __init__(self, ticket_id: int) -> None:
        self._id = ticket_id


class AdmittedRead(NamedTuple):
    delay_ns: int
    ticket: _AdmissionTicket


def _mint_ticket() -> _AdmissionTicket:
    global _NEXT_TICKET
    with _TICKET_LOCK:
        _NEXT_TICKET += 1
        ticket = _AdmissionTicket(_NEXT_TICKET)
        _LIVE_TICKETS[ticket._id] = id(ticket)
    return ticket


def _consume_ticket(admitted: object) -> None:
    if type(admitted) is not _AdmissionTicket:
        raise FlowError("not-admitted")
    with _TICKET_LOCK:
        if _LIVE_TICKETS.get(admitted._id) != id(admitted):
            raise FlowError("not-admitted")
        del _LIVE_TICKETS[admitted._id]


def _retire_ticket(admitted: object) -> None:
    if type(admitted) is not _AdmissionTicket:
        return
    with _TICKET_LOCK:
        if _LIVE_TICKETS.get(admitted._id) == id(admitted):
            del _LIVE_TICKETS[admitted._id]


def admit_read(
    config: FlowConfig,
    capabilities: SourceCapabilityMatrix,
    entitlements: EntitlementRegistry,
    timestamps: TimestampContractRegistry,
    *,
    as_of_utc: int,
    ticker: str,
    newer_than_utc: int | None = None,
    older_than_utc: int | None = None,
) -> AdmittedRead:
    """Refuse before a credential load. Mint one single-use read token."""
    as_of = require_ns(as_of_utc)
    if config.enabled is not True:
        raise FlowError("source-disabled")
    try:
        row = require_registered_source("unusual-whales", capabilities)
    except ValueError:
        raise FlowError("source-not-enabled") from None
    if not row.evaluated_at_utc <= as_of < row.expires_at_utc:
        raise FlowError("source-not-effective")
    matches = [
        record for record in entitlements.records if record.source == "unusual-whales"
    ]
    if len(matches) != 1:
        raise FlowError("entitlement-missing")
    record = matches[0]
    if record.entitlement_policy != row.entitlement_policy:
        raise FlowError("entitlement-mismatch")
    if record.redistribution_right != "denied":
        raise FlowError("redistribution-not-denied")
    if not record.allows_storage(as_of) or not _payload_allowed(record, as_of):
        raise FlowError("entitlement-denied")
    if not record.allows_display(as_of):
        raise FlowError("display-denied")
    if record.delivery_mode == "unknown":
        raise FlowError("delivery-mode-unknown")
    if record.live_history_schema_consistent == "unknown":
        raise FlowError("schema-consistency-unknown")
    if record.live_history_schema_consistent != "yes":
        raise FlowError("schema-consistency-refused")
    if ticker not in config.tickers:
        raise FlowError("ticker-not-allowlisted")
    delay_ns = _availability_delay_ns(row, record, timestamps, ticker, as_of)
    _check_window(config, newer_than_utc, older_than_utc, as_of)
    return AdmittedRead(delay_ns, _mint_ticket())


def admitted_delay_ns(
    config: FlowConfig,
    capabilities: SourceCapabilityMatrix,
    entitlements: EntitlementRegistry,
    timestamps: TimestampContractRegistry,
    *,
    as_of_utc: int,
    ticker: str,
) -> int:
    """Return the contract delay and release the single-use token."""
    admitted = admit_read(
        config,
        capabilities,
        entitlements,
        timestamps,
        as_of_utc=as_of_utc,
        ticker=ticker,
    )
    _retire_ticket(admitted.ticket)
    return admitted.delay_ns


def _check_window(
    config: FlowConfig,
    newer_than_utc: int | None,
    older_than_utc: int | None,
    as_of_utc: int,
) -> None:
    if newer_than_utc is None and older_than_utc is None:
        return
    if newer_than_utc is None or older_than_utc is None:
        raise FlowError("history-window-incomplete")
    newer = require_ns(newer_than_utc)
    older = require_ns(older_than_utc)
    if newer >= older:
        raise FlowError("history-window-rejected")
    if older > as_of_utc:
        raise FlowError("history-window-lookahead")
    if config.history_max_window_ns is None:
        raise FlowError("history-window-unconfigured")
    if older - newer > config.history_max_window_ns:
        raise FlowError("history-window-rejected")


def _availability_delay_ns(
    row: SourceCapabilityRow,
    record: ProviderEntitlement,
    timestamps: TimestampContractRegistry,
    ticker: str,
    as_of_utc: int,
) -> int:
    instrument = ticker.lower()
    feeds = [feed for feed in row.feeds if feed.instrument == instrument]
    if len(feeds) != 1:
        raise FlowError("source-use-contradiction")
    feed = feeds[0]
    _require_matching_use(row, record, feed.freshness, feed.delay_seconds)
    matches = [
        contract
        for contract in timestamps.contracts
        if contract.source == "unusual-whales"
        and _record_matches(contract.record_type, instrument)
    ]
    if not matches:
        raise FlowError("timestamp-contract-missing")
    if len(matches) != 1:
        raise FlowError("timestamp-contract-ambiguous")
    return _contract_delay_ns(matches[0], feed.delay_seconds, as_of_utc)


def _require_matching_use(
    row: SourceCapabilityRow,
    record: ProviderEntitlement,
    freshness: str,
    delay_seconds: int,
) -> None:
    """This read is an intraday flow page. Delayed or end-of-day rows must match."""
    if row.intraday is not True or row.role in EOD_SOURCE_ROLES:
        raise FlowError("source-use-contradiction")
    if freshness in {"end-of-day", "unavailable"}:
        raise FlowError("source-use-contradiction")
    if freshness == "live":
        if record.delivery_mode != "live" or delay_seconds != 0:
            raise FlowError("source-use-contradiction")
        return
    if freshness == "delayed" and record.delivery_mode in {"delayed", "mixed"}:
        if record.delivery_mode == "delayed" and record.delay_seconds != delay_seconds:
            raise FlowError("source-use-contradiction")
        return
    raise FlowError("source-use-contradiction")


def _record_matches(record_type: str, instrument: str) -> bool:
    return record_type == instrument or record_type.startswith(f"{instrument}-")


def _contract_delay_ns(
    contract: ProviderTimestampContract,
    feed_delay_seconds: int,
    as_of_utc: int,
) -> int:
    if not contract.reviewed_at_utc <= as_of_utc < contract.expires_at_utc:
        raise FlowError("timestamp-contract-missing")
    if contract.verification_status not in APPROVED_VERIFICATION_STATUSES:
        raise FlowError("timestamp-contract-unverified")
    available = next(
        (
            item
            for item in contract.mappings
            if item.canonical_field == "available_time_utc"
        ),
        None,
    )
    if (
        available is None
        or available.mapping_kind != "source-field"
        or available.source_field != "created_at"
        or contract.availability_delay_seconds != feed_delay_seconds
    ):
        raise FlowError("availability-undefined")
    delay = contract.availability_delay_seconds
    if type(delay) is not int or delay < 0:
        raise FlowError("availability-undefined")
    nanos = delay * _NS_PER_SECOND
    if nanos > _MAX_NS:
        raise FlowError("availability-undefined")
    return nanos


def _payload_allowed(record: ProviderEntitlement, as_of_utc: int) -> bool:
    return (
        record.provider_payload_right == "allowed"
        and record.verification_status in APPROVED_VERIFICATION_STATUSES
        and record.reviewed_at_utc <= as_of_utc < record.expires_at_utc
    )

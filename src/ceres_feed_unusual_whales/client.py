"""Read-only flow-alert client. Admission fails closed before any socket."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import NamedTuple, Protocol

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
from .models import DirectionScore, FlowConfig
from .pacing import PROCESS_IN_FLIGHT, InFlightGate, RequestBudget
from .score import score_flow_payload
from .secrets import load_credential
from .timeutil import format_unix_ms, require_ns

_NS_PER_SECOND = 1_000_000_000
_MAX_NS = 2**63 - 1

_HOST = "api.unusualwhales.com"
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


class PreparedGet(NamedTuple):
    method: str
    url: str
    headers: tuple[tuple[str, str], ...]
    timeout_seconds: int
    max_bytes: int

    def __repr__(self) -> str:
        headers = tuple(
            (name, "<redacted>") if name.lower() == "authorization" else (name, value)
            for name, value in self.headers
        )
        return (
            f"PreparedGet(method={self.method!r}, url={self.url!r}, "
            f"headers={headers!r}, timeout_seconds={self.timeout_seconds!r}, "
            f"max_bytes={self.max_bytes!r})"
        )


class TransportResult(Protocol):
    status: int
    body: bytes


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        raise FlowError("request-failed")


class UrllibTransport:
    """One GET through the standard library. Redirects are refused."""

    def __init__(self, opener: Callable[..., object] | None = None) -> None:
        self._opener = opener

    def open(
        self, prepared: PreparedGet, *, admitted: object = None
    ) -> TransportResult:
        _consume_ticket(admitted)
        opener = self._opener or urllib.request.build_opener(_NoRedirect()).open
        request = urllib.request.Request(
            prepared.url,
            headers=dict(prepared.headers),
            method="GET",
        )
        try:
            with opener(request, timeout=prepared.timeout_seconds) as response:
                status = int(response.status)
                body = response.read(prepared.max_bytes + 1)
        except FlowError:
            raise
        except urllib.error.HTTPError as error:
            status = int(error.code)
            try:
                body = error.read(prepared.max_bytes + 1)
            except Exception:
                body = b""
        except Exception:
            raise FlowError("request-failed") from None
        if type(body) is not bytes:
            raise FlowError("request-failed")
        return _Body(status, body)


class _Body:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self.body = body


def assert_official_url(url: str) -> None:
    parts = urllib.parse.urlsplit(url)
    if (
        parts.scheme != "https"
        or parts.hostname != _HOST
        or parts.username
        or parts.password
        or parts.fragment
    ):
        raise FlowError("host-refused")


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


class FlowClient:
    """One disabled-by-default reader. A fake transport never leaves the process."""

    def __init__(
        self,
        *,
        config: FlowConfig,
        capabilities: SourceCapabilityMatrix,
        entitlements: EntitlementRegistry,
        timestamps: TimestampContractRegistry,
        transport: Callable[[PreparedGet], TransportResult] | None = None,
    ) -> None:
        self._config = config
        self._capabilities = capabilities
        self._entitlements = entitlements
        self._timestamps = timestamps
        self._transport = transport
        self._gate = InFlightGate(config.max_in_flight)
        self._budget = RequestBudget(config.max_requests_per_run)

    def read_alerts(
        self,
        *,
        as_of_utc: int,
        ticker: str,
        environ: Mapping[str, str],
        credential_file: Path | None = None,
        newer_than_utc: int | None = None,
        older_than_utc: int | None = None,
    ) -> DirectionScore:
        admitted = admit_read(
            self._config,
            self._capabilities,
            self._entitlements,
            self._timestamps,
            as_of_utc=as_of_utc,
            ticker=ticker,
            newer_than_utc=newer_than_utc,
            older_than_utc=older_than_utc,
        )
        try:
            delay_ns = admitted.delay_ns
            secret = load_credential(self._config.api_key_env, environ, credential_file)
            url = _flow_url(
                self._config,
                ticker,
                newer_than_utc,
                older_than_utc,
            )
            assert_official_url(url)
            if secret and secret in url:
                raise FlowError("request-failed")
            prepared = PreparedGet(
                "GET",
                url,
                (
                    ("Accept", "application/json"),
                    ("Authorization", "Bearer " + secret),
                ),
                self._config.timeout_seconds,
                self._config.max_response_bytes,
            )
            with PROCESS_IN_FLIGHT, self._gate:
                self._budget.reserve()
                try:
                    if self._transport is None:
                        response = UrllibTransport().open(
                            prepared, admitted=admitted.ticket
                        )
                    else:
                        response = self._transport(prepared)
                except FlowError:
                    raise
                except Exception:
                    raise FlowError("request-failed") from None
            return _interpret(
                response,
                as_of_utc,
                self._config.max_response_bytes,
                delay_ns,
                ticker,
            )
        finally:
            _retire_ticket(admitted.ticket)


def _flow_url(
    config: FlowConfig,
    ticker: str,
    newer_than_utc: int | None,
    older_than_utc: int | None,
) -> str:
    pairs = [
        ("limit", str(config.response_limit)),
        ("ticker_symbol", ticker),
    ]
    if newer_than_utc is not None:
        pairs.append(("newer_than", str(format_unix_ms(newer_than_utc))))
    if older_than_utc is not None:
        pairs.append(("older_than", str(format_unix_ms(older_than_utc))))
    pairs.sort()
    query = urllib.parse.urlencode(pairs)
    return f"{config.base_url}{config.flow_alerts_path}?{query}"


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


def _interpret(
    response: TransportResult,
    as_of_utc: int,
    max_bytes: int,
    availability_delay_ns: int,
    ticker: str,
) -> DirectionScore:
    body = response.body
    status = response.status
    if type(body) is not bytes or type(status) is not int or len(body) > max_bytes:
        raise FlowError("invalid-payload")
    if status == 401:
        raise FlowError("auth-rejected")
    if status == 403:
        raise FlowError("endpoint-forbidden")
    if status == 429:
        raise FlowError(_limit_code(body))
    if status != 200:
        raise FlowError("request-failed")
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise FlowError("invalid-payload") from None
    return score_flow_payload(
        payload,
        as_of_utc=as_of_utc,
        availability_delay_ns=availability_delay_ns,
        requested_ticker=ticker,
    )


def _limit_code(body: bytes) -> str:
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return "request-failed"
    if not isinstance(payload, dict):
        return "request-failed"
    code = payload.get("code")
    if code == "concurrent_limit_exceeded":
        return "concurrent-cap"
    if code == "daily_request_limit_hit":
        return "request-cap"
    return "request-failed"

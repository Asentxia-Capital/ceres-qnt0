"""Read-only flow-alert client. Admission fails closed before any socket."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import NamedTuple, Protocol

from ceres_contracts.provider_governance import (
    APPROVED_VERIFICATION_STATUSES,
    EntitlementRegistry,
    ProviderEntitlement,
    SourceCapabilityMatrix,
    require_registered_source,
)

from .errors import FlowError
from .models import DirectionScore, FlowConfig
from .pacing import InFlightGate, RequestBudget
from .score import score_flow_payload
from .secrets import load_credential
from .timeutil import format_unix_ms, require_ns

_HOST = "api.unusualwhales.com"


class PreparedGet(NamedTuple):
    method: str
    url: str
    headers: tuple[tuple[str, str], ...]
    timeout_seconds: int
    max_bytes: int


class TransportResult(Protocol):
    status: int
    body: bytes


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        raise FlowError("request-failed")


class UrllibTransport:
    """One GET through the standard library. Redirects are refused."""

    def __init__(self, opener: Callable[..., object] | None = None) -> None:
        self._open = opener or urllib.request.build_opener(_NoRedirect()).open

    def open(self, prepared: PreparedGet) -> TransportResult:
        request = urllib.request.Request(
            prepared.url,
            headers=dict(prepared.headers),
            method="GET",
        )
        try:
            with self._open(request, timeout=prepared.timeout_seconds) as response:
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
    *,
    as_of_utc: int,
    ticker: str,
    newer_than_utc: int | None = None,
    older_than_utc: int | None = None,
) -> None:
    """Refuse unless config, registry, rights, ticker, and window all pass."""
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
    if ticker not in config.tickers:
        raise FlowError("ticker-not-allowlisted")
    _check_window(config, newer_than_utc, older_than_utc)


class FlowClient:
    """One disabled-by-default reader. A fake transport never leaves the process."""

    def __init__(
        self,
        *,
        config: FlowConfig,
        capabilities: SourceCapabilityMatrix,
        entitlements: EntitlementRegistry,
        transport: Callable[[PreparedGet], TransportResult] | None = None,
    ) -> None:
        self._config = config
        self._capabilities = capabilities
        self._entitlements = entitlements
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
        admit_read(
            self._config,
            self._capabilities,
            self._entitlements,
            as_of_utc=as_of_utc,
            ticker=ticker,
            newer_than_utc=newer_than_utc,
            older_than_utc=older_than_utc,
        )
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
        transport = self._transport or UrllibTransport().open
        with self._gate:
            self._budget.reserve()
            try:
                response = transport(prepared)
            except FlowError:
                raise
            except Exception:
                raise FlowError("request-failed") from None
        return _interpret(response, as_of_utc, self._config.max_response_bytes)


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
) -> None:
    if newer_than_utc is None and older_than_utc is None:
        return
    if newer_than_utc is None or older_than_utc is None:
        raise FlowError("history-window-incomplete")
    newer = require_ns(newer_than_utc)
    older = require_ns(older_than_utc)
    if newer >= older:
        raise FlowError("history-window-rejected")
    if config.history_max_window_ns is None:
        raise FlowError("history-window-unconfigured")
    if older - newer > config.history_max_window_ns:
        raise FlowError("history-window-rejected")


def _payload_allowed(record: ProviderEntitlement, as_of_utc: int) -> bool:
    return (
        record.provider_payload_right == "allowed"
        and record.verification_status in APPROVED_VERIFICATION_STATUSES
        and record.reviewed_at_utc <= as_of_utc < record.expires_at_utc
    )


def _interpret(
    response: TransportResult, as_of_utc: int, max_bytes: int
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
    return score_flow_payload(payload, as_of_utc=as_of_utc)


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

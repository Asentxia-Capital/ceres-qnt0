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
    EntitlementRegistry,
    SourceCapabilityMatrix,
    TimestampContractRegistry,
)

from .admission import _LIVE_TICKETS as _LIVE_TICKETS
from .admission import _consume_ticket, _retire_ticket, admit_read
from .errors import FlowError
from .models import DirectionScore, FlowConfig
from .pacing import PROCESS_IN_FLIGHT, InFlightGate, RequestBudget
from .score import score_flow_payload
from .secrets import load_credential
from .timeutil import format_unix_ms

_HOST = "api.unusualwhales.com"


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

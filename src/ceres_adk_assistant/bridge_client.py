"""Read-only loopback client for the local cockpit bridge.

The client calls ``assert_authority_boundary`` before the first read. It
GETs only the four bridge routes. Port 25503 is refused so this process
cannot open ThetaTerminal. Redirects and proxies are refused.
"""

from __future__ import annotations

import json
import math
import os
from collections.abc import Callable, Mapping
from typing import TypeVar
from urllib.parse import SplitResult, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from pydantic import BaseModel, ValidationError

from ceres_bridge.app import assert_loopback_host
from ceres_bridge.models import (
    HealthResponse,
    SpxStateFrame,
    SpxwLadderResponse,
    SpxwPlanResponse,
)
from ceres_contracts.authority import assert_authority_boundary

DEFAULT_BRIDGE_URL = "http://127.0.0.1:8765"
_SCHEMES = frozenset({"http", "https"})
_THETA_PORT = 25503
_BRIDGE_PORT = 8765
_READ_PATHS = frozenset(
    {
        "/v1/health",
        "/v1/spx/state",
        "/v1/spxw/ladder",
        "/v1/spxw/plan",
    }
)
_MAX_BODY = 2_000_000
_ModelT = TypeVar("_ModelT", bound=BaseModel)
Transport = Callable[[str, float], tuple[int, bytes]]


class BridgeClientError(ValueError):
    """A bridge read or local model call was refused or unusable."""


class _RefuseRedirect(HTTPRedirectHandler):
    """A redirect can leave loopback. Refuse it before a second hop."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        raise BridgeClientError("redirect refused")


def _positive_timeout(timeout: float) -> float:
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise ValueError("timeout must be a positive finite number")
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("timeout must be a positive finite number")
    return float(timeout)


def _host_label(parsed: SplitResult) -> str:
    host = parsed.hostname
    if (
        host is None
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("bridge URL is not loopback")
    label = "localhost" if host.lower() == "localhost" else host
    assert_loopback_host(label)
    if parsed.port == _THETA_PORT:
        raise ValueError("bridge URL must not target ThetaTerminal")
    if parsed.port is not None and not 1 <= parsed.port <= 65535:
        raise ValueError("bridge URL is not loopback")
    return label


def _origin(scheme: str, label: str, port: int | None) -> str:
    host = f"[{label}]" if ":" in label else label
    if port is None:
        return f"{scheme}://{host}"
    return f"{scheme}://{host}:{port}"


def validate_bridge_url(url: str) -> str:
    """Accept only an http(s) loopback origin with no path, query, or userinfo."""
    if not isinstance(url, str) or not url or url != url.strip():
        raise ValueError("bridge URL is not loopback")
    parsed = urlsplit(url)
    if parsed.scheme not in _SCHEMES:
        raise ValueError("bridge URL is not loopback")
    label = _host_label(parsed)
    if parsed.path not in {"", "/"}:
        raise ValueError("bridge URL is not loopback")
    return _origin(parsed.scheme, label, parsed.port)


def validate_llm_url(url: str) -> str:
    """Accept an http(s) model base URL. ThetaTerminal and the bridge are refused."""
    if not isinstance(url, str) or not url or url != url.strip():
        raise ValueError("local model URL is not usable")
    parsed = urlsplit(url)
    if parsed.scheme not in _SCHEMES:
        raise ValueError("local model URL is not usable")
    host = parsed.hostname
    if (
        host is None
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("local model URL is not usable")
    if parsed.port == _THETA_PORT:
        raise ValueError("local model URL must not target ThetaTerminal")
    if parsed.port is not None and not 1 <= parsed.port <= 65535:
        raise ValueError("local model URL is not usable")
    if _points_at_bridge(parsed):
        raise ValueError("local model URL must not be the bridge")
    path = parsed.path.rstrip("/")
    return _origin(parsed.scheme, host, parsed.port) + path


def _points_at_bridge(parsed: SplitResult) -> bool:
    host = parsed.hostname or ""
    label = "localhost" if host.lower() == "localhost" else host
    loopback = label in {"127.0.0.1", "localhost", "::1"}
    if parsed.port == _THETA_PORT:
        return True
    if loopback and parsed.port == _BRIDGE_PORT:
        return True
    path = parsed.path.rstrip("/") or "/"
    return path in _READ_PATHS


def _check_get(url: str) -> None:
    parsed = urlsplit(url)
    if parsed.scheme not in _SCHEMES:
        raise BridgeClientError("bridge URL is not loopback")
    _host_label(parsed)
    if parsed.path not in _READ_PATHS:
        raise BridgeClientError("bridge path is not a read route")


def _check_post(url: str) -> None:
    parsed = urlsplit(url)
    if parsed.scheme not in _SCHEMES or parsed.hostname is None:
        raise BridgeClientError("local model URL is not usable")
    if parsed.username is not None or parsed.password is not None:
        raise BridgeClientError("local model URL is not usable")
    if parsed.port == _THETA_PORT:
        raise BridgeClientError("local model URL must not target ThetaTerminal")
    if _points_at_bridge(parsed):
        raise BridgeClientError("local model URL must not be the bridge")


def transfer(
    method: str,
    url: str,
    timeout: float,
    body: bytes | None = None,
) -> tuple[int, bytes]:
    """One GET or POST with proxies and redirects disabled."""
    if method == "GET":
        if body is not None:
            raise BridgeClientError("a read does not send a body")
        _check_get(url)
        data = None
    elif method == "POST":
        if body is None:
            raise BridgeClientError("missing body")
        _check_post(url)
        data = body
    else:
        raise BridgeClientError("method is not allowed")
    opener = build_opener(ProxyHandler({}), _RefuseRedirect())
    request = Request(url, data=data, method=method)
    if method == "POST":
        request.add_header("content-type", "application/json")
    try:
        response = opener.open(request, timeout=timeout)
    except BridgeClientError:
        raise
    except Exception as exc:
        if getattr(exc, "code", None) is not None:
            raise BridgeClientError("unexpected response status") from None
        raise BridgeClientError("request failed") from None
    with response:
        final = response.geturl()
        if (
            not isinstance(final, str)
            or urlsplit(final).hostname != urlsplit(url).hostname
        ):
            raise BridgeClientError("redirect refused")
        status = getattr(response, "status", None)
        payload = response.read(_MAX_BODY + 1)
    if status != 200:
        raise BridgeClientError("unexpected response status")
    if not isinstance(payload, bytes) or len(payload) > _MAX_BODY:
        raise BridgeClientError("response is too large")
    return status, payload


class BridgeClient:
    """GET the four read routes and parse them with the bridge models."""

    def __init__(
        self,
        bridge_url: str = DEFAULT_BRIDGE_URL,
        *,
        timeout: float = 5.0,
        environment: Mapping[str, str] | None = None,
        transport: Transport | None = None,
    ) -> None:
        scanned = os.environ if environment is None else environment
        assert_authority_boundary(scanned)
        self.base_url = validate_bridge_url(bridge_url)
        self.timeout = _positive_timeout(timeout)
        self._transport = transport

    def _read(self, path: str) -> object:
        url = self.base_url + path
        _check_get(url)
        if self._transport is None:
            status, body = transfer("GET", url, self.timeout)
        else:
            status, body = self._transport(url, self.timeout)
        if status != 200:
            raise BridgeClientError("unexpected response status")
        if not body:
            raise BridgeClientError("empty bridge body")
        try:
            return json.loads(body)
        except json.JSONDecodeError:
            raise BridgeClientError("bridge body was not json") from None

    def _parse(self, model: type[_ModelT], payload: object) -> _ModelT:
        try:
            return model.model_validate(payload)
        except ValidationError:
            raise BridgeClientError("bridge payload was rejected") from None

    def get_health(self) -> HealthResponse:
        return self._parse(HealthResponse, self._read("/v1/health"))

    def get_spx_state(self) -> SpxStateFrame | None:
        payload = self._read("/v1/spx/state")
        if payload is None:
            return None
        return self._parse(SpxStateFrame, payload)

    def get_ladder(self) -> SpxwLadderResponse:
        return self._parse(SpxwLadderResponse, self._read("/v1/spxw/ladder"))

    def get_plan(self) -> SpxwPlanResponse:
        return self._parse(SpxwPlanResponse, self._read("/v1/spxw/plan"))

"""Loopback read API. GET and WebSocket only."""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import math
import os
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from threading import Lock

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, Response
from starlette.websockets import WebSocketDisconnected

from ceres_contracts.authority import assert_authority_boundary

from .protocol_v2 import ViewEnvelope
from .store import BridgeStore

_LOOPBACK = frozenset({"127.0.0.1", "localhost", "::1"})
_ORIGIN_SCHEMES = frozenset({"http", "https"})
_V2_COOKIE_NAME = "ceres_v2_session"
_V2_SESSION_HEADER = b"x-ceres-session"
_MIN_SECRET_LEN = 32
_MAX_CONSECUTIVE_OVERFLOWS = 3


def _port_ok(rest: str) -> bool:
    if (
        not rest.startswith(":")
        or not rest[1:].isascii()
        or not rest[1:].isdigit()
        or rest[1:].startswith("0")
    ):
        return False
    return 1 <= int(rest[1:]) <= 65535


def _host_label(value: str) -> str | None:
    """Return a loopback host, or None. An optional port must be numeric."""
    text = value.strip()
    if not text or "@" in text or "/" in text or "\\" in text:
        return None
    if text.startswith("["):
        end = text.find("]")
        if end < 0:
            return None
        name = text[1:end]
        if name != "::1":
            return None
        rest = text[end + 1 :]
        if rest and not _port_ok(rest):
            return None
    elif text.count(":") > 1:
        name = text
    else:
        name, separator, port_text = text.partition(":")
        if separator and not _port_ok(f":{port_text}"):
            return None
    label = "localhost" if name.lower() == "localhost" else name
    if label not in _LOOPBACK:
        return None
    return label


def _origin_allowed(origin: str) -> bool:
    scheme, separator, remainder = origin.partition("://")
    if not separator or scheme not in _ORIGIN_SCHEMES:
        return False
    host = remainder.split("/", 1)[0].split("?", 1)[0].split("#", 1)[0]
    return _host_label(host) is not None


def _parse_exact_origin(origin: str) -> tuple[str, str]:
    """Validate an exact ``<scheme>://<loopback-host>:<port>`` origin."""
    if not isinstance(origin, str) or origin != origin.strip() or "*" in origin:
        raise ValueError("allowed_origin must be an exact scheme://host:port origin")
    scheme, separator, remainder = origin.partition("://")
    if not separator or scheme not in _ORIGIN_SCHEMES:
        raise ValueError("allowed_origin scheme must be http or https")
    if any(ch in remainder for ch in ("/", "?", "#", "@", "\\", " ")):
        raise ValueError("allowed_origin must not contain path, query, or userinfo")
    if remainder.startswith("["):
        end = remainder.find("]")
        if end < 0:
            raise ValueError("allowed_origin has malformed IPv6 host")
        host = remainder[1:end]
        rest = remainder[end + 1 :]
        if host != "::1" or not _port_ok(rest):
            raise ValueError("allowed_origin requires loopback host and explicit port")
    else:
        host, sep, port_text = remainder.partition(":")
        if not sep or host not in _LOOPBACK or not _port_ok(f":{port_text}"):
            raise ValueError("allowed_origin requires loopback host and explicit port")
    return scheme, remainder


def _require_secret(name: str, value: str) -> str:
    if (
        not isinstance(value, str)
        or len(value) < _MIN_SECRET_LEN
        or not all(0x21 <= ord(ch) <= 0x7E and ch not in ';,"\\' for ch in value)
    ):
        raise ValueError(
            f"{name} must be at least {_MIN_SECRET_LEN} cookie-safe printable ASCII"
            " characters"
        )
    return value


def _parse_cookie(cookie_header: str | None, name: str) -> str | None:
    if not cookie_header:
        return None
    found: str | None = None
    for part in cookie_header.split(";"):
        key, sep, val = part.partition("=")
        if sep and key.strip() == name:
            if found is not None:
                return None
            found = val.strip()
    return found


@dataclass(frozen=True)
class LoopbackSessionConfig:
    """Host/launcher-supplied browser session and single-use launch config."""

    allowed_origin: str
    session_token: str = field(repr=False)
    bootstrap_code: str = field(repr=False)
    bootstrap_ttl_s: float = 60.0
    launch_redirect_path: str = "/"
    _scheme: str = field(init=False, repr=False)
    _host_port: str = field(init=False, repr=False)
    _issued_at: float = field(default_factory=time.monotonic, init=False, repr=False)
    _consumed: list[bool] = field(
        default_factory=lambda: [False], init=False, repr=False
    )
    _lock: Lock = field(default_factory=Lock, init=False, repr=False)

    def __post_init__(self) -> None:
        scheme, host_port = _parse_exact_origin(self.allowed_origin)
        _require_secret("session_token", self.session_token)
        _require_secret("bootstrap_code", self.bootstrap_code)
        if hmac.compare_digest(
            self.session_token.encode("utf-8"),
            self.bootstrap_code.encode("utf-8"),
        ):
            raise ValueError("session_token and bootstrap_code must be distinct")
        if (
            type(self.bootstrap_ttl_s) not in (int, float)
            or not math.isfinite(self.bootstrap_ttl_s)
            or self.bootstrap_ttl_s <= 0
        ):
            raise ValueError("bootstrap_ttl_s must be a finite positive number")
        if (
            not isinstance(self.launch_redirect_path, str)
            or not self.launch_redirect_path.startswith("/")
            or self.launch_redirect_path.startswith("//")
            or "\\" in self.launch_redirect_path
            or any(ord(ch) < 0x21 or ord(ch) > 0x7E for ch in self.launch_redirect_path)
        ):
            raise ValueError("launch_redirect_path must be a safe relative path")
        object.__setattr__(self, "_scheme", scheme)
        object.__setattr__(self, "_host_port", host_port)

    @property
    def is_https(self) -> bool:
        return self._scheme == "https"

    @property
    def host_port(self) -> str:
        return self._host_port

    def consume_bootstrap_code(self, supplied: str | None) -> bool:
        if not supplied or not isinstance(supplied, str):
            return False
        with self._lock:
            if self._consumed[0]:
                return False
            if time.monotonic() - self._issued_at > self.bootstrap_ttl_s:
                return False
            if not hmac.compare_digest(
                supplied.encode("utf-8"),
                self.bootstrap_code.encode("utf-8"),
            ):
                return False
            self._consumed[0] = True
            return True

    def verify_token(self, supplied: str | None) -> bool:
        if not supplied or not isinstance(supplied, str):
            return False
        return hmac.compare_digest(
            supplied.encode("utf-8"),
            self.session_token.encode("utf-8"),
        )


def _headers(scope: Mapping[str, object], name: bytes) -> list[str]:
    headers = scope.get("headers")
    if not isinstance(headers, (list, tuple)):
        return []
    out: list[str] = []
    for item in headers:
        if not isinstance(item, (tuple, list)) or len(item) != 2:
            continue
        key, value = item
        if isinstance(key, bytes) and key.lower() == name and isinstance(value, bytes):
            out.append(value.decode("latin-1"))
    return out


def _singleton_header(
    scope: Mapping[str, object], name: bytes
) -> tuple[bool, str | None]:
    values = _headers(scope, name)
    if len(values) > 1:
        return False, None
    return True, (values[0] if values else None)


def _scope_allowed(scope: Mapping[str, object]) -> bool:
    server = scope.get("server")
    if not isinstance(server, (tuple, list)) or not server:
        return False
    bound = server[0]
    if not isinstance(bound, str) or _host_label(bound) is None:
        return False
    host_ok, host = _singleton_header(scope, b"host")
    if not host_ok or host is None or _host_label(host) is None:
        return False
    origin_ok, origin = _singleton_header(scope, b"origin")
    if not origin_ok or (origin is not None and not _origin_allowed(origin)):
        return False
    return True


def _v2_credential(scope: Mapping[str, object]) -> str | None:
    cookie_headers = _headers(scope, b"cookie")
    joined_cookies = "; ".join(cookie_headers) if cookie_headers else None
    cookie_count = 0
    if joined_cookies:
        for part in joined_cookies.split(";"):
            key, sep, _ = part.partition("=")
            if sep and key.strip() == _V2_COOKIE_NAME:
                cookie_count += 1
    if cookie_count > 1:
        return None
    cookie_val = _parse_cookie(joined_cookies, _V2_COOKIE_NAME)
    hdr_ok, hdr_val = _singleton_header(scope, _V2_SESSION_HEADER)
    if not hdr_ok:
        return None
    if cookie_val is not None and hdr_val is not None:
        if not hmac.compare_digest(cookie_val.encode("utf-8"), hdr_val.encode("utf-8")):
            return None
        return cookie_val
    return cookie_val if cookie_val is not None else hdr_val


def _v2_http_authorized(
    request: Request,
    v2_session: LoopbackSessionConfig | None,
) -> bool:
    if v2_session is None:
        return False
    if request.scope.get("scheme") != v2_session._scheme:
        return False
    if request.query_params:
        return False
    host_ok, host = _singleton_header(request.scope, b"host")
    if not host_ok or host is None or host != v2_session.host_port:
        return False
    origin_ok, origin = _singleton_header(request.scope, b"origin")
    if not origin_ok or (origin is not None and origin != v2_session.allowed_origin):
        return False
    sfs_ok, sec_fetch_site = _singleton_header(request.scope, b"sec-fetch-site")
    if not sfs_ok or (
        sec_fetch_site is not None and sec_fetch_site not in {"same-origin", "none"}
    ):
        return False
    return v2_session.verify_token(_v2_credential(request.scope))


def _v2_ws_authorized(
    websocket: WebSocket,
    v2_session: LoopbackSessionConfig | None,
) -> bool:
    if v2_session is None:
        return False
    expected_scheme = "wss" if v2_session.is_https else "ws"
    if websocket.scope.get("scheme") != expected_scheme:
        return False
    params = websocket.query_params.multi_items()
    seen_keys: set[str] = set()
    for key, _ in params:
        if key not in {"epoch", "last_revision"} or key in seen_keys:
            return False
        seen_keys.add(key)
    host_ok, host = _singleton_header(websocket.scope, b"host")
    if not host_ok or host is None or host != v2_session.host_port:
        return False
    origin_ok, origin = _singleton_header(websocket.scope, b"origin")
    if not origin_ok or origin is None or origin != v2_session.allowed_origin:
        return False
    sfs_ok, sec_fetch_site = _singleton_header(websocket.scope, b"sec-fetch-site")
    if not sfs_ok or (
        sec_fetch_site is not None and sec_fetch_site not in {"same-origin", "none"}
    ):
        return False
    return v2_session.verify_token(_v2_credential(websocket.scope))


class LoopbackMiddleware:
    """Reject a non-loopback bind, Host, or Origin before any route runs."""

    def __init__(self, app: object) -> None:
        self.app = app

    async def __call__(self, scope: dict, receive: object, send: object) -> None:
        if scope.get("type") in {"http", "websocket"} and not _scope_allowed(scope):
            await _reject(scope, send)
            return
        await self.app(scope, receive, send)  # type: ignore[operator]


async def _reject(scope: Mapping[str, object], send: object) -> None:
    body = b"loopback only"
    if scope.get("type") == "websocket":
        extensions = scope.get("extensions")
        if isinstance(extensions, dict) and "websocket.http.response" in extensions:
            await send(  # type: ignore[operator]
                {
                    "type": "websocket.http.response.start",
                    "status": 403,
                    "headers": [(b"content-type", b"text/plain; charset=utf-8")],
                }
            )
            await send(  # type: ignore[operator]
                {"type": "websocket.http.response.body", "body": body}
            )
            return
        await send({"type": "websocket.close", "code": 1008})  # type: ignore[operator]
        return
    await send(  # type: ignore[operator]
        {
            "type": "http.response.start",
            "status": 403,
            "headers": [
                (b"content-type", b"text/plain; charset=utf-8"),
                (b"content-length", str(len(body)).encode("ascii")),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})  # type: ignore[operator]


def assert_loopback_host(host: str) -> str:
    """Refuse any bind that is not loopback."""
    if host not in _LOOPBACK:
        raise ValueError(
            f"bridge refuses non-loopback bind host {host!r}; "
            "allowed hosts are 127.0.0.1, localhost, and ::1"
        )
    return host


def create_app(
    environment: Mapping[str, str] | None = None,
    store: BridgeStore | None = None,
    *,
    v2_session: LoopbackSessionConfig | None = None,
    v2_recheck_interval_s: float = 0.25,
    v2_send_timeout_s: float = 2.0,
    spx_preview: Callable[[], tuple[int, dict]] | None = None,
    market_desk_demo: bool = False,
) -> FastAPI:
    """Build the read API after the authority tripwire passes."""
    assert_authority_boundary(os.environ if environment is None else environment)
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    app.state.store = store or BridgeStore()
    app.state.v2_session = v2_session
    app.state.v2_recheck_interval_s = v2_recheck_interval_s
    app.state.v2_send_timeout_s = v2_send_timeout_s
    app.add_middleware(LoopbackMiddleware)
    _register(app)
    if spx_preview is not None:
        if store is not None or v2_session is None:
            raise ValueError(
                "SPX preview needs a separate loopback session and an empty bridge"
            )
        _register_spx_preview(app, v2_session, spx_preview)
    if market_desk_demo:
        if store is not None or v2_session is None or spx_preview is not None:
            raise ValueError("Market desk demo needs a separate loopback session")
        _register_market_desk_demo(app, v2_session)
    return app


def _register_spx_preview(
    app: FastAPI,
    session: LoopbackSessionConfig,
    snapshot: Callable[[], tuple[int, dict]],
) -> None:
    @app.get("/v2/preview/spx")
    def view_spx_preview(request: Request) -> Response:
        headers = {
            "Cache-Control": "no-store",
            "Referrer-Policy": "no-referrer",
            "X-Content-Type-Options": "nosniff",
        }
        if request.url.query or not _v2_http_authorized(request, session):
            return JSONResponse(
                {"status": "auth-required"}, status_code=403, headers=headers
            )
        status, payload = snapshot()
        return JSONResponse(payload, status_code=status, headers=headers)


def _register_market_desk_demo(app: FastAPI, session: LoopbackSessionConfig) -> None:
    from .market_desk import demo_catalog, demo_series

    headers = {
        "Cache-Control": "no-store",
        "Referrer-Policy": "no-referrer",
        "X-Content-Type-Options": "nosniff",
    }

    def refused() -> JSONResponse:
        return JSONResponse(
            {"status": "auth-required"}, status_code=403, headers=headers
        )

    @app.get("/v2/preview/market/catalog")
    def market_catalog(request: Request) -> Response:
        if not _v2_http_authorized(request, session):
            return refused()
        return JSONResponse(demo_catalog(), headers=headers)

    @app.get("/v2/preview/market/{ticker}/{interval}")
    def market_series(request: Request, ticker: str, interval: str) -> Response:
        if not _v2_http_authorized(request, session):
            return refused()
        status, payload = demo_series(ticker, interval)
        return JSONResponse(payload, status_code=status, headers=headers)


def _register(app: FastAPI) -> None:
    @app.get("/v1/health")
    def health() -> dict[str, object]:
        return app.state.store.health().model_dump(mode="json")

    @app.get("/v1/spx/state")
    def spx_state() -> dict[str, object] | None:
        frame = app.state.store.frame()
        if frame is None:
            return None
        return frame.model_dump(mode="json")

    @app.get("/v1/spxw/ladder")
    def spxw_ladder() -> dict[str, object]:
        return app.state.store.ladder().model_dump(mode="json")

    @app.get("/v1/spxw/plan")
    def spxw_plan() -> dict[str, object]:
        return app.state.store.plan().model_dump(mode="json")

    @app.get("/v2/session/launch")
    def v2_session_launch(request: Request) -> Response:
        v2_session: LoopbackSessionConfig | None = app.state.v2_session
        no_store = {"Cache-Control": "no-store", "Referrer-Policy": "no-referrer"}
        if v2_session is None:
            return JSONResponse(
                {"detail": "v2 session credential not configured"},
                status_code=403,
                headers=no_store,
            )
        if request.scope.get("scheme") != v2_session._scheme:
            return JSONResponse(
                {"detail": "origin scheme mismatch"},
                status_code=403,
                headers=no_store,
            )
        host_ok, host = _singleton_header(request.scope, b"host")
        if not host_ok or host is None or host != v2_session.host_port:
            return JSONResponse(
                {"detail": "origin host mismatch"},
                status_code=403,
                headers=no_store,
            )
        origin_ok, origin = _singleton_header(request.scope, b"origin")
        if not origin_ok or (
            origin is not None and origin != v2_session.allowed_origin
        ):
            return JSONResponse(
                {"detail": "origin mismatch"},
                status_code=403,
                headers=no_store,
            )
        sfs_ok, sec_fetch_site = _singleton_header(request.scope, b"sec-fetch-site")
        if not sfs_ok or (
            sec_fetch_site is not None and sec_fetch_site not in {"same-origin", "none"}
        ):
            return JSONResponse(
                {"detail": "cross-site launch refused"},
                status_code=403,
                headers=no_store,
            )
        params = request.query_params.multi_items()
        if len(params) != 1 or params[0][0] != "code":
            return JSONResponse(
                {"detail": "invalid or consumed launch code"},
                status_code=403,
                headers=no_store,
            )
        code = params[0][1]
        if not v2_session.consume_bootstrap_code(code):
            return JSONResponse(
                {"detail": "invalid or consumed launch code"},
                status_code=403,
                headers=no_store,
            )
        cookie_parts = [
            f"{_V2_COOKIE_NAME}={v2_session.session_token}",
            "HttpOnly",
            "SameSite=Strict",
            "Path=/v2",
        ]
        if v2_session.is_https:
            cookie_parts.append("Secure")
        headers = {
            **no_store,
            "Location": v2_session.launch_redirect_path,
            "Set-Cookie": "; ".join(cookie_parts),
        }
        return Response(status_code=303, headers=headers)

    @app.get("/v2/view")
    def v2_view(request: Request) -> Response:
        v2_session: LoopbackSessionConfig | None = app.state.v2_session
        headers = {"Cache-Control": "no-store"}
        if not _v2_http_authorized(request, v2_session):
            detail = (
                "v2 session credential not configured"
                if v2_session is None
                else "v2 authentication required"
            )
            return JSONResponse(
                {"detail": detail},
                status_code=403,
                headers=headers,
            )
        envelope = app.state.store.view_snapshot_v2()
        status_code = 503 if envelope.kind == "resnapshot_required" else 200
        return JSONResponse(
            envelope.model_dump(mode="json"),
            status_code=status_code,
            headers=headers,
        )

    @app.get("/v2/spx/bars")
    def v2_spx_bars(request: Request) -> Response:
        v2_session: LoopbackSessionConfig | None = app.state.v2_session
        headers = {"Cache-Control": "no-store"}
        if not _v2_http_authorized(request, v2_session):
            detail = (
                "v2 session credential not configured"
                if v2_session is None
                else "v2 authentication required"
            )
            return JSONResponse(
                {"detail": detail},
                status_code=403,
                headers=headers,
            )
        payload = app.state.store.spx_bars_v2()
        status_code = 503 if payload.reason == "snapshot-inconsistent" else 200
        return JSONResponse(
            payload.model_dump(mode="json"),
            status_code=status_code,
            headers=headers,
        )

    @app.websocket("/v1/stream")
    async def stream(websocket: WebSocket) -> None:
        updates = app.state.store.subscribe()
        await websocket.accept()

        async def watch_disconnect() -> None:
            try:
                while True:
                    message = await websocket.receive()
                    if message["type"] == "websocket.disconnect":
                        break
            except (WebSocketDisconnect, WebSocketDisconnected, asyncio.CancelledError):
                return
            finally:
                app.state.store.close_subscription(updates)

        watcher = asyncio.create_task(watch_disconnect())
        try:
            while True:
                frame = await asyncio.to_thread(
                    app.state.store.wait_frame, updates, 0.25
                )
                if frame is None:
                    if watcher.done():
                        break
                    continue
                if not app.state.store.admit_stream_frame(frame):
                    continue
                await websocket.send_json(frame.payload.model_dump(mode="json"))
        except (WebSocketDisconnect, WebSocketDisconnected, asyncio.CancelledError):
            return
        finally:
            app.state.store.unsubscribe(updates)
            watcher.cancel()
            with contextlib.suppress(
                asyncio.CancelledError,
                WebSocketDisconnect,
                WebSocketDisconnected,
            ):
                await watcher

    @app.websocket("/v2/stream")
    async def v2_stream(websocket: WebSocket) -> None:
        v2_session: LoopbackSessionConfig | None = app.state.v2_session
        if not _v2_ws_authorized(websocket, v2_session):
            await _reject(websocket.scope, websocket._send)
            return

        store: BridgeStore = app.state.store
        recheck_s: float = app.state.v2_recheck_interval_s
        send_timeout_s: float = app.state.v2_send_timeout_s

        # Subscribe BEFORE capturing the initial snapshot to prevent missed writes.
        sub = store.subscribe_v2()
        watcher: asyncio.Task[None] | None = None
        last_sent_revision = -1
        last_expires_at_utc: int | None = None
        last_delivered_ok = False
        last_policy_identity = store.current_policy_identity()

        async def _send_env(env: ViewEnvelope) -> None:
            await asyncio.wait_for(
                websocket.send_json(env.model_dump(mode="json")),
                timeout=send_timeout_s,
            )

        async def watch_disconnect() -> None:
            try:
                while True:
                    message = await websocket.receive()
                    if message["type"] == "websocket.disconnect":
                        break
            except (WebSocketDisconnect, WebSocketDisconnected, asyncio.CancelledError):
                return
            finally:
                store.close_v2_subscription(sub)

        async def _send_fresh_snapshot() -> None:
            nonlocal last_sent_revision, last_expires_at_utc
            nonlocal last_delivered_ok, last_policy_identity
            for _attempt in range(3):
                if store.has_pending_v2_invalidation(sub):
                    return
                env, ent_id, pol_id = await asyncio.to_thread(
                    store.view_snapshot_v2_bound
                )
                if store.has_pending_v2_invalidation(sub):
                    return
                if env.kind == "resnapshot_required":
                    if env.reason == "snapshot-inconsistent" and _attempt < 2:
                        continue
                    await _send_env(env)
                    return
                verdict = store.check_v2_envelope(
                    env,
                    last_sent_revision=last_sent_revision,
                    expected_entitlements=ent_id,
                    expected_policy=pol_id,
                    subscription=sub,
                )
                if verdict in {"skip", "invalidation-pending"}:
                    return
                if verdict == "retry":
                    continue
                if verdict in {"sentinel-not-green", "purpose-unauthorized"}:
                    fb = store.v2_fallback_invalidation(
                        sub,
                        base_revision=max(0, last_sent_revision),
                        reason=verdict,
                        expected_max_revision=int(env.revision),
                    )
                    if fb is None:
                        # Preempted invalidation (or newer state) is already queued.
                        return
                    inv, pol_identity = fb
                    await _send_env(inv)
                    last_expires_at_utc = None
                    last_delivered_ok = False
                    last_policy_identity = pol_identity
                    return
                if verdict == "view-expired":
                    exp = (
                        int(env.snapshot.expires_at_utc)
                        if env.snapshot is not None
                        and env.snapshot.expires_at_utc is not None
                        else store.now_ns()
                    )
                    await _send_env(
                        ViewEnvelope(
                            kind="expired",
                            epoch=store.epoch,
                            revision=env.revision,
                            as_of_utc=store.now_ns(),
                            expires_at_utc=exp,
                            reason="view-expired",
                        )
                    )
                    last_sent_revision = int(env.revision)
                    last_expires_at_utc = None
                    last_delivered_ok = False
                    return
                await _send_env(env)
                last_sent_revision = int(env.revision)
                last_policy_identity = (ent_id, pol_id)
                if env.snapshot is not None:
                    last_expires_at_utc = (
                        None
                        if env.snapshot.expires_at_utc is None
                        else int(env.snapshot.expires_at_utc)
                    )
                    last_delivered_ok = any(
                        sec.status == "ok"
                        for sec in (
                            env.snapshot.spx_state,
                            env.snapshot.spxw_ladder,
                            env.snapshot.spxw_plan,
                        )
                    )
                else:
                    last_expires_at_utc = None
                    last_delivered_ok = False
                return
            await _send_env(
                ViewEnvelope(
                    kind="resnapshot_required",
                    epoch=store.epoch,
                    revision=store.revision,
                    as_of_utc=store.now_ns(),
                    reason="snapshot-inconsistent",
                )
            )

        try:
            await websocket.accept()
            watcher = asyncio.create_task(watch_disconnect())

            # Handle optional reconnect lineage hints (?epoch=&last_revision=).
            req_epoch = websocket.query_params.get("epoch")
            req_last_rev = websocket.query_params.get("last_revision")
            if req_epoch is not None and req_epoch != store.epoch:
                await _send_env(
                    ViewEnvelope(
                        kind="resnapshot_required",
                        epoch=store.epoch,
                        revision=store.revision,
                        as_of_utc=store.now_ns(),
                        reason="epoch-changed",
                    )
                )
            elif req_last_rev is not None:
                try:
                    parsed_rev = int(req_last_rev)
                except ValueError:
                    parsed_rev = -1
                if parsed_rev != store.revision:
                    await _send_env(
                        ViewEnvelope(
                            kind="resnapshot_required",
                            epoch=store.epoch,
                            revision=store.revision,
                            as_of_utc=store.now_ns(),
                            reason="revision-gap",
                        )
                    )

            await _send_fresh_snapshot()

            while True:
                notice = await asyncio.to_thread(store.wait_v2_notice, sub, recheck_s)
                if watcher.done():
                    break
                if notice is not None and notice.revision > last_sent_revision:
                    if notice.kind == "overflow":
                        sub.consecutive_overflows += 1
                        await _send_env(
                            ViewEnvelope(
                                kind="resnapshot_required",
                                epoch=store.epoch,
                                revision=store.revision,
                                as_of_utc=store.now_ns(),
                                reason="slow-subscriber-overflow",
                            )
                        )
                        if sub.consecutive_overflows >= _MAX_CONSECUTIVE_OVERFLOWS:
                            await websocket.close(code=1008)
                            break
                        await _send_fresh_snapshot()
                        continue
                    sub.consecutive_overflows = 0
                    if notice.kind == "invalidation":
                        inv = store.v2_invalidation_for_notice(
                            notice,
                            base_revision=max(0, last_sent_revision),
                        )
                        await _send_env(inv)
                        last_sent_revision = int(inv.revision)
                        last_expires_at_utc = None
                        last_delivered_ok = False
                        last_policy_identity = store.current_policy_identity()
                        continue
                    if notice.kind == "snapshot":
                        await _send_fresh_snapshot()

                # Non-blocking shared single-flight storage probe.
                probe_issue = store.probe_active_plan_storage(blocking=False)
                if probe_issue == "storage-probe-delayed" and last_delivered_ok:
                    await _send_env(
                        ViewEnvelope(
                            kind="resnapshot_required",
                            epoch=store.epoch,
                            revision=store.revision,
                            as_of_utc=store.now_ns(),
                            reason="storage-probe-delayed",
                        )
                    )
                    last_delivered_ok = False
                    last_expires_at_utc = None
                    continue

                # Silent-feed in-memory expiry & policy-change fallback.
                now = store.now_ns()
                if (
                    last_delivered_ok
                    and not store.has_pending_v2_invalidation(sub)
                    and (store.current_policy_identity() != last_policy_identity)
                ):
                    fb = store.v2_fallback_invalidation(
                        sub,
                        base_revision=max(0, last_sent_revision),
                        reason="purpose-unauthorized",
                    )
                    if fb is None:
                        continue
                    inv, pol_identity = fb
                    await _send_env(inv)
                    last_delivered_ok = False
                    last_expires_at_utc = None
                    last_policy_identity = pol_identity
                elif (
                    last_delivered_ok
                    and last_expires_at_utc is not None
                    and now >= last_expires_at_utc
                ):
                    await _send_env(
                        ViewEnvelope(
                            kind="expired",
                            epoch=store.epoch,
                            revision=store.revision,
                            as_of_utc=now,
                            expires_at_utc=last_expires_at_utc,
                            reason="view-expired",
                        )
                    )
                    last_delivered_ok = False
                    last_expires_at_utc = None
        except TimeoutError:
            with contextlib.suppress(
                TimeoutError, WebSocketDisconnect, WebSocketDisconnected, RuntimeError
            ):
                await asyncio.wait_for(
                    websocket.close(code=1008), timeout=send_timeout_s
                )
            return
        except (WebSocketDisconnect, WebSocketDisconnected, asyncio.CancelledError):
            return
        finally:
            store.unsubscribe_v2(sub)
            if watcher is not None:
                watcher.cancel()
                with contextlib.suppress(
                    asyncio.CancelledError,
                    WebSocketDisconnect,
                    WebSocketDisconnected,
                ):
                    await watcher


def serve(
    host: str = "127.0.0.1",
    port: int = 8765,
    app: FastAPI | None = None,
    *,
    v2_session: LoopbackSessionConfig | None = None,
) -> None:
    """Bind a read-only server. Non-loopback hosts raise ValueError."""
    assert_loopback_host(host)
    if type(port) is not int or not 0 < port <= 65535:
        raise ValueError("bridge port must be an integer from 1 through 65535")
    application = app if app is not None else create_app(v2_session=v2_session)
    import uvicorn

    uvicorn.run(application, host=host, port=port)

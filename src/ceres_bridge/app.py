"""Loopback read API. GET and WebSocket only."""

from __future__ import annotations

import asyncio
import contextlib
import os
from collections.abc import Mapping

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from starlette.websockets import WebSocketDisconnected

from ceres_contracts.authority import assert_authority_boundary

from .store import BridgeStore

_LOOPBACK = frozenset({"127.0.0.1", "localhost", "::1"})
_ORIGIN_SCHEMES = frozenset({"http", "https"})


def _port_ok(rest: str) -> bool:
    if not rest.startswith(":") or not rest[1:].isdigit():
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


def _header(scope: Mapping[str, object], name: bytes) -> str | None:
    headers = scope.get("headers")
    if not isinstance(headers, list):
        return None
    for item in headers:
        if not isinstance(item, tuple) or len(item) != 2:
            continue
        key, value = item
        if isinstance(key, bytes) and key.lower() == name and isinstance(value, bytes):
            return value.decode("latin-1")
    return None


def _scope_allowed(scope: Mapping[str, object]) -> bool:
    server = scope.get("server")
    if not isinstance(server, (tuple, list)) or not server:
        return False
    bound = server[0]
    if not isinstance(bound, str) or _host_label(bound) is None:
        return False
    host = _header(scope, b"host")
    if host is None or _host_label(host) is None:
        return False
    origin = _header(scope, b"origin")
    if origin is not None and not _origin_allowed(origin):
        return False
    return True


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
) -> FastAPI:
    """Build the read API after the authority tripwire passes."""
    assert_authority_boundary(os.environ if environment is None else environment)
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    app.state.store = store or BridgeStore()
    app.add_middleware(LoopbackMiddleware)
    _register(app)
    return app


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


def serve(
    host: str = "127.0.0.1",
    port: int = 8765,
    app: FastAPI | None = None,
) -> None:
    """Bind a read-only server. Non-loopback hosts raise ValueError."""
    assert_loopback_host(host)
    if type(port) is not int or not 0 < port <= 65535:
        raise ValueError("bridge port must be an integer from 1 through 65535")
    application = app if app is not None else create_app()
    import uvicorn

    uvicorn.run(application, host=host, port=port)

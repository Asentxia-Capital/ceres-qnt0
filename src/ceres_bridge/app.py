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
                await websocket.send_json(frame.model_dump(mode="json"))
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

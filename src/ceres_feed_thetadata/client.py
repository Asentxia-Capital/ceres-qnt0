"""Loopback client for Theta Terminal v3 FREE end-of-day reports."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from pathlib import Path
from urllib.parse import SplitResult, urlencode, urlsplit
from urllib.request import (
    HTTPRedirectHandler,
    ProxyHandler,
    Request,
    build_opener,
)

from .models import IN_FLIGHT_CEILING, LoaderError, TerminalConfig

# Official v3 samples: http://127.0.0.1:25503/v3/{option,stock}/history/eod
# Subscriptions: FREE historical access is the EOD report for stocks and options.
# Index FREE access is "NO ACCESS". Quote, OHLC, trade, and greeks reports are
# not marked for FREE.
FREE_EOD_PATHS = (
    "/v3/option/history/eod",
    "/v3/stock/history/eod",
)
# Index symbols named on the subscriptions page. They are not a free stock report.
INDEX_SYMBOLS = frozenset({"DJX", "NDX", "RUT", "SPX", "VIX"})
_DEFAULTS = Path(__file__).resolve().parent / "data" / "defaults.json"
Transport = Callable[[str], bytes]


def require_free_eod_path(path: str) -> str:
    if path not in FREE_EOD_PATHS:
        raise LoaderError("paid-endpoint-refused")
    return path


def load_terminal_config(path: Path | None = None) -> TerminalConfig:
    source = _DEFAULTS if path is None else path
    payload = json.loads(source.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise LoaderError("terminal-config-invalid")
    limit = payload["max_in_flight"]
    if type(limit) is not int or not 1 <= limit <= IN_FLIGHT_CEILING:
        raise LoaderError("in-flight-cap")
    config = TerminalConfig(
        max_in_flight=limit,
        terminal_host=payload["terminal_host"],
        terminal_port=payload["terminal_port"],
    )
    config.base_url()
    return config


class InFlightGate:
    """At most `limit` requests run at once. Further callers wait for a slot."""

    def __init__(self, limit: int) -> None:
        if type(limit) is not int or not 1 <= limit <= IN_FLIGHT_CEILING:
            raise LoaderError("in-flight-cap")
        self.limit = limit
        self._slots = threading.BoundedSemaphore(limit)
        self._lock = threading.Lock()
        self.current = 0
        self.peak = 0
        self.waiting = 0
        self.blocked = threading.Event()
        self._holders: dict[int, int] = {}

    def held_by_current_thread(self) -> bool:
        return self._holders.get(threading.get_ident(), 0) > 0

    def __enter__(self) -> InFlightGate:
        if not self._slots.acquire(blocking=False):
            with self._lock:
                self.waiting += 1
                self.blocked.set()
            self._slots.acquire()
            with self._lock:
                self.waiting -= 1
        with self._lock:
            self.current += 1
            if self.current > self.peak:
                self.peak = self.current
            ident = threading.get_ident()
            self._holders[ident] = self._holders.get(ident, 0) + 1
        return self

    def __exit__(self, *_exc: object) -> None:
        with self._lock:
            self.current -= 1
            ident = threading.get_ident()
            depth = self._holders.get(ident, 0) - 1
            if depth <= 0:
                self._holders.pop(ident, None)
            else:
                self._holders[ident] = depth
        self._slots.release()


class _RefuseRedirect(HTTPRedirectHandler):
    """A redirect leaves the requested free end-of-day path. Refuse it."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        raise LoaderError("redirect-refused")


def _require_loopback_eod(parsed: SplitResult) -> None:
    if (
        parsed.scheme != "http"
        or parsed.hostname != "127.0.0.1"
        or parsed.username is not None
        or parsed.password is not None
    ):
        raise LoaderError("terminal-host-refused")
    if parsed.path not in FREE_EOD_PATHS:
        raise LoaderError("paid-endpoint-refused")


_PROCESS_GATE = InFlightGate(IN_FLIGHT_CEILING)
# Direct calls do not have a loader gate. They still take this gate and the
# process gate before the socket opens.
_DIRECT_GATE = InFlightGate(IN_FLIGHT_CEILING)


def _loopback_get(
    url: str,
    timeout_seconds: float = 30,
    *,
    loader_gate: InFlightGate | None = None,
) -> bytes:
    """GET one free end-of-day report on loopback. Redirects are refused.

    The transfer takes the loader gate and the process gate. A caller that
    does not pass a loader gate uses the direct gate, which is also capped
    at 4. Tests inject a transport instead of calling this. Environment
    proxies are not used. The response URL is checked again after the transfer.
    """
    _require_loopback_eod(urlsplit(url))
    gate = _DIRECT_GATE if loader_gate is None else loader_gate
    with gate, _PROCESS_GATE:
        return _loopback_transfer(url, timeout_seconds, gate)


def _loopback_transfer(
    url: str, timeout_seconds: float, loader_gate: InFlightGate
) -> bytes:
    """Open the socket only while both in-flight gates are held."""
    if not loader_gate.held_by_current_thread() or not (
        _PROCESS_GATE.held_by_current_thread()
    ):
        raise LoaderError("in-flight-ungated")
    opener = build_opener(ProxyHandler({}), _RefuseRedirect())
    request = Request(url, method="GET")
    try:
        response = opener.open(request, timeout=timeout_seconds)
    except LoaderError:
        raise
    except Exception:
        raise LoaderError("terminal-request-failed") from None
    with response:
        body = _read_checked(response)
    return body


def _read_checked(response: object) -> bytes:
    """Accept the body only when the final URL is still a free loopback report."""
    final = response.geturl()  # type: ignore[attr-defined]
    if not isinstance(final, str):
        raise LoaderError("terminal-host-refused")
    _require_loopback_eod(urlsplit(final))
    body = response.read()  # type: ignore[attr-defined]
    if not isinstance(body, bytes):
        raise LoaderError("invalid-report")
    return body


def build_url(config: TerminalConfig, path: str, query: dict[str, str]) -> str:
    require_free_eod_path(path)
    encoded = urlencode(sorted(query.items()))
    return f"{config.base_url()}{path}?{encoded}"

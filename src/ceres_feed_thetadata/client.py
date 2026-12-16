"""Loopback client for Theta Terminal v3 FREE end-of-day reports."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from pathlib import Path
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

from .models import LoaderError, TerminalConfig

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
    config = TerminalConfig(
        max_in_flight=payload["max_in_flight"],
        terminal_host=payload["terminal_host"],
        terminal_port=payload["terminal_port"],
    )
    if type(config.max_in_flight) is not int or config.max_in_flight < 1:
        raise LoaderError("terminal-config-invalid")
    config.base_url()
    return config


class InFlightGate:
    """At most `limit` requests run at once. Further callers wait for a slot."""

    def __init__(self, limit: int) -> None:
        if type(limit) is not int or limit < 1:
            raise LoaderError("in-flight-cap")
        self.limit = limit
        self._slots = threading.BoundedSemaphore(limit)
        self._lock = threading.Lock()
        self.current = 0
        self.peak = 0
        self.waiting = 0
        self.blocked = threading.Event()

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
        return self

    def __exit__(self, *_exc: object) -> None:
        with self._lock:
            self.current -= 1
        self._slots.release()


def loopback_get(url: str, timeout_seconds: float = 30) -> bytes:
    """GET a loopback URL. Tests inject a transport instead of calling this."""
    parsed = urlsplit(url)
    if parsed.scheme != "http" or parsed.hostname != "127.0.0.1":
        raise LoaderError("terminal-host-refused")
    request = Request(url, method="GET")
    with urlopen(request, timeout=timeout_seconds) as response:
        body = response.read()
    if not isinstance(body, bytes):
        raise LoaderError("invalid-report")
    return body


def build_url(config: TerminalConfig, path: str, query: dict[str, str]) -> str:
    require_free_eod_path(path)
    encoded = urlencode(sorted(query.items()))
    return f"{config.base_url()}{path}?{encoded}"

"""Lazy access to the local SDK quote context, with bounded connection waits."""

from __future__ import annotations

import logging
import logging.handlers
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from threading import Lock, RLock

from ceres_registry.timeutil import server_now_ns

from .app_key import APP_KEY_VARIABLE, load_app_key
from .models import FeedConfig, FeedError
from .pacing import PROCESS_LIMITER
from .samples import SpxCurrentSample

# SysConfig tokens are process-global. CERES quote sessions must not overwrite
# another session's key or clear it while that session is still connected.
_SESSION_LOCK = Lock()
_SESSION_POISONED = False


def initialize_preview_sdk() -> None:
    """Disable SDK sinks before the pinned SDK can open its default log file."""
    if "moomoo" in sys.modules:
        raise FeedError("spx-preview-sdk-environment-unapproved")
    loggers = [logging.getLogger(name) for name in ("FTFileLog", "FTConsoleLog")]
    for logger in loggers:
        logger.disabled = True
    original = logging.handlers.TimedRotatingFileHandler

    def null_handler(*args, **kwargs):
        return logging.NullHandler()

    logging.handlers.TimedRotatingFileHandler = null_handler
    try:
        from moomoo import RET_OK
    finally:
        logging.handlers.TimedRotatingFileHandler = original
    for logger in loggers:
        for handler in logger.handlers[:]:
            logger.removeHandler(handler)
            handler.close()
        logger.addHandler(logging.NullHandler())
    if RET_OK != 0 or sys.modules["moomoo"].__version__ != "10.12.7208":
        raise FeedError("spx-preview-sdk-environment-unapproved")


class _SdkGateway:
    def __init__(
        self,
        config: FeedConfig,
        app_key_file: Path | None = None,
        key_loader: Callable[[Path], str] = load_app_key,
        *,
        app_key_provider: Callable[[], str] | None = None,
    ) -> None:
        self._config = config
        self._app_key_provider = app_key_provider
        self._app_key_file = app_key_file
        self._key_loader = key_loader
        self._context = None
        self._token_set = False
        self._owns_session = False
        self._operation_lock = RLock()

    def _acquire_session(self) -> None:
        if self._owns_session:
            return
        if not _SESSION_LOCK.acquire(blocking=False):
            raise FeedError("gateway-session-busy")
        if _SESSION_POISONED:
            _SESSION_LOCK.release()
            raise FeedError("gateway-session-restart-required")
        self._owns_session = True

    def _apply_app_key(self, sys_config: object) -> None:
        if self._app_key_provider is not None:
            if self._app_key_file is not None or APP_KEY_VARIABLE in os.environ:
                raise FeedError("gateway-credential-source-conflict")
            try:
                key = self._app_key_provider()
            except Exception:
                raise FeedError("gateway-credential-unavailable") from None
            if not isinstance(key, str) or not key or any(c.isspace() for c in key):
                raise FeedError("gateway-credential-invalid")
        else:
            key = os.environ.get(APP_KEY_VARIABLE)
        if key is not None and key.strip():
            key = key.strip()
        elif self._app_key_file is not None:
            key = self._key_loader(self._app_key_file)
        else:
            return
        try:
            # Treat a failed setter as potentially having changed global state.
            self._token_set = True
            sys_config.set_token(key)
        finally:
            del key

    def _clear_app_key(self) -> None:
        global _SESSION_POISONED
        if not self._token_set:
            return
        try:
            from moomoo import SysConfig

            SysConfig.set_token(None)
        except Exception:
            _SESSION_POISONED = True
            raise FeedError("gateway-token-cleanup-failed") from None
        finally:
            self._token_set = False

    def _ensure_context(self) -> object:
        with self._operation_lock:
            if self._context is not None:
                return self._context
            self._acquire_session()
            try:
                logging.getLogger("FTFileLog").disabled = True
                logging.getLogger("FTConsoleLog").disabled = True
                from moomoo import OpenQuoteContext, SysConfig

                if SysConfig.get_token():
                    raise FeedError("gateway-unmanaged-token")

                if (
                    self._app_key_provider is not None
                    or self._app_key_file is not None
                    or os.environ.get(APP_KEY_VARIABLE)
                ):
                    from moomoo import SysConfig

                    self._apply_app_key(SysConfig)
                self._context = OpenQuoteContext(
                    host=self._config.host,
                    port=self._config.port,
                    is_async_connect=True,
                )
                self._context.set_sync_query_connect_timeout(
                    self._config.connect_timeout_seconds
                )
                return self._context
            except FeedError:
                self.close()
                raise
            except Exception:
                self.close()
                raise FeedError("gateway-connect-failed") from None

    def snapshot(self, codes: tuple[str, ...]) -> Sequence[Mapping[str, object]]:
        with self._operation_lock:
            try:
                from moomoo import RET_OK

                self._ensure_context()
                result, frame = self._context.get_market_snapshot(list(codes))
                if result != RET_OK:
                    raise FeedError("gateway-request-failed")
                return frame.to_dict(orient="records")
            except FeedError:
                raise
            except Exception:
                raise FeedError("gateway-request-failed") from None

    def close(self) -> None:
        with self._operation_lock:
            global _SESSION_POISONED
            try:
                if self._context is not None:
                    try:
                        self._context.close()
                    except Exception:
                        # An unconfirmed close may leave a context using the global key.
                        _SESSION_POISONED = True
                        raise FeedError("gateway-close-failed") from None
                    finally:
                        self._context = None
            finally:
                try:
                    self._clear_app_key()
                finally:
                    if self._owns_session:
                        self._owns_session = False
                        _SESSION_LOCK.release()


class MoomooHistoryGateway(_SdkGateway):
    """Quote-only history shares the bounded credential/session lifecycle."""

    def history_kline(
        self,
        code: str,
        *,
        start: str,
        end: str,
        max_count: int,
        page_req_key: object | None = None,
    ) -> tuple[Sequence[Mapping[str, object]], object | None]:
        with self._operation_lock:
            try:
                from moomoo import RET_OK  # type: ignore[import-untyped]

                self._ensure_context()
                result, frame, next_key = self._context.request_history_kline(  # type: ignore[attr-defined]
                    code,
                    start=start,
                    end=end,
                    ktype="K_5M",
                    autype="None",
                    max_count=max_count,
                    page_req_key=page_req_key,
                )
                if result != RET_OK:
                    raise FeedError("gateway-history-failed")
                return frame.to_dict(orient="records"), next_key
            except FeedError:
                raise
            except Exception:
                raise FeedError("gateway-history-failed") from None


def _spx_snapshot(row: Mapping[str, object]) -> dict[str, object]:
    """Preserve the snapshot and bind the SDK fields used by SPX admission."""
    normalized = dict(row)
    for sdk_field, field in (
        ("sec_status", "stock_status"),
        ("bid_vol", "bid_size"),
        ("ask_vol", "ask_size"),
    ):
        value = row.get(sdk_field)
        if field in row and (
            type(row[field]) is not type(value) or row[field] != value
        ):
            raise FeedError("gateway-spx-snapshot-field-conflict")
        normalized[field] = value
    return normalized


class MoomooSpxStreamGateway(MoomooHistoryGateway):
    """Subscribe only to SPX quote/K_5M caches and poll them; no trading APIs."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._subscribed = False
        self._connection_id = None
        self._connection_failed = False
        self._stream_ended = False

    def _check_connection(self, *, allow_unbound=False):
        if self._connection_failed or self._stream_ended:
            raise FeedError("gateway-stream-restart-required")
        try:
            identity = self._context.get_sync_conn_id()
            if type(identity) is not int or identity <= 0:
                if allow_unbound and identity == 0 and self._connection_id is None:
                    return
                raise FeedError("gateway-session-identity-unavailable")
            if self._connection_id is None:
                self._connection_id = identity
            elif identity != self._connection_id:
                raise FeedError("gateway-session-changed")
        except FeedError:
            self._connection_failed = True
            raise
        except Exception:
            self._connection_failed = True
            raise FeedError("gateway-session-identity-unavailable") from None

    def history_kline(self, *args, **kwargs):
        with self._operation_lock:
            if self._connection_failed or self._stream_ended:
                raise FeedError("gateway-stream-restart-required")
            self._ensure_context()
            self._check_connection(allow_unbound=True)
            result = super().history_kline(*args, **kwargs)
            self._check_connection()
            return result

    def current(self):
        with self._operation_lock:
            if self._connection_failed or self._stream_ended:
                raise FeedError("gateway-stream-restart-required")
            try:
                from moomoo import RET_OK

                self._ensure_context()
                self._check_connection(allow_unbound=True)
                if not self._subscribed:
                    PROCESS_LIMITER.reserve()
                    ret, _ = self._context.subscribe(
                        ["US..SPX"],
                        ["QUOTE", "K_5M"],
                        subscribe_push=False,
                        session="RTH",
                    )
                    if ret != RET_OK:
                        raise FeedError("gateway-subscription-refused")
                    self._check_connection()
                    self._subscribed = True
                PROCESS_LIMITER.reserve()
                ret, bars = self._context.get_cur_kline(
                    "US..SPX", num=1000, ktype="K_5M", autype="None"
                )
                bar_received = server_now_ns()
                if ret != RET_OK:
                    raise FeedError("gateway-current-bars-refused")
                self._check_connection()
                PROCESS_LIMITER.reserve()
                ret, quotes = self._context.get_market_snapshot(["US..SPX"])
                quote_received = server_now_ns()
                if ret != RET_OK:
                    raise FeedError("gateway-current-quote-refused")
                self._check_connection()
                return SpxCurrentSample(
                    tuple(bars.to_dict(orient="records")),
                    tuple(
                        _spx_snapshot(row) for row in quotes.to_dict(orient="records")
                    ),
                    bar_received,
                    quote_received,
                )
            except FeedError:
                raise
            except Exception:
                raise FeedError("gateway-stream-failed") from None

    def close(self):
        try:
            super().close()
        finally:
            self._subscribed = False
            self._stream_ended = True

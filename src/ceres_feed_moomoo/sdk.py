"""Lazy access to the local SDK quote context, with bounded connection waits."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

from .app_key import load_app_key
from .models import FeedConfig, FeedError


class _SdkGateway:
    def __init__(
        self,
        config: FeedConfig,
        app_key_file: Path | None = None,
        key_loader: Callable[[Path], str] = load_app_key,
    ) -> None:
        self._config = config
        self._app_key_file = app_key_file
        self._key_loader = key_loader
        self._context = None
        self._token_set = False

    def _apply_app_key(self, sys_config: object) -> None:
        if self._app_key_file is None:
            return
        # Re-read on every new connection; failures name the file, never the value.
        key = self._key_loader(self._app_key_file)
        try:
            sys_config.set_token(key)
        finally:
            del key
        self._token_set = True

    def _clear_app_key(self) -> None:
        if not self._token_set:
            return
        self._token_set = False
        try:
            from moomoo import SysConfig

            SysConfig.set_token(None)
        except Exception:
            pass

    def snapshot(self, codes: tuple[str, ...]) -> Sequence[Mapping[str, object]]:
        try:
            # Suppress SDK payload logging, including background callbacks.
            logging.getLogger("FTFileLog").disabled = True
            logging.getLogger("FTConsoleLog").disabled = True
            from moomoo import RET_OK, OpenQuoteContext

            if self._context is None:
                if self._app_key_file is not None:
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
            result, frame = self._context.get_market_snapshot(list(codes))
            if result != RET_OK:
                raise FeedError("gateway-request-failed")
            return frame.to_dict(orient="records")
        except FeedError:
            raise
        except Exception:
            raise FeedError("gateway-request-failed") from None

    def close(self) -> None:
        try:
            if self._context is not None:
                try:
                    self._context.close()
                except Exception:
                    raise FeedError("gateway-close-failed") from None
                finally:
                    self._context = None
        finally:
            self._clear_app_key()

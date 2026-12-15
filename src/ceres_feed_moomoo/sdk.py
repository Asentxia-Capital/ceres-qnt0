"""Lazy access to the local SDK quote context, with bounded connection waits."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence

from .models import FeedConfig, FeedError


class _SdkGateway:
    def __init__(self, config: FeedConfig) -> None:
        self._config = config
        self._context = None

    def snapshot(self, codes: tuple[str, ...]) -> Sequence[Mapping[str, object]]:
        try:
            # Suppress SDK payload logging, including background callbacks.
            logging.getLogger("FTFileLog").disabled = True
            logging.getLogger("FTConsoleLog").disabled = True
            from moomoo import RET_OK, OpenQuoteContext

            if self._context is None:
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
        except Exception:
            raise FeedError("gateway-request-failed") from None

    def close(self) -> None:
        if self._context is not None:
            try:
                self._context.close()
            except Exception:
                raise FeedError("gateway-close-failed") from None
            finally:
                self._context = None

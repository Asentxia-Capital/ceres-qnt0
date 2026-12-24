"""Separate actual response receipts for sequential cache/quote SDK calls."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from .models import FeedError


@dataclass(frozen=True)
class SpxCurrentSample:
    bars: tuple[Mapping[str, object], ...] = field(repr=False)
    quotes: tuple[Mapping[str, object], ...] = field(repr=False)
    bar_received_time_utc: int
    quote_received_time_utc: int

    def __post_init__(self):
        if (
            type(self.bar_received_time_utc) is not int
            or type(self.quote_received_time_utc) is not int
            or not 0 < self.bar_received_time_utc <= self.quote_received_time_utc
        ):
            raise FeedError("stream-response-receipts-invalid")

    def __iter__(self):
        # Compatibility for private metadata consumers; canonical ingestion also
        # requires and verifies both explicit receipt fields.
        yield self.bars
        yield self.quotes

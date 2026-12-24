"""Parse documented cloud permission evidence without granting CERES rights.

Desktop HTTP uses a different protocol and has no equivalent in its local
16.44.28008 catalog. Never apply a cloud response to a desktop SDK session.
This pure parser performs no I/O and retains no account identifiers.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

from .models import FeedError


@dataclass(frozen=True)
class QuotePermissionEvidence:
    transport: Literal["cloud-http"]
    updated_at_seconds: int
    from_cache: bool
    index_level: str
    option_level: str
    # API entitlements are not a legal storage/display/retention grant, nor
    # proof of tick delivery latency, nor binding to a local desktop account.
    canonical_admission: Literal["blocked"] = "blocked"


def parse_cloud_quote_permissions(
    response: Mapping[str, object], *, now_seconds: int
) -> QuotePermissionEvidence:
    """Require a recent, explicit US index AND option entitlement snapshot.

    Five minutes is a diagnostic freshness ceiling, not a provider guarantee.
    No raw error body, UID, token or arbitrary provider text escapes the parser.
    """
    if type(now_seconds) is not int or now_seconds <= 0:
        raise FeedError("permission-clock-invalid")
    if type(response.get("ret_code")) is not int or response["ret_code"] != 0:
        raise FeedError("permission-request-failed")
    data = response.get("data")
    if not isinstance(data, Mapping):
        raise FeedError("permission-response-invalid")
    updated = data.get("updated_at")
    if type(updated) is not int or not 0 <= now_seconds - updated <= 300:
        raise FeedError("permission-snapshot-stale-or-future")
    if type(data.get("from_cache")) is not bool:
        raise FeedError("permission-response-invalid")
    if data.get("open_api_granted") is not True:
        raise FeedError("permission-api-not-granted")
    markets = data.get("markets")
    if not isinstance(markets, list):
        raise FeedError("permission-response-invalid")
    us = [
        item
        for item in markets
        if isinstance(item, Mapping) and item.get("market") == "US"
    ]
    if len(us) != 1 or not isinstance(us[0].get("items"), list):
        raise FeedError("permission-us-market-missing-or-ambiguous")
    levels = {}
    for key, category in (("us_index", "index"), ("us_option", "option")):
        items = [
            item
            for item in us[0]["items"]
            if isinstance(item, Mapping) and item.get("key") == key
        ]
        if len(items) != 1 or items[0].get("category") != category:
            raise FeedError("permission-instrument-missing-or-ambiguous")
        level = items[0].get("level")
        if level not in ("LV1", "LV2", "LV3", "SF"):
            raise FeedError("permission-real-time-unverified")
        levels[key] = level
    return QuotePermissionEvidence(
        transport="cloud-http",
        updated_at_seconds=updated,
        from_cache=data["from_cache"],
        index_level=levels["us_index"],
        option_level=levels["us_option"],
    )

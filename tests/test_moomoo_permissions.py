"""Synthetic API entitlement evidence never grants canonical admission."""

from copy import deepcopy
from dataclasses import asdict

import pytest

from ceres_feed_moomoo.models import FeedError
from ceres_feed_moomoo.permissions import parse_cloud_quote_permissions


def response():
    return {
        "ret_code": 0,
        "data": {
            "uid": "sensitive-account",
            "updated_at": 1000,
            "from_cache": False,
            "open_api_granted": True,
            "markets": [
                {
                    "market": "US",
                    "items": [
                        {"key": "us_index", "category": "index", "level": "LV1"},
                        {"key": "us_option", "category": "option", "level": "LV2"},
                    ],
                }
            ],
        },
    }


def test_explicit_index_and_option_rights_are_diagnostic_only():
    result = parse_cloud_quote_permissions(response(), now_seconds=1001)
    assert result.transport == "cloud-http"
    assert result.canonical_admission == "blocked"
    assert "sensitive-account" not in str(asdict(result))


@pytest.mark.parametrize(
    "field,value",
    [
        ("updated_at", 699),
        ("updated_at", 1002),
        ("updated_at", True),
        ("updated_at", 1000000),
        ("open_api_granted", False),
        ("open_api_granted", 1),
        ("from_cache", "false"),
        ("markets", {}),
    ],
)
def test_invalid_or_stale_evidence_refuses(field, value):
    payload = response()
    payload["data"][field] = value
    with pytest.raises(FeedError):
        parse_cloud_quote_permissions(payload, now_seconds=1001)


@pytest.mark.parametrize(
    "change", ["missing", "stock", "none", "duplicate", "category", "market"]
)
def test_stock_login_or_ambiguous_rights_cannot_stand_in_for_index(change):
    payload = response()
    markets = payload["data"]["markets"]
    items = markets[0]["items"]
    if change == "missing":
        items.pop(0)
    elif change == "stock":
        items[0].update(key="us_stock", category="stock")
    elif change == "none":
        items[0]["level"] = "NONE"
    elif change == "duplicate":
        items.append(deepcopy(items[0]))
    elif change == "category":
        items[0]["category"] = "stock"
    elif change == "market":
        markets.append(deepcopy(markets[0]))
    with pytest.raises(FeedError):
        parse_cloud_quote_permissions(payload, now_seconds=1001)


@pytest.mark.parametrize(
    "payload",
    [
        {"ret_code": True},
        {"ret_code": "0"},
        {"ret_code": -9, "ret_msg": "secret-provider-error"},
        {"ret_type": 0, "s2c": {"qot_logined": True}},
    ],
)
def test_cloud_parser_rejects_business_errors_and_desktop_envelopes(payload):
    with pytest.raises(FeedError, match="^permission-request-failed$"):
        parse_cloud_quote_permissions(payload, now_seconds=1001)

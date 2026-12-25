"""Pinned SDK session identity tests use a fake local quote context only."""

import sys
from types import SimpleNamespace

import pytest
from test_spx_live_canonical import NOW
from test_spx_source_quality import setup_quality

import ceres_feed_moomoo.sdk as sdk
from ceres_feed_moomoo.models import FeedError, load_config
from ceres_feed_moomoo.streaming import decode_tick


def gateway(monkeypatch, change=None):
    monkeypatch.delenv("MOOMOO_APP_KEY", raising=False)
    monkeypatch.setattr(sdk, "_SESSION_POISONED", False)
    monkeypatch.setattr(sdk, "PROCESS_LIMITER", SimpleNamespace(reserve=lambda: None))

    class Config:
        token = None

        @classmethod
        def get_token(cls):
            return cls.token

        @classmethod
        def set_token(cls, value):
            cls.token = value

    class Context:
        identity = 7
        closed = False
        snapshots = 0
        quote_rows = ()

        def __init__(self, **kwargs):
            pass

        def set_sync_query_connect_timeout(self, value):
            pass

        def get_sync_conn_id(self):
            return Context.identity

        def subscribe(self, *args, **kwargs):
            if change == "initial-connect":
                Context.identity = 7
            return 0, None

        def request_history_kline(self, *args, **kwargs):
            if change == "initial-connect":
                Context.identity = 7
            if change == "history":
                Context.identity += 1
            return 0, SimpleNamespace(to_dict=lambda **kw: []), None

        def get_cur_kline(self, *args, **kwargs):
            if change == "bars":
                Context.identity += 1
            return 0, SimpleNamespace(to_dict=lambda **kw: [])

        def get_market_snapshot(self, *args, **kwargs):
            Context.snapshots += 1
            if change == "snapshot":
                Context.identity += 1
            return 0, SimpleNamespace(to_dict=lambda **kw: list(Context.quote_rows))

        def close(self):
            Context.closed = True

    monkeypatch.setitem(
        sys.modules,
        "moomoo",
        SimpleNamespace(RET_OK=0, SysConfig=Config, OpenQuoteContext=Context),
    )
    return (
        sdk.MoomooSpxStreamGateway(
            load_config(), app_key_provider=lambda: "synthetic-private-key"
        ),
        Context,
        Config,
    )


@pytest.mark.parametrize(
    ("status", "bid_vol", "usable"),
    [
        ("NORMAL", 2.0, True),
        ("SUSPENDED", 2.0, False),
        ("N/A", 2.0, False),
        (None, 2.0, False),
        ("NORMAL", None, False),
        ("NORMAL", 0.0, False),
    ],
)
def test_sdk_snapshot_fields_reach_source_quality(monkeypatch, status, bid_vol, usable):
    source, context, config = gateway(monkeypatch)
    monkeypatch.setattr(sdk, "server_now_ns", lambda: NOW)
    row = {
        "code": "US..SPX",
        "update_time": "2026-12-23 10:00:00",
        "last_price": 5902.5,
        "bid_price": 5902.0,
        "ask_price": 5903.0,
        "ask_vol": 3.0,
    }
    if status is not None:
        row["sec_status"] = status
    if bid_vol is not None:
        row["bid_vol"] = bid_vol
    context.quote_rows = (row,)
    try:
        sample = source.current()
        tick = decode_tick(sample.quotes, sample.quote_received_time_utc, 5000000000)
        assert tick.raw["stock_status"] == status
        assert tick.raw["bid_size"] == bid_vol
        assert tick.raw["ask_size"] == 3.0
        assert "stock_status" not in row and "bid_size" not in row
        quality, _, _, _ = setup_quality()
        if usable:
            assert quality._tick(tick, NOW).event_time_utc == NOW
        else:
            with pytest.raises(FeedError):
                quality._tick(tick, NOW)
    finally:
        source.close()
    assert context.closed and config.token is None


@pytest.mark.parametrize(
    "row",
    [
        {"sec_status": "SUSPENDED", "stock_status": "NORMAL"},
        {"stock_status": "NORMAL"},
        {"bid_vol": 2, "bid_size": 5},
    ],
)
def test_sdk_snapshot_cannot_use_conflicting_alias(monkeypatch, row):
    source, context, config = gateway(monkeypatch)
    context.quote_rows = (row,)
    try:
        with pytest.raises(FeedError, match="gateway-spx-snapshot-field-conflict"):
            source.current()
    finally:
        source.close()
    assert context.closed and config.token is None


def test_stable_session_history_and_current_cleanup(monkeypatch):
    source, context, config = gateway(monkeypatch)
    try:
        source.history_kline(
            "US..SPX", start="2026-12-23", end="2026-12-24", max_count=100
        )
        source.current()
        source.current()
    finally:
        source.close()
    assert context.closed and config.token is None
    with pytest.raises(FeedError, match="restart-required"):
        source.current()


@pytest.mark.parametrize(
    "point", ["history", "bars", "snapshot", "between-calls", "missing-identity"]
)
def test_reconnect_or_unknown_identity_refuses_and_cannot_repin(monkeypatch, point):
    source, context, config = gateway(monkeypatch, point)
    try:
        if point in {"between-calls", "missing-identity"}:
            source.history_kline(
                "US..SPX", start="2026-12-23", end="2026-12-24", max_count=100
            )
            context.identity = 8 if point == "between-calls" else 0
        with pytest.raises(FeedError, match="session-changed|identity-unavailable"):
            if point == "history":
                source.history_kline(
                    "US..SPX", start="2026-12-23", end="2026-12-24", max_count=100
                )
            else:
                source.current()
        with pytest.raises(FeedError, match="restart-required"):
            source.current()
    finally:
        source.close()
    assert context.closed and config.token is None
    if point == "bars":
        assert context.snapshots == 0


@pytest.mark.parametrize("first", ["history", "current"])
def test_first_async_zero_becomes_established_before_any_data_is_returned(
    monkeypatch, first
):
    source, context, config = gateway(monkeypatch, "initial-connect")
    context.identity = 0
    try:
        if first == "history":
            source.history_kline(
                "US..SPX", start="2026-12-23", end="2026-12-24", max_count=100
            )
        else:
            source.current()
        assert source._connection_id == 7
    finally:
        source.close()
    assert context.closed and config.token is None


def test_sdk_records_bar_receipt_before_snapshot_crosses_five_minute_boundary(
    monkeypatch,
):
    from test_moomoo_history import _make_bar_row, _ny_ns

    source, context, config = gateway(monkeypatch)
    end = _ny_ns(2026, 12, 24, 9, 35)
    clock = [end - 100000000]
    monkeypatch.setattr(sdk, "server_now_ns", lambda: clock[0])
    monkeypatch.setattr(
        context,
        "get_cur_kline",
        lambda *a, **k: (
            0,
            SimpleNamespace(
                to_dict=lambda **kw: [_make_bar_row("2026-12-24 09:35:00")]
            ),
        ),
    )

    def snapshot(*args, **kwargs):
        clock[0] = end + 100000000
        return 0, SimpleNamespace(
            to_dict=lambda **kw: [
                {
                    "code": "US..SPX",
                    "update_time": "2026-12-24 09:35:00",
                    "last_price": "5000",
                }
            ]
        )

    monkeypatch.setattr(context, "get_market_snapshot", snapshot)
    try:
        sample = source.current()
        assert sample.bar_received_time_utc == end - 100000000
        assert sample.quote_received_time_utc == end + 100000000
    finally:
        source.close()
    assert context.closed and config.token is None

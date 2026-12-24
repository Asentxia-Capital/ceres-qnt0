"""Pinned SDK session identity tests use a fake local quote context only."""

import sys
from types import SimpleNamespace

import pytest

import ceres_feed_moomoo.sdk as sdk
from ceres_feed_moomoo.models import FeedError, load_config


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
            return 0, SimpleNamespace(to_dict=lambda **kw: [])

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

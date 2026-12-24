"""Synthetic offline regression tests for the actual SPX stream coordinator."""

import datetime as dt
from decimal import Decimal
from types import SimpleNamespace

import pytest
from test_moomoo_history import _make_bar_row, _ny_ns

import ceres_feed_moomoo.streaming as stream
from ceres_feed_moomoo.history import fetch_completed_spx_5m_bars
from ceres_feed_moomoo.models import FeedError
from ceres_feed_moomoo.samples import SpxCurrentSample

DAY = dt.date(2026, 12, 24)


def ns(hour, minute, second=0):
    return _ny_ns(2026, 12, 24, hour, minute) + second * 1000000000


SESSION = stream.CashSession(DAY, ns(9, 30), ns(13, 0), "synthetic:cash-early-close")


class Gateway:
    def __init__(self, pages, updates=(), failure=None):
        self.pages = list(pages)
        self.updates = list(updates)
        self.calls = []
        self.closed = False
        self.failure = failure

    def history_kline(self, code, **kwargs):
        self.calls.append(kwargs)
        return self.pages.pop(0)

    def current(self):
        if self.failure:
            raise self.failure
        result = self.updates.pop(0)
        if isinstance(result, SpxCurrentSample):
            return result
        rows, quotes = result
        received = (
            self.receipt_clock()
            if hasattr(self, "receipt_clock")
            else stream.vendor_update_ns(
                quotes[0].get("update_time", "2026-12-24 09:37:00")
            )
        )
        return SpxCurrentSample(tuple(rows), tuple(quotes), received, received)

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def no_real_pacing(monkeypatch):
    monkeypatch.setattr(
        stream,
        "fetch_completed_spx_5m_bars",
        lambda *a, **k: fetch_completed_spx_5m_bars(*a, **k, limiter=None),
    )


def run(gateway, now, **kwargs):
    gateway.receipt_clock = lambda: now
    batches = []
    calls = []
    result = stream.run_spx_stream(
        gateway,
        start_date=DAY,
        end_date=DAY,
        session_for=lambda *args: SESSION,
        authorize=lambda stamp: calls.append(stamp),
        consume=batches.append,
        clock=lambda: now,
        sleep=lambda _: None,
        **kwargs,
    )
    return result, batches, calls


def row(hour, minute, **kwargs):
    return _make_bar_row(f"2026-12-24 {hour:02}:{minute:02}:00", **kwargs)


def quote(now, price="5000"):
    stamp = (
        dt.datetime.fromtimestamp(now / 1e9, dt.UTC)
        .astimezone(stream.NY)
        .strftime("%Y-%m-%d %H:%M:%S")
    )
    return [{"code": "US..SPX", "update_time": stamp, "last_price": price}]


def test_42_bar_early_close_is_interval_based_and_next_day_is_filtered():
    bars = [
        row(9 + (30 + index * 5) // 60, (30 + index * 5) % 60) for index in range(1, 43)
    ]
    extra = _make_bar_row("2026-12-25 09:35:00")
    gateway = Gateway([(bars[:25], b"opaque"), (bars[24:] + [extra], None)])
    result, batches, _ = run(gateway, ns(13, 1))
    assert SESSION.expected_bars == 42 and result["completed_bars"] == 42
    assert batches[0].completed[-1].end_time_utc == ns(13, 0)
    assert gateway.calls[0]["end"] == "2026-12-25" and gateway.closed
    assert all(bar.end_time_utc <= ns(13, 0) for bar in batches[0].completed)


@pytest.mark.parametrize("case", ["cap", "conflict"])
def test_pagination_failure_closes_without_consuming(case):
    first = row(9, 35)
    pages = [([first], b"opaque")]
    if case == "conflict":
        pages.append(([row(9, 35, close_p="5903")], None))
    gateway = Gateway(pages)
    batches = []
    with pytest.raises(FeedError):
        stream.run_spx_stream(
            gateway,
            start_date=DAY,
            end_date=DAY,
            session_for=lambda *args: SESSION,
            authorize=lambda _: None,
            consume=batches.append,
            clock=lambda: ns(10, 0),
            max_pages=1 if case == "cap" else 2,
        )
    assert gateway.closed and batches == []


def test_forming_is_separate_and_unchanged_receipt_does_not_recommit():
    gateway = Gateway(
        [([row(9, 35)], None)],
        updates=[
            ([row(9, 35), row(9, 40)], quote(ns(9, 37))),
            ([row(9, 35), row(9, 40)], quote(ns(9, 37))),
        ],
    )
    result, batches, _ = run(gateway, ns(9, 37), max_polls=2)
    assert result["completed_bars"] == 1
    assert batches[1].completed == () and len(batches[1].forming) == 1
    assert batches[2].completed == () and batches[1].tick.price == Decimal("5000")
    assert "5000" not in repr(batches[1])


def test_final_close_poll_can_collect_the_1300_completed_bar():
    gateway = Gateway(
        [
            (
                [row(9 + (30 + i * 5) // 60, (30 + i * 5) % 60) for i in range(1, 42)],
                None,
            )
        ],
        updates=[([row(12, 55), row(13, 0)], quote(ns(13, 0)))],
    )
    result, batches, _ = run(gateway, ns(13, 0), max_polls=5)
    assert result["polls"] == 1 and batches[-1].completed[-1].end_time_utc == ns(13, 0)


def test_completed_correction_and_invalid_quote_refuse_with_cleanup():
    for update in [
        ([row(9, 35, close_p="5903")], quote(ns(9, 37))),
        ([row(9, 35)], [{"code": "US.SPY"}]),
    ]:
        gateway = Gateway([([row(9, 35)], None)], updates=[update])
        with pytest.raises(FeedError):
            run(gateway, ns(9, 37), max_polls=1)
        assert gateway.closed


@pytest.mark.parametrize(
    "exception", [RuntimeError("synthetic-private-key"), KeyboardInterrupt()]
)
def test_failure_or_cancellation_always_closes(exception):
    gateway = Gateway([([row(9, 35)], None)], failure=exception)
    with pytest.raises(type(exception)):
        run(gateway, ns(9, 37), max_polls=1)
    assert gateway.closed


def test_authorization_refusal_occurs_before_network_and_closes():
    gateway = Gateway([])

    def refuse(_):
        raise PermissionError("blocked")

    with pytest.raises(PermissionError):
        stream.run_spx_stream(
            gateway,
            start_date=DAY,
            end_date=DAY,
            session_for=lambda *args: SESSION,
            authorize=refuse,
            consume=lambda _: None,
        )
    assert gateway.calls == [] and gateway.closed


@pytest.mark.parametrize("month,offset", [(1, 5), (7, 4)])
def test_bar_end_to_utc_obeys_exchange_dst(month, offset):
    stamp = f"2026-{month:02}-15 09:35:00"
    bar = stream.decode_spx_kline_bar(
        _make_bar_row(stamp),
        now_utc_ns=_ny_ns(2026, month, 15, 10, 0),
        received_time_utc=_ny_ns(2026, month, 15, 10, 0),
    )
    assert dt.datetime.fromtimestamp(bar.end_time_utc / 1e9, dt.UTC).hour == 9 + offset
    assert bar.end_time_utc - bar.start_time_utc == stream.FIVE_MINUTES


def test_private_credential_path_does_not_use_env_or_file(monkeypatch):
    import sys

    import ceres_feed_moomoo.sdk as sdk
    from ceres_feed_moomoo.models import load_config

    monkeypatch.delenv("MOOMOO_APP_KEY", raising=False)
    monkeypatch.setattr(sdk, "_SESSION_POISONED", False)
    events = []

    class Config:
        token = None

        @classmethod
        def get_token(cls):
            return cls.token

        @classmethod
        def set_token(cls, value):
            cls.token = value
            events.append(value)

    class Context:
        def __init__(self, **kwargs):
            pass

        def set_sync_query_connect_timeout(self, *args):
            pass

        def get_market_snapshot(self, codes):
            return 0, SimpleNamespace(to_dict=lambda **kwargs: [])

        def close(self):
            events.append("closed")

    monkeypatch.setitem(
        sys.modules,
        "moomoo",
        SimpleNamespace(SysConfig=Config, OpenQuoteContext=Context, RET_OK=0),
    )
    gateway = sdk.MoomooHistoryGateway(
        load_config(), app_key_provider=lambda: "synthetic-key"
    )
    gateway.snapshot(("US..SPX",))
    gateway.close()
    assert events == ["synthetic-key", "closed", None]
    monkeypatch.setenv("MOOMOO_APP_KEY", "other-synthetic-key")
    conflict = sdk.MoomooHistoryGateway(
        load_config(),
        app_key_provider=lambda: pytest.fail("must not load a conflicting key"),
    )
    with pytest.raises(FeedError, match="credential-source-conflict"):
        conflict.snapshot(("US..SPX",))
    conflict.close()
    assert Config.token is None


def test_history_receipt_is_measured_after_each_page_returns():
    clock = [ns(9, 37)]

    class Slow(Gateway):
        def history_kline(self, *args, **kwargs):
            clock[0] += 1000000000
            return super().history_kline(*args, **kwargs)

    gateway = Slow([([row(9, 35)], b"opaque"), ([], None)])
    result = fetch_completed_spx_5m_bars(
        gateway,
        start_date=DAY,
        end_date=DAY,
        now_utc_ns=ns(9, 37),
        receipt_clock=lambda: clock[0],
        limiter=None,
    )
    assert result.completed_bars[0].received_time_utc == ns(9, 37) + 1000000000
    assert result.completed_bars[0].received_time_utc > ns(9, 37)


def test_every_history_page_is_reauthorized_and_a_missing_slot_refuses():
    gateway = Gateway([([row(9, 35)], b"opaque"), ([row(9, 45)], None)])
    with pytest.raises(FeedError, match="bootstrap-history-gap"):
        run(gateway, ns(9, 47), max_polls=1)
    assert len(gateway.calls) == 2 and gateway.closed
    gateway = Gateway([([row(9, 35)], b"opaque")])
    calls = []

    def gate(_):
        calls.append(1)
        if len(calls) >= 3:
            raise PermissionError("revoked")

    with pytest.raises(PermissionError):
        stream.run_spx_stream(
            gateway,
            start_date=DAY,
            end_date=DAY,
            session_for=lambda *args: SESSION,
            authorize=gate,
            consume=lambda _: None,
            clock=lambda: ns(9, 37),
        )
    assert len(gateway.calls) == 1 and gateway.closed


def test_sdk_stream_uses_fixed_read_only_context_surface(monkeypatch):
    import sys

    import ceres_feed_moomoo.sdk as sdk
    from ceres_feed_moomoo.models import load_config

    monkeypatch.delenv("MOOMOO_APP_KEY", raising=False)
    monkeypatch.setattr(sdk, "_SESSION_POISONED", False)
    monkeypatch.setattr(sdk, "PROCESS_LIMITER", SimpleNamespace(reserve=lambda: None))
    calls = []

    class Config:
        token = None

        @classmethod
        def get_token(cls):
            return cls.token

        @classmethod
        def set_token(cls, value):
            cls.token = value

    class Context:
        def __init__(self, **kwargs):
            calls.append(("open", kwargs))

        def set_sync_query_connect_timeout(self, value):
            pass

        def get_sync_conn_id(self):
            return 1

        def subscribe(self, *args, **kwargs):
            calls.append(("subscribe", args, kwargs))
            return 0, None

        def get_cur_kline(self, *args, **kwargs):
            calls.append(("kline", args, kwargs))
            return 0, SimpleNamespace(to_dict=lambda **kw: [])

        def get_market_snapshot(self, *args):
            calls.append(("snapshot", args))
            return 0, SimpleNamespace(to_dict=lambda **kw: [])

        def close(self):
            calls.append(("close",))

    monkeypatch.setitem(
        sys.modules,
        "moomoo",
        SimpleNamespace(RET_OK=0, SysConfig=Config, OpenQuoteContext=Context),
    )
    gateway = sdk.MoomooSpxStreamGateway(
        load_config(), app_key_provider=lambda: "synthetic-key"
    )
    try:
        gateway.current()
        gateway.current()
    finally:
        gateway.close()
    subscriptions = [call for call in calls if call[0] == "subscribe"]
    assert len(subscriptions) == 1 and subscriptions[0][1] == (
        ["US..SPX"],
        ["QUOTE", "K_5M"],
    )
    assert subscriptions[0][2] == {"subscribe_push": False, "session": "RTH"}
    assert [call for call in calls if call[0] == "kline"][0][2] == {
        "num": 1000,
        "ktype": "K_5M",
        "autype": "None",
    }
    assert calls[-1] == ("close",) and Config.token is None


def test_cache_received_before_boundary_remains_forming_until_a_fresh_cache_read():
    end = ns(9, 35)
    wall = [end - 200000000]
    first = SpxCurrentSample(
        (row(9, 35),), tuple(quote(end)), end - 100000000, end + 100000000
    )
    second = SpxCurrentSample(
        (row(9, 35),),
        tuple(quote(end + 2000000000)),
        end + 2200000000,
        end + 2300000000,
    )

    class TimedGateway(Gateway):
        def current(self):
            sample = super().current()
            wall[0] = sample.quote_received_time_utc
            return sample

    source = TimedGateway([([], None)], updates=[first, second])
    batches = []
    stream.run_spx_stream(
        source,
        start_date=DAY,
        end_date=DAY,
        session_for=lambda *a: SESSION,
        authorize=lambda _: None,
        consume=batches.append,
        max_polls=2,
        clock=lambda: wall[0],
        sleep=lambda seconds: wall.__setitem__(0, wall[0] + int(seconds * 1e9)),
    )
    assert not batches[1].completed and len(batches[1].forming) == 1
    assert batches[1].forming[0].received_time_utc == first.bar_received_time_utc
    assert (
        len(batches[2].completed) == 1
        and batches[2].completed[0].received_time_utc == second.bar_received_time_utc
    )
    assert source.closed

"""Private runner/observer tests never contact Moomoo or read a real key."""

import json
from decimal import Decimal
from types import SimpleNamespace

import pytest
from test_moomoo_history import _ny_ns

import ceres_feed_moomoo.live as live
import ceres_feed_moomoo.observe as observe
from ceres_feed_moomoo.streaming import SpxTick, StreamBatch


@pytest.mark.parametrize("module", [live, observe])
def test_no_opt_in_never_prompts_or_opens_network(module, monkeypatch, capsys):
    monkeypatch.setattr(
        module.getpass, "getpass", lambda *_: pytest.fail("no key prompt")
    )
    monkeypatch.setattr(
        module, "MoomooSpxStreamGateway", lambda *a, **kw: pytest.fail("no network")
    )
    args = (
        ["--open-local", "09:30", "--close-local", "13:00"] if module is observe else []
    )
    assert module.main(args) == 2
    assert "refused" in capsys.readouterr().out


@pytest.mark.parametrize(
    "module,flag", [(live, "--live-opt-in"), (observe, "--diagnostic-opt-in")]
)
def test_non_private_stdin_refuses_before_key(module, flag, monkeypatch, capsys):
    monkeypatch.setattr(module.sys, "stdin", SimpleNamespace(isatty=lambda: False))
    monkeypatch.setattr(
        module.getpass, "getpass", lambda *_: pytest.fail("no key prompt")
    )
    args = (
        [flag, "--open-local", "09:30", "--close-local", "13:00"]
        if module is observe
        else [flag]
    )
    assert module.main(args) == 2
    assert "private-terminal" in capsys.readouterr().out


def test_observer_only_prints_sanitized_metadata_and_never_claims_admission(
    monkeypatch, capsys
):
    secret = "synthetic-private-app-key"
    price = "5900.25"
    closed = []
    monkeypatch.setattr(observe.sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(observe.getpass, "getpass", lambda *_: secret)

    def gateway(*args, **kwargs):
        assert kwargs["app_key_provider"]() == secret
        return SimpleNamespace(close=lambda: closed.append(True))

    monkeypatch.setattr(observe, "MoomooSpxStreamGateway", gateway)
    now = _ny_ns(2026, 12, 24, 10, 0)

    def stream(gateway, **kwargs):
        kwargs["consume"](StreamBatch((), (), None, now, 1))
        kwargs["consume"](
            StreamBatch(
                (),
                (),
                SpxTick(
                    now,
                    now,
                    Decimal(price),
                    {"last_price": price, "stock_status": "NORMAL", "is_delay": True},
                ),
                now,
                0,
            )
        )
        gateway.close()
        return {"polls": 1, "context_closed": True}

    monkeypatch.setattr(observe, "observe_samples", stream)
    assert (
        observe.main(
            [
                "--diagnostic-opt-in",
                "--day",
                "2026-12-24",
                "--open-local",
                "09:30",
                "--close-local",
                "13:00",
            ]
        )
        == 0
    )
    output = capsys.readouterr().out
    assert secret not in output and price not in output and "last_price" not in output
    rows = [json.loads(line) for line in output.splitlines()]
    assert all(row["canonical_admission"] == "blocked" for row in rows)
    assert rows[1]["supplied_is_delay"] is True and closed == [True]


def test_arbitrary_provider_exception_is_not_printed(monkeypatch, capsys):
    secret = "synthetic-secret-and-payload"
    monkeypatch.setattr(observe.sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(observe.getpass, "getpass", lambda *_: secret)
    monkeypatch.setattr(
        observe,
        "MoomooSpxStreamGateway",
        lambda *a, **k: SimpleNamespace(close=lambda: None),
    )

    def failed(*args, **kwargs):
        raise RuntimeError(secret)

    monkeypatch.setattr(observe, "observe_samples", failed)
    assert (
        observe.main(
            ["--diagnostic-opt-in", "--open-local", "09:30", "--close-local", "13:00"]
        )
        == 2
    )
    assert secret not in capsys.readouterr().out


def test_private_observer_exposes_cache_clock_hypothesis_without_canonical_filter(
    monkeypatch,
):
    import datetime as dt

    from test_moomoo_history import _make_bar_row

    from ceres_feed_moomoo.streaming import NY

    now = [_ny_ns(2026, 12, 24, 9, 32)]
    closed = []
    batches = []
    sleeps = []
    monkeypatch.setattr(
        observe,
        "fetch_completed_spx_5m_bars",
        lambda *a, **kw: SimpleNamespace(
            completed_bars=(), forming_bars=(), pages_fetched=1
        ),
    )

    def current():
        stamp = (
            dt.datetime.fromtimestamp(now[0] / 1e9, dt.UTC)
            .astimezone(NY)
            .strftime("%Y-%m-%d %H:%M:%S")
        )
        from ceres_feed_moomoo.samples import SpxCurrentSample

        return SpxCurrentSample(
            (_make_bar_row("2026-12-24 09:30:00"),),
            ({"code": "US..SPX", "update_time": stamp, "last_price": "5000"},),
            now[0],
            now[0],
        )

    gateway = SimpleNamespace(current=current, close=lambda: closed.append(True))

    def sleep(seconds):
        sleeps.append(seconds)
        now[0] += int(seconds * 1000000000)

    result = observe.observe_samples(
        gateway,
        day=dt.date(2026, 12, 24),
        polls=2,
        interval_seconds=15,
        consume=batches.append,
        clock=lambda: now[0],
        sleep=sleep,
    )
    assert result["context_closed"] and closed == [True] and sleeps == [15]
    assert batches[1].latest_cache_bar.time_key == "2026-12-24 09:30:00"
    assert batches[2].tick.event_time_utc > batches[1].tick.event_time_utc

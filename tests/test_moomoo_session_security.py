"""Synthetic SDK failures must never leak a key or cross session boundaries."""

import sys
from types import SimpleNamespace

import pytest

import ceres_feed_moomoo.sdk as sdk
from ceres_feed_moomoo.models import FeedError, load_config


@pytest.fixture
def fake_sdk(monkeypatch):
    assert not sdk._SESSION_LOCK.locked()
    monkeypatch.setattr(sdk, "_SESSION_POISONED", False)
    monkeypatch.setenv("MOOMOO_APP_KEY", "synthetic-private-key")
    calls = []
    failure = {"at": None}

    class Config:
        token = None

        @staticmethod
        def get_token():
            return Config.token

        @staticmethod
        def set_token(token):
            calls.append(("token", token))
            Config.token = token
            if failure["at"] == ("clear" if token is None else "set"):
                raise RuntimeError("synthetic-private-key provider body")

    class Context:
        def __init__(self, **kwargs):
            calls.append(("open", kwargs))
            if failure["at"] == "open":
                raise RuntimeError("synthetic-private-key provider body")

        def set_sync_query_connect_timeout(self, seconds):
            if failure["at"] == "timeout":
                raise RuntimeError("synthetic-private-key provider body")

        def get_market_snapshot(self, codes):
            return 0, SimpleNamespace(to_dict=lambda **kwargs: [{"code": codes[0]}])

        def close(self):
            calls.append(("close", None))
            if failure["at"] == "close":
                raise RuntimeError("synthetic-private-key provider body")

    monkeypatch.setitem(
        sys.modules,
        "moomoo",
        SimpleNamespace(
            OpenQuoteContext=Context,
            SysConfig=Config,
            RET_OK=0,
        ),
    )
    yield calls, failure
    assert not sdk._SESSION_LOCK.locked()


def test_shared_session_cannot_overwrite_or_clear_another_key(fake_sdk):
    calls, _ = fake_sdk
    first = sdk._SdkGateway(load_config())
    second = sdk.MoomooHistoryGateway(load_config())
    try:
        first.snapshot(("US..SPX",))
        before = list(calls)
        with pytest.raises(FeedError, match="^gateway-session-busy$"):
            second.snapshot(("US..SPX",))
        second.close()
        assert calls == before
    finally:
        first.close()
    assert calls[-2:] == [("close", None), ("token", None)]
    second.snapshot(("US..SPX",))
    second.close()


@pytest.mark.parametrize("stage", ["open", "timeout", "set"])
def test_failed_initialization_clears_token_and_releases_session(fake_sdk, stage):
    calls, failure = fake_sdk
    failure["at"] = stage
    gateway = sdk._SdkGateway(load_config())
    with pytest.raises(FeedError, match="^gateway-connect-failed$"):
        gateway.snapshot(("US..SPX",))
    assert calls[-1] == ("token", None)
    assert not sdk._SESSION_LOCK.locked()
    gateway.close()


@pytest.mark.parametrize(
    "stage,reason",
    [
        ("close", "gateway-close-failed"),
        ("clear", "gateway-token-cleanup-failed"),
    ],
)
def test_unconfirmed_cleanup_quarantines_process(fake_sdk, stage, reason):
    calls, failure = fake_sdk
    gateway = sdk._SdkGateway(load_config())
    gateway.snapshot(("US..SPX",))
    failure["at"] = stage
    with pytest.raises(FeedError, match="^" + reason + "$"):
        gateway.close()
    assert calls[-1] == ("token", None)
    before = list(calls)
    with pytest.raises(FeedError, match="^gateway-session-restart-required$"):
        sdk._SdkGateway(load_config()).snapshot(("US..SPX",))
    assert calls == before


def test_without_key_no_global_token_is_touched(fake_sdk, monkeypatch):
    calls, _ = fake_sdk
    monkeypatch.delenv("MOOMOO_APP_KEY")
    gateway = sdk._SdkGateway(load_config())
    try:
        gateway.snapshot(("US..SPX",))
    finally:
        gateway.close()
    assert not any(call[0] == "token" for call in calls)


@pytest.mark.parametrize("explicit_key", [False, True])
def test_unmanaged_global_token_refuses_without_overwrite_or_connection(
    fake_sdk, monkeypatch, explicit_key
):
    calls, _ = fake_sdk
    if not explicit_key:
        monkeypatch.delenv("MOOMOO_APP_KEY")
    config = sys.modules["moomoo"].SysConfig
    config.token = "outside-owned-secret"
    gateway = sdk._SdkGateway(load_config())
    with pytest.raises(FeedError, match="^gateway-unmanaged-token$"):
        gateway.snapshot(("US..SPX",))
    gateway.close()
    assert config.token == "outside-owned-secret"
    assert calls == []

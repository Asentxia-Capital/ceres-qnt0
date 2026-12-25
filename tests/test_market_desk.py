import datetime as dt
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient

from ceres_bridge import LoopbackSessionConfig, create_app
from ceres_bridge.market_desk import AS_OF_MS, MAX_BARS, demo_catalog, demo_series

ORIGIN = "http://127.0.0.1:5173"
ROUTE = "/v2/preview/market"


def _session():
    return LoopbackSessionConfig(
        allowed_origin=ORIGIN,
        session_token="synthetic-session-token-ceres-fixture",
        bootstrap_code="synthetic-bootstrap-code-ceres-fixture",
        launch_redirect_path="/market-desk",
    )


def test_market_desk_is_explicit_and_signed_in():
    with TestClient(create_app(environment={}), base_url=ORIGIN) as client:
        assert client.get(f"{ROUTE}/catalog").status_code == 404
    with pytest.raises(ValueError, match="separate loopback session"):
        create_app(environment={}, market_desk_demo=True)
    session = _session()
    with pytest.raises(ValueError, match="separate loopback session"):
        create_app(
            environment={},
            v2_session=session,
            market_desk_demo=True,
            spx_preview=lambda: (503, {}),
        )
    with TestClient(
        create_app(environment={}, v2_session=session, market_desk_demo=True),
        base_url=ORIGIN,
    ) as client:
        for suffix in ("catalog", "AAPL/1m", "INVALID/1D"):
            refusal = client.get(f"{ROUTE}/{suffix}")
            assert refusal.status_code == 403
            assert refusal.headers["cache-control"] == "no-store"
        signed_in = client.get(
            "/v2/session/launch",
            params={"code": session.bootstrap_code},
            follow_redirects=False,
        )
        assert signed_in.status_code == 303
        assert signed_in.headers["location"] == "/market-desk"
        for headers in (
            {"origin": "http://localhost:5173"},
            {"host": "localhost:5173"},
            {"sec-fetch-site": "cross-site"},
        ):
            assert client.get(f"{ROUTE}/catalog", headers=headers).status_code == 403
        assert (
            client.get(f"{ROUTE}/AAPL/1m", params={"symbol": "SPX"}).status_code == 403
        )
        catalog = client.get(f"{ROUTE}/catalog")
        assert catalog.status_code == 200
        assert catalog.headers["cache-control"] == "no-store"
        assert catalog.json()["source"] == "synthetic"
        series = client.get(f"{ROUTE}/SPY/1D")
        assert (
            series.status_code == 200 and series.headers["cache-control"] == "no-store"
        )
        assert client.get(f"{ROUTE}/SPX/1m").json() == {
            "status": "timeframe-unavailable"
        }
        assert client.get(f"{ROUTE}/UNKNOWN/1D").json() == {
            "status": "symbol-unavailable"
        }
        assert client.get("/v2/preview/spx").status_code == 404
        assert client.get("/v1/spx/state").json() is None


def test_only_catalog_pairs_get_data_and_every_series_is_bounded():
    for item in demo_catalog()["instruments"]:
        for interval in item["intervals"]:
            status, view = demo_series(item["ticker"], interval)
            assert status == 200
            assert view["ticker"] == item["ticker"] and view["interval"] == interval
            assert view["source"] == "synthetic" and view["as_of_ms"] == AS_OF_MS
            bars = view["bars"]
            assert 10 < len(bars) <= MAX_BARS
            assert bars[-1]["start_ms"] <= AS_OF_MS < bars[-1]["end_ms"]
            assert all(not bar["forming"] for bar in bars[:-1]) and bars[-1]["forming"]
            assert all(
                bar["low"]
                <= min(bar["open"], bar["close"])
                <= max(bar["open"], bar["close"])
                <= bar["high"]
                for bar in bars
            )
            assert all(
                a["end_ms"] <= b["start_ms"]
                for a, b in zip(bars, bars[1:], strict=False)
            )


def test_hourly_fixture_shortens_final_early_close_and_daily_has_trading_date():
    _, hourly = demo_series("AAPL", "1h")
    _, daily = demo_series("AAPL", "1D")
    ny = ZoneInfo("America/New_York")
    final = hourly["bars"][-1]
    start = dt.datetime.fromtimestamp(final["start_ms"] / 1000, ny)
    end = dt.datetime.fromtimestamp(final["end_ms"] / 1000, ny)
    assert start.time() == dt.time(12, 30)
    assert end.time() == dt.time(13)
    assert daily["bars"][-1]["trading_date"] == "2026-11-27"
    assert not any(row["trading_date"] == "2026-11-26" for row in daily["bars"])
    opens = {row["trading_date"]: row["start_ms"] for row in daily["bars"]}
    assert dt.datetime.fromtimestamp(opens["2026-10-30"] / 1000, dt.UTC).hour == 13
    assert dt.datetime.fromtimestamp(opens["2026-11-02"] / 1000, dt.UTC).hour == 14

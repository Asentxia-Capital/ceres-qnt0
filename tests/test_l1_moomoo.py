"""Synthetic local-feed boundaries; no test connects to a gateway."""

from __future__ import annotations

import ast
import datetime as dt
import importlib.metadata
import inspect
import json
import logging
import os
import subprocess
import sys
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

import ceres_feed_moomoo.feed as feed_module
from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    SourceCapabilityMatrix,
    load_yaml_model,
)
from ceres_feed_moomoo import (
    FeedConfig,
    FeedError,
    MoomooFeed,
    build_ladder,
    load_config,
    session_expiration,
)
from ceres_feed_moomoo.feed import _number, vendor_update_ns
from ceres_feed_moomoo.pacing import SharedSnapshotLimiter, SnapshotLimiter
from ceres_feed_moomoo.sdk import _SdkGateway
from ceres_registry import load_registry

ROOT = Path(__file__).resolve().parents[1]


def ns(text: str) -> int:
    instant = dt.datetime.fromisoformat(text)
    delta = instant.astimezone(dt.UTC) - dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    return (
        delta.days * 86400 + delta.seconds
    ) * 1_000_000_000 + delta.microseconds * 1000


NOW = ns("2026-12-15T15:00:00+00:00")


def fixture_row(code: str) -> dict[str, object]:
    return {
        "code": code,
        "update_time": NOW // 1_000_000,
        "last_price": "5000",
        "bid_price": "12.34",
        "ask_price": "12.56",
        "bid_vol": 10,
        "ask_vol": 12,
        "option_valid": True,
        "option_delta": "98765.4321",
        "option_implied_volatility": "98765.4321",
    }


class FakeGateway:
    def __init__(self, response: Callable | None = None):
        self.calls: list[tuple[str, ...]] = []
        self.response = response
        self.closed = False

    def snapshot(self, codes):
        self.calls.append(codes)
        if self.response:
            return self.response(codes)
        return [fixture_row(code) for code in codes]

    def close(self):
        self.closed = True


@pytest.fixture
def setup_feed(monkeypatch):
    config = load_config()
    capabilities = load_yaml_model(
        ROOT / "config/source-capabilities.yaml", SourceCapabilityMatrix
    )
    entitlements = load_yaml_model(
        ROOT / "config/entitlements.yaml", EntitlementRegistry
    )
    monkeypatch.setattr(
        feed_module, "PROCESS_LIMITER", SnapshotLimiter(clock_ns=lambda: 0)
    )

    def make(gateway=None, *, caps=None, rights=None, cfg=None, clock=None):
        return MoomooFeed(
            config=cfg or config,
            capabilities=caps or capabilities,
            entitlements=rights or entitlements,
            registry=load_registry(),
            code_version="a" * 40,
            clock_ns=clock or (lambda: NOW),
            _gateway=gateway or FakeGateway(),
        )

    return SimpleNamespace(
        make=make, config=config, caps=capabilities, rights=entitlements
    )


def test_synthetic_success_is_status_only_and_canonical_sentinel_is_red(setup_feed):
    gateway = FakeGateway()
    client = setup_feed.make(gateway)
    result = client.probe(correlation_id="corr:synthetic")
    assert len(gateway.calls) == result.snapshot_attempt_count == 2
    assert gateway.calls[0] == ("US..SPX",)
    ladder = gateway.calls[1]
    assert len(ladder) == len(set(ladder)) == result.matched_count == 27
    assert len([code for code in ladder if code.startswith("US.SPXW")]) == 22
    assert result.recent_vendor_update_count == 27
    assert result.connection_state == "connected"
    assert (
        result.market_event is result.event_time_utc is result.provider_time_utc is None
    )
    assert result.bid_time_utc is result.ask_time_utc is None
    assert result.strict_replay_eligible is result.vendor_recency_verified is False
    assert result.canonical_admission == "blocked"
    assert result.sentinel_gate.effective_status == "RED"
    assert result.sentinel_gate.analysis_permitted is False
    assert {"quotes-missing", "entitlement-right-unknown"} <= set(result.reason_codes)
    assert result.storage_allowed is result.display_allowed is False
    rendered = result.model_dump_json()
    for forbidden in ("last_price", "bid_price", "ask_price", "98765.4321", "US.SPXW"):
        assert forbidden not in rendered
    client.close()
    assert gateway.closed
    with pytest.raises(FeedError, match="feed-closed"):
        client.probe(correlation_id="corr:closed")


def test_supplied_center_uses_one_snapshot_for_entire_ladder(setup_feed):
    gateway = FakeGateway()
    result = setup_feed.make(gateway).probe(
        correlation_id="corr:center", center=Decimal("5000")
    )
    assert len(gateway.calls) == result.snapshot_attempt_count == 1
    assert result.matched_count == len(gateway.calls[0])


@pytest.mark.parametrize(
    "change,reason",
    [
        ({"enabled": False, "role": "disabled"}, "source-not-enabled"),
        ({"expires_at_utc": NOW - 1}, "source-not-effective"),
        ({"evaluated_at_utc": NOW + 1}, "source-not-effective"),
    ],
)
def test_source_refusal_precedes_every_gateway_access(setup_feed, change, reason):
    caps = setup_feed.caps.model_copy(
        update={
            "rows": tuple(
                row.model_copy(update=change) if row.source == "moomoo" else row
                for row in setup_feed.caps.rows
            )
        }
    )
    gateway = FakeGateway()
    result = setup_feed.make(gateway, caps=caps).probe(correlation_id="corr:refused")
    assert gateway.calls == []
    assert reason in result.reason_codes
    assert result.received_time_utc is None
    assert result.sentinel_gate.analysis_permitted is False


def test_allowed_rights_do_not_unlock_unknown_timestamp_admission(setup_feed):
    rights = setup_feed.rights.model_copy(
        update={
            "records": tuple(
                row.model_copy(
                    update={"storage_right": "allowed", "display_right": "allowed"}
                )
                if row.source == "moomoo"
                else row
                for row in setup_feed.rights.records
            )
        }
    )
    result = setup_feed.make(rights=rights).probe(correlation_id="corr:rights")
    assert result.storage_allowed and result.display_allowed
    assert result.market_event is None
    assert result.sentinel_gate.effective_status == "RED"
    assert result.sentinel_gate.analysis_permitted is False


@pytest.mark.parametrize(
    "field,value,expected",
    [
        ("bid_price", 0, "quote-unavailable"),
        ("ask_price", 0, "quote-unavailable"),
        ("ask_price", "1", "quote-unavailable"),
        ("bid_vol", 0, "quote-unavailable"),
        ("option_valid", False, "quote-unavailable"),
        ("bid_price", float("nan"), "malformed-record"),
        ("ask_vol", -1, "malformed-record"),
        ("update_time", (NOW - 9_000_000_000) // 1_000_000, "vendor-update-stale"),
        ("update_time", (NOW + 1_000_000_000) // 1_000_000, "malformed-record"),
        ("update_time", None, "malformed-record"),
    ],
)
def test_quote_and_time_faults_suppress_analysis(setup_feed, field, value, expected):
    def response(codes):
        rows = [fixture_row(code) for code in codes]
        rows[-1][field] = value
        return rows

    result = setup_feed.make(FakeGateway(response)).probe(
        correlation_id="corr:fault", center=Decimal("5000")
    )
    assert expected in result.reason_codes
    assert result.sentinel_gate.analysis_permitted is False


@pytest.mark.parametrize(
    "response",
    [
        lambda codes: [],
        lambda codes: [fixture_row(codes[0]), fixture_row(codes[0])],
        lambda codes: [dict(fixture_row(codes[0]), code=["invalid"])],
        lambda codes: ["PRIVATE_PAYLOAD"],
        lambda codes: "PRIVATE_PAYLOAD",
        lambda codes: [fixture_row(codes[0])] * 401,
    ],
)
def test_missing_duplicate_and_malformed_snapshots_are_sanitized(setup_feed, response):
    result = setup_feed.make(FakeGateway(response)).probe(
        correlation_id="corr:shape", center=Decimal("5000")
    )
    assert result.sentinel_gate.analysis_permitted is False
    assert "PRIVATE_PAYLOAD" not in result.model_dump_json()
    assert set(result.reason_codes) & {
        "snapshot-incomplete",
        "malformed-record",
        "invalid-snapshot-shape",
    }


def test_disconnect_does_not_export_provider_error_body(setup_feed):
    def failed(codes):
        raise RuntimeError("PRIVATE_PAYLOAD signed_url=private")

    result = setup_feed.make(FakeGateway(failed)).probe(
        correlation_id="corr:disconnect"
    )
    assert result.connection_state == "disconnected"
    assert "gateway-request-failed" in result.reason_codes
    assert "PRIVATE_PAYLOAD" not in result.model_dump_json()
    assert result.sentinel_gate.analysis_permitted is False


def test_failed_ladder_does_not_reuse_bootstrap_recency_or_receipt(setup_feed):
    count = [0]

    def response(codes):
        count[0] += 1
        if count[0] > 1:
            raise RuntimeError("private")
        return [fixture_row(code) for code in codes]

    result = setup_feed.make(FakeGateway(response)).probe(correlation_id="corr:second")
    assert result.received_time_utc is None
    assert result.recent_vendor_update_count == result.matched_count == 0
    assert result.missing_record_count == result.requested_count


def test_separate_receipt_and_availability_and_regressing_clock(setup_feed):
    ticks = iter([NOW, NOW, NOW, NOW + 10, NOW + 20])
    result = setup_feed.make(clock=lambda: next(ticks)).probe(
        correlation_id="corr:clocks", center=Decimal("5000")
    )
    assert result.received_time_utc == NOW + 10
    assert result.available_time_utc == NOW + 20
    ticks = iter([NOW, NOW, NOW, NOW + 10, NOW + 5])
    with pytest.raises(FeedError, match="clock-regressed"):
        setup_feed.make(clock=lambda: next(ticks)).probe(
            correlation_id="corr:regressed", center=Decimal("5000")
        )


@pytest.mark.parametrize(
    "value",
    [
        NOW // 1_000_000,
        str(NOW // 1_000_000),
        "2026-12-15 10:00:00",
        "2026-12-15T15:00:00+00:00",
    ],
)
def test_vendor_update_formats_have_no_exchange_origin_claim(value):
    assert vendor_update_ns(value) == NOW


@pytest.mark.parametrize(
    "value",
    [
        True,
        float("nan"),
        1.5,
        -1,
        "bad",
        "2026-11-01 01:30:00",
        "2026-03-08 02:30:00",
        "2026-02-30 10:00:00",
        "9" * 5000,
        "\u00b2",
    ],
)
def test_unknown_and_ambiguous_time_shapes_are_refused(value):
    with pytest.raises(FeedError, match="vendor-time"):
        vendor_update_ns(value)


def test_code_rounding_rights_and_calendar_zone(setup_feed):
    config = setup_feed.config.model_copy(update={"strikes_each_side": 1})
    codes = build_ladder(
        Decimal("5002.5"), as_of_utc=NOW, registry=load_registry(), config=config
    )
    assert codes == (
        "US.SPXW261215C5000000",
        "US.SPXW261215P5000000",
        "US.SPXW261215C5005000",
        "US.SPXW261215P5005000",
        "US.SPXW261215C5010000",
        "US.SPXW261215P5010000",
    )
    for text in ("2026-03-09T14:00:00+00:00", "2026-11-02T15:00:00+00:00"):
        instant = ns(text)
        date = session_expiration(load_registry(), instant)
        assert date == dt.date.fromisoformat(text[:10])


@pytest.mark.parametrize(
    "text",
    [
        "2026-12-12T15:00:00+00:00",
        "2026-12-25T15:00:00+00:00",
        "2026-12-15T21:00:00+00:00",
        "2026-11-27T17:00:00+00:00",
        "2028-01-03T15:00:00+00:00",
    ],
)
def test_closed_expired_unverified_half_day_and_coverage_fail_closed(setup_feed, text):
    gateway = FakeGateway()
    result = setup_feed.make(gateway, clock=lambda: ns(text)).probe(
        correlation_id="corr:calendar"
    )
    assert gateway.calls == []
    assert result.sentinel_gate.analysis_permitted is False
    assert set(result.reason_codes) & {
        "session-not-open",
        "session-expiration-finished",
        "calendar-unavailable",
    }


def test_rolling_limiter_boundaries_and_backwards_clock():
    tick = [0]
    limiter = SnapshotLimiter(clock_ns=lambda: tick[0])
    for _ in range(60):
        limiter.reserve()
    for now in (0, 30_000_000_000):
        tick[0] = now
        with pytest.raises(FeedError, match="rate-limited"):
            limiter.reserve()
    tick[0] += 1
    limiter.reserve()
    tick[0] = 0
    with pytest.raises(FeedError, match="clock-invalid"):
        limiter.reserve()


def test_limiter_serializes_concurrent_reservations():
    limiter = SnapshotLimiter(clock_ns=lambda: 0)

    def reserve(_):
        try:
            limiter.reserve()
            return 1
        except FeedError:
            return 0

    with ThreadPoolExecutor(max_workers=8) as executor:
        assert sum(executor.map(reserve, range(80))) == 60


@pytest.mark.parametrize(
    "change",
    [
        {"host": "example.com"},
        {"host": "192.0.2.1"},
        {"max_codes_per_request": 401},
        {"snapshot_requests_per_window": 61},
        {"snapshot_window_ns": 29_000_000_000},
        {"strikes_each_side": 99},
        {"strike_increment": "0.0001"},
    ],
)
def test_configuration_cannot_exceed_connection_or_snapshot_bounds(setup_feed, change):
    with pytest.raises(ValidationError):
        FeedConfig.model_validate({**setup_feed.config.model_dump(), **change})


def test_sdk_quote_calls_and_lifecycle_are_bounded(monkeypatch, setup_feed):
    calls = []

    class Frame:
        def to_dict(self, *, orient):
            assert orient == "records"
            return [fixture_row("US..SPX")]

    class Context:
        def __init__(self, **kwargs):
            assert logging.getLogger("FTFileLog").disabled
            assert logging.getLogger("FTConsoleLog").disabled
            calls.append(kwargs)

        def set_sync_query_connect_timeout(self, timeout):
            calls.append(timeout)

        def get_market_snapshot(self, codes):
            calls.append(codes)
            return 0, Frame()

        def close(self):
            calls.append("closed")

    monkeypatch.setitem(
        sys.modules,
        "moomoo",
        SimpleNamespace(
            OpenQuoteContext=Context,
            RET_OK=0,
            SysConfig=SimpleNamespace(get_token=lambda: None),
        ),
    )
    gateway = _SdkGateway(setup_feed.config)
    assert calls == []
    assert gateway.snapshot(("US..SPX",))[0]["code"] == "US..SPX"
    gateway.close()
    assert calls == [
        {"host": "127.0.0.1", "port": 11111, "is_async_connect": True},
        5,
        ["US..SPX"],
        "closed",
    ]


@pytest.fixture
def sdk_home(monkeypatch, tmp_path):
    """The SDK creates a log directory under the home folder when imported."""
    for name in ("HOME", "USERPROFILE", "APPDATA"):
        monkeypatch.setenv(name, str(tmp_path))
    return tmp_path


def test_pinned_sdk_quote_import_without_creating_context(sdk_home):
    from moomoo import RET_OK, OpenQuoteContext

    assert importlib.metadata.version("moomoo-api") == "10.12.7208"
    assert RET_OK == 0
    assert "is_async_connect" in inspect.signature(OpenQuoteContext).parameters
    assert callable(OpenQuoteContext.get_market_snapshot)
    assert callable(OpenQuoteContext.set_sync_query_connect_timeout)


def test_pinned_sdk_response_wait_is_bounded_without_waiting(sdk_home):
    from moomoo.common.open_context_base import ReqInfo

    waits = []
    request = ReqInfo(proto_id=0, serial_no=0, req_time=0, is_sync=True)
    request.event = SimpleNamespace(wait=lambda **kwargs: waits.append(kwargs) or False)
    request.wait()
    assert waits == [{"timeout": 20}]


def test_shared_budget_survives_process_exit(tmp_path):
    path = tmp_path / "budget.json"
    budget = SharedSnapshotLimiter(path)
    for _ in range(59):
        budget.reserve()
    code = (
        "from pathlib import Path; import sys; "
        "from ceres_feed_moomoo.pacing import SharedSnapshotLimiter; "
        "SharedSnapshotLimiter(Path(sys.argv[1])).reserve()"
    )
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    allowed = subprocess.run(
        [sys.executable, "-c", code, str(path)],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert allowed.returncode == 0, allowed.stderr
    refused = subprocess.run(
        [sys.executable, "-c", code, str(path)],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert refused.returncode != 0
    assert "snapshot-rate-limited" in refused.stderr
    assert len(json.loads(path.read_text())["calls"]) == 60


def test_shared_budget_refuses_corruption_and_clock_jumps(tmp_path):
    path = tmp_path / "budget.json"
    clock = [10_000_000_000]
    wall = [100_000_000_000]
    budget = SharedSnapshotLimiter(
        path, clock_ns=lambda: clock[0], utc_ns=lambda: wall[0]
    )
    budget.reserve()
    clock[0] += 1
    wall[0] += 5_000_000_000
    with pytest.raises(FeedError, match="clock-invalid"):
        budget.reserve()
    path.write_text("not-json")
    with pytest.raises(FeedError, match="budget-invalid"):
        budget.reserve()


def test_shared_budget_lock_is_nonblocking_and_fails_closed(tmp_path):
    from ceres_feed_moomoo.pacing import _exclusive_file

    path = tmp_path / "budget.json"
    with _exclusive_file(path.with_suffix(".lock")):
        with pytest.raises(FeedError, match="budget-busy"):
            SharedSnapshotLimiter(path).reserve()


def test_import_and_help_do_not_load_sdk_or_connect():
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT / "src")
    command = "import sys; import ceres_feed_moomoo; assert 'moomoo' not in sys.modules"
    subprocess.run([sys.executable, "-c", command], check=True, env=env, timeout=30)
    result = subprocess.run(
        [sys.executable, "-m", "ceres_feed_moomoo", "--help"],
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
    )
    assert result.returncode == 0
    assert "--dry-run" in result.stdout


def test_cli_prints_diagnostics_only(monkeypatch, setup_feed, capsys):
    from ceres_feed_moomoo import __main__ as cli

    client = setup_feed.make()
    monkeypatch.setattr(cli, "MoomooFeed", lambda **kwargs: client)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "feed",
            "--dry-run",
            "--code-version",
            "a" * 40,
            "--governance-dir",
            str(ROOT / "config"),
        ],
    )
    assert cli.main() == 0
    result = json.loads(capsys.readouterr().out)
    assert result["canonical_admission"] == "blocked"
    assert result["sentinel_gate"]["analysis_permitted"] is False


def test_sdk_gateway_touches_only_allowlisted_context_methods():
    """The auth scan is a denylist; pin the exact context surface this package uses."""
    package = ROOT / "src" / "ceres_feed_moomoo"
    importers = []
    for path in sorted(package.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = (
                [alias.name for alias in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""]
                if isinstance(node, ast.ImportFrom)
                else []
            )
            if any(name.split(".")[0] == "moomoo" for name in names):
                importers.append(path.name)
    assert set(importers) == {"sdk.py"}
    tree = ast.parse((package / "sdk.py").read_text(encoding="utf-8"))
    used = {
        node.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Attribute)
        and node.value.attr == "_context"
    }
    assert used == {
        "get_market_snapshot",
        "request_history_kline",
        "subscribe",
        "get_cur_kline",
        "get_sync_conn_id",
        "set_sync_query_connect_timeout",
        "close",
    }
    # SysConfig getter is passive local state; setter is limited to App Key lifecycle.
    sysconfig_used = {
        node.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "SysConfig"
    }
    assert sysconfig_used <= {"get_token", "set_token"}
    imported = {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module == "moomoo"
        for alias in node.names
    }
    assert imported <= {"OpenQuoteContext", "RET_OK", "SysConfig"}
    for path in sorted(package.rglob("*.py")):
        assert "get_global_state" not in path.read_text(encoding="utf-8")


def test_numeric_fields_reject_absurd_integers_as_feed_errors():
    with pytest.raises(FeedError, match="invalid-numeric-field"):
        _number(10**5000)

"""U1 Unusual Whales flow read and fill-side direction evidence.

Synthetic fixtures only. The committed registry row stays disabled.
"""

from __future__ import annotations

import hashlib
import json
import sys
import threading
import tomllib
import urllib.request
from collections.abc import Mapping
from pathlib import Path

import pytest
from pydantic import ValidationError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ceres_contracts.provider_governance import (  # noqa: E402
    EntitlementRegistry,
    SourceCapabilityMatrix,
    load_yaml_model,
    require_registered_source,
)
from ceres_feed_unusual_whales import (  # noqa: E402
    AlertTag,
    DirectionScore,
    FlowClient,
    FlowConfig,
    FlowError,
    PreparedGet,
    classify_alert,
    load_config,
    load_credential,
    score_flow_payload,
)
from ceres_feed_unusual_whales.client import admit_read  # noqa: E402
from ceres_feed_unusual_whales.pacing import InFlightGate, RequestBudget  # noqa: E402
from ceres_feed_unusual_whales.timeutil import format_unix_ms, vendor_time_ns  # noqa: E402

CONFIG_DIR = ROOT / "config"
PACKAGE = ROOT / "src" / "ceres_feed_unusual_whales"
AS_OF = 1768489200000000000
LATER = AS_OF + 1_000_000_000
REGISTRY_AS_OF = 1797206400000000000
SECRET = "synthetic-uw-secret-value"
CREATED = "2026-01-15T15:00:00Z"


def _alert(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "id": "synthetic-call-ask",
        "ticker": "SPY",
        "type": "call",
        "option_chain": "SYNTHETIC-CALL",
        "created_at": CREATED,
        "has_multileg": False,
        "total_ask_side_prem": "30",
        "total_bid_side_prem": "10",
        "volume": 9,
        "open_interest": 2,
        "volume_oi_ratio": "4.5",
        "all_opening_trades": True,
        "price": "1",
        "underlying_price": "100",
    }
    base.update(overrides)
    return base


def _payload(*alerts: dict[str, object]) -> dict[str, object]:
    return {"data": list(alerts)}


def _registry() -> tuple[EntitlementRegistry, SourceCapabilityMatrix]:
    entitlements = load_yaml_model(
        CONFIG_DIR / "entitlements.yaml", EntitlementRegistry
    )
    capabilities = load_yaml_model(
        CONFIG_DIR / "source-capabilities.yaml", SourceCapabilityMatrix
    )
    return entitlements, capabilities


def _enable_source(
    capabilities: SourceCapabilityMatrix,
) -> SourceCapabilityMatrix:
    payload = capabilities.model_dump(mode="json")
    row = next(item for item in payload["rows"] if item["source"] == "unusual-whales")
    row["enabled"] = True
    row["role"] = "primary-live"
    row["intraday"] = True
    row["ingestion"] = "owner-api"
    row["feeds"] = [
        {
            "schema_version": "1.0.0",
            "instrument": "spy",
            "freshness": "live",
            "delay_seconds": 0,
            "notes": "Synthetic admission fixture.",
        }
    ]
    return SourceCapabilityMatrix.model_validate(payload)


def _grant_payload(
    entitlements: EntitlementRegistry,
) -> EntitlementRegistry:
    payload = entitlements.model_dump(mode="json")
    record = next(
        item for item in payload["records"] if item["source"] == "unusual-whales"
    )
    record["storage_right"] = "allowed"
    record["provider_payload_right"] = "allowed"
    return EntitlementRegistry.model_validate(payload)


def _enabled_config(**updates: object) -> FlowConfig:
    config = load_config().model_copy(update={"enabled": True, **updates})
    return FlowConfig.model_validate(config.model_dump(mode="json"))


class _BoomEnviron(Mapping[str, str]):
    def __getitem__(self, key: str) -> str:
        raise AssertionError(key)

    def __iter__(self):
        raise AssertionError("iter")

    def __len__(self) -> int:
        raise AssertionError("len")


class _Response:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self.body = body


def test_package_stays_outside_the_wheel_and_the_auth_scan() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    packages = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"]
    assert "src/ceres_feed_unusual_whales" not in packages
    auth = (ROOT / "tests" / "test_p1_auth.py").read_text(encoding="utf-8")
    block = auth.split("SCANNED_SOURCE_DIRS", 1)[1].split("FORBIDDEN", 1)[0]
    assert "ceres_feed_unusual_whales" not in block


def test_package_sources_avoid_forbidden_wording_and_clocks() -> None:
    import re

    clock = re.compile(r"\b\d{1,2}:\d{2}\b")
    forbidden = (
        "transmit",
        "stage",
        "cancel_order",
        "modify_order",
        "exercise",
        "place_order",
    )
    paths = sorted(PACKAGE.rglob("*.py"))
    assert paths
    for path in paths:
        source = path.read_text(encoding="utf-8")
        assert clock.findall(source) == []
        lowered = source.lower()
        for token in forbidden:
            assert token not in lowered
        assert re.search(r"\border\b", lowered) is None
        assert "datetime.now" not in source
        assert "time.time" not in source


def test_scoring_module_has_no_network_import() -> None:
    import ast

    tree = ast.parse((PACKAGE / "score.py").read_text(encoding="utf-8"))
    blocked = {"aiohttp", "http", "httpx", "requests", "socket", "urllib", "websockets"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name.split(".")[0] for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            names = [(node.module or "").split(".")[0]]
        else:
            continue
        assert not (set(names) & blocked)


def test_committed_config_stays_disabled() -> None:
    config = load_config()
    assert config.enabled is False
    assert config.max_in_flight == 3
    assert config.max_requests_per_run == 1
    assert config.response_limit == 200
    assert config.daily_request_cap is None
    assert config.websocket_enabled is False
    assert config.history_max_window_ns is None
    assert config.base_url == "https://api.unusualwhales.com"
    assert config.flow_alerts_path == "/api/option-trades/flow-alerts"
    assert config.tickers == ("SPX", "SPY")
    entitlements, capabilities = _registry()
    row = next(item for item in capabilities.rows if item.source == "unusual-whales")
    assert row.enabled is False
    assert row.role == "planned"
    assert row.ingestion == "not-wired"
    with pytest.raises(ValueError, match="not enabled"):
        require_registered_source("unusual-whales", capabilities)
    record = next(
        item for item in entitlements.records if item.source == "unusual-whales"
    )
    assert record.storage_right == "denied"
    assert record.display_right == "denied"
    assert record.provider_payload_right == "denied"
    assert record.redistribution_right == "denied"
    assert record.trading == "forbidden"
    joined = " ".join(record.rate_limits)
    assert "fail-closed" in joined


def test_config_rejects_unverified_caps() -> None:
    raw = (PACKAGE / "data" / "defaults.json").read_text(encoding="utf-8")
    payload = json.loads(raw)
    too_wide = dict(payload)
    too_wide["max_in_flight"] = 4
    with pytest.raises(ValidationError):
        FlowConfig.model_validate(too_wide)
    invented_daily = dict(payload)
    invented_daily["daily_request_cap"] = 40000
    with pytest.raises(ValidationError):
        FlowConfig.model_validate(invented_daily)
    other_host = dict(payload)
    other_host["base_url"] = "https://example.invalid"
    with pytest.raises(ValidationError):
        FlowConfig.model_validate(other_host)


def test_fill_side_sign_table_ignores_size_and_premium_magnitude() -> None:
    call_ask = classify_alert(_alert(), as_of_utc=AS_OF)
    assert call_ask.sign == 1
    assert call_ask.label == "call-ask"
    assert call_ask.fill_side == "ask"
    assert call_ask.veto is False
    assert call_ask.evidence_only is True
    assert call_ask.open_close == "not-inferred"
    assert call_ask.dealer_intent == "not-inferred"

    call_bid = classify_alert(
        _alert(type="call", total_ask_side_prem="1", total_bid_side_prem="2"),
        as_of_utc=AS_OF,
    )
    assert call_bid.label == "call-bid"
    assert call_bid.sign == -1

    put_ask = classify_alert(
        _alert(type="put", total_ask_side_prem="40", total_bid_side_prem="5"),
        as_of_utc=AS_OF,
    )
    assert put_ask.label == "put-ask"
    assert put_ask.sign == -1

    put_bid = classify_alert(
        _alert(type="put", total_ask_side_prem="5", total_bid_side_prem="40"),
        as_of_utc=AS_OF,
    )
    assert put_bid.label == "put-bid"
    assert put_bid.sign == 1

    same = classify_alert(
        _alert(total_ask_side_prem="10", total_bid_side_prem="10.0"),
        as_of_utc=AS_OF,
    )
    assert same.sign == 0
    assert same.label == "unclassified"

    multileg = classify_alert(_alert(has_multileg=True), as_of_utc=AS_OF)
    assert multileg.sign == 0
    assert multileg.label == "unclassified"

    large = classify_alert(
        _alert(total_ask_side_prem="3000", total_bid_side_prem="10"),
        as_of_utc=AS_OF,
    )
    small = classify_alert(_alert(), as_of_utc=AS_OF)
    assert large.sign == small.sign == 1


def test_volume_and_opening_flags_do_not_change_the_score() -> None:
    first = score_flow_payload(_payload(_alert()), as_of_utc=AS_OF)
    swapped = _alert(
        volume=2,
        open_interest=9,
        volume_oi_ratio="0.1",
        all_opening_trades=False,
    )
    second = score_flow_payload(_payload(swapped), as_of_utc=AS_OF)
    assert first.model_dump() == second.model_dump()
    assert first.direction == "bullish-tagged"
    assert first.veto is False
    assert first.net_sign == 1


def test_score_is_deterministic_and_not_a_veto() -> None:
    bullish = _alert(id="b")
    bearish = _alert(
        id="e",
        type="put",
        option_chain="SYNTHETIC-PUT",
        total_ask_side_prem="8",
        total_bid_side_prem="1",
    )
    another = _alert(id="c", option_chain="SYNTHETIC-CALL-2")
    forward = score_flow_payload(_payload(bearish, bullish, another), as_of_utc=AS_OF)
    reverse = score_flow_payload(_payload(another, bullish, bearish), as_of_utc=AS_OF)
    assert forward.model_dump() == reverse.model_dump()
    assert forward.direction == "mixed"
    assert forward.bullish_count == 2
    assert forward.bearish_count == 1
    assert forward.net_sign == 1
    assert forward.veto is False
    with pytest.raises(ValidationError):
        DirectionScore.model_validate({**forward.model_dump(mode="json"), "veto": True})


def test_empty_unclassified_future_and_malformed_counts() -> None:
    empty = score_flow_payload({"data": []}, as_of_utc=AS_OF)
    assert empty.direction == "insufficient"
    assert empty.input_sha256 == hashlib.sha256(b"[]").hexdigest()

    quiet = score_flow_payload(
        _payload(_alert(total_ask_side_prem="3", total_bid_side_prem="3")),
        as_of_utc=AS_OF,
    )
    assert quiet.direction == "unclassified"
    assert quiet.unclassified_count == 1
    assert quiet.bullish_count == 0

    future = score_flow_payload(_payload(_alert()), as_of_utc=AS_OF - 1)
    assert future.direction == "insufficient"
    assert future.excluded_after_as_of_count == 1
    assert future.input_sha256 == hashlib.sha256(b"[]").hexdigest()

    mixed_quality = score_flow_payload(
        _payload(_alert(), _alert(id="bad", total_ask_side_prem="-1")),
        as_of_utc=AS_OF,
    )
    assert mixed_quality.direction == "bullish-tagged"
    assert mixed_quality.malformed_count == 1
    assert mixed_quality.bullish_count == 1


def test_duplicate_identity_fails_closed() -> None:
    with pytest.raises(FlowError, match="duplicate-alert"):
        score_flow_payload(_payload(_alert(), _alert()), as_of_utc=AS_OF)
    later = _alert(created_at="2026-01-15T15:00:01Z")
    excluded = score_flow_payload(_payload(later, later), as_of_utc=AS_OF)
    assert excluded.excluded_after_as_of_count == 2
    with pytest.raises(FlowError, match="invalid-payload"):
        score_flow_payload([], as_of_utc=AS_OF)


def test_vendor_time_parses_nanoseconds_and_rejects_offsets() -> None:
    assert vendor_time_ns(CREATED) == AS_OF
    assert vendor_time_ns("2026-01-15T15:00:00.000000001Z") == AS_OF + 1
    assert format_unix_ms(AS_OF + 1_500_000) == 1768489200001
    with pytest.raises(FlowError, match="vendor-time"):
        vendor_time_ns("2026-01-15T15:00:00+00:00")
    with pytest.raises(FlowError, match="vendor-time"):
        vendor_time_ns("2026-02-31T00:00:00Z")


def test_disabled_read_does_not_touch_credentials_or_the_network(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def explode(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("network")

    monkeypatch.setattr(urllib.request, "urlopen", explode)
    entitlements, capabilities = _registry()
    client = FlowClient(
        config=load_config(),
        capabilities=capabilities,
        entitlements=entitlements,
    )
    with pytest.raises(FlowError, match="source-disabled"):
        client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ=_BoomEnviron(),
        )


def test_registry_and_entitlements_fail_closed_before_a_read() -> None:
    entitlements, capabilities = _registry()
    enabled = _enabled_config()
    with pytest.raises(FlowError, match="source-not-enabled"):
        admit_read(
            enabled,
            capabilities,
            entitlements,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )
    granted_source = _enable_source(capabilities)
    with pytest.raises(FlowError, match="entitlement-denied"):
        admit_read(
            enabled,
            granted_source,
            entitlements,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )
    granted = _grant_payload(entitlements)
    with pytest.raises(FlowError, match="ticker-not-allowlisted"):
        admit_read(
            enabled,
            granted_source,
            granted,
            as_of_utc=REGISTRY_AS_OF,
            ticker="QQQ",
        )
    with pytest.raises(FlowError, match="history-window-unconfigured"):
        admit_read(
            enabled,
            granted_source,
            granted,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            newer_than_utc=AS_OF,
            older_than_utc=LATER,
        )


def test_credential_loader_never_returns_the_secret_in_an_error(tmp_path: Path) -> None:
    env_file = tmp_path / "uw.env"
    env_file.write_text(
        "\n".join(
            (
                "# comment",
                "OTHER=nope",
                f"export UNUSUAL_WHALES_API_TOKEN='{SECRET}'",
                "",
            )
        ),
        encoding="utf-8",
    )
    assert (
        load_credential(
            "UNUSUAL_WHALES_API_TOKEN",
            {},
            env_file,
        )
        == SECRET
    )
    assert (
        load_credential(
            "UNUSUAL_WHALES_API_TOKEN",
            {"UNUSUAL_WHALES_API_TOKEN": SECRET},
            env_file,
        )
        == SECRET
    )
    with pytest.raises(FlowError, match="credential-ambiguous") as raised:
        load_credential(
            "UNUSUAL_WHALES_API_TOKEN",
            {"UNUSUAL_WHALES_API_TOKEN": "other-secret"},
            env_file,
        )
    assert SECRET not in str(raised.value)
    assert "other-secret" not in str(raised.value)
    with pytest.raises(FlowError, match="credential-missing"):
        load_credential("UNUSUAL_WHALES_API_TOKEN", {}, None)


def test_admitted_read_is_one_get_and_hides_the_credential(
    caplog: pytest.LogCaptureFixture,
) -> None:
    entitlements, capabilities = _registry()
    seen: list[PreparedGet] = []

    def transport(prepared: PreparedGet) -> _Response:
        seen.append(prepared)
        body = json.dumps(_payload(_alert())).encode()
        return _Response(200, body)

    client = FlowClient(
        config=_enabled_config(),
        capabilities=_enable_source(capabilities),
        entitlements=_grant_payload(entitlements),
        transport=transport,
    )
    with caplog.at_level(0):
        result = client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ={"UNUSUAL_WHALES_API_TOKEN": SECRET, "OTHER": "x"},
        )
    assert result.direction == "bullish-tagged"
    assert result.veto is False
    assert len(seen) == 1
    prepared = seen[0]
    assert prepared.method == "GET"
    assert prepared.url.startswith(
        "https://api.unusualwhales.com/api/option-trades/flow-alerts?"
    )
    assert SECRET not in prepared.url
    assert "all_opening" not in prepared.url
    assert "vol_greater_oi" not in prepared.url
    assert "size_greater_oi" not in prepared.url
    assert "min_volume_oi_ratio" not in prepared.url
    assert "ticker_symbol=SPY" in prepared.url
    assert "limit=200" in prepared.url
    headers = dict(prepared.headers)
    assert headers["Authorization"] == f"Bearer {SECRET}"
    dumped = result.model_dump(mode="json")
    rendered = json.dumps(dumped)
    assert SECRET not in rendered
    assert SECRET not in caplog.text
    assert "total_ask_side_prem" not in dumped
    assert "total_bid_side_prem" not in dumped


def test_request_budget_blocks_a_second_attempt() -> None:
    entitlements, capabilities = _registry()
    calls = {"n": 0}

    def transport(_prepared: PreparedGet) -> _Response:
        calls["n"] += 1
        raise RuntimeError("synthetic failure")

    client = FlowClient(
        config=_enabled_config(),
        capabilities=_enable_source(capabilities),
        entitlements=_grant_payload(entitlements),
        transport=transport,
    )
    with pytest.raises(FlowError, match="request-failed"):
        client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ={"UNUSUAL_WHALES_API_TOKEN": SECRET},
        )
    with pytest.raises(FlowError, match="request-cap"):
        client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ={"UNUSUAL_WHALES_API_TOKEN": SECRET},
        )
    assert calls["n"] == 1


def test_in_flight_gate_rejects_without_queueing() -> None:
    gate = InFlightGate(3)
    with gate, gate, gate:
        with pytest.raises(FlowError, match="concurrent-cap"):
            with gate:
                pass
    budget = RequestBudget(1)
    budget.reserve()
    with pytest.raises(FlowError, match="request-cap"):
        budget.reserve()


def test_concurrent_readers_never_exceed_three_in_flight() -> None:
    entitlements, capabilities = _registry()
    lock = threading.Lock()
    started: list[int] = []
    results: list[str] = []
    release = threading.Event()

    def transport(_prepared: PreparedGet) -> _Response:
        with lock:
            started.append(1)
        assert release.wait(2)
        return _Response(200, b'{"data":[]}')

    client = FlowClient(
        config=_enabled_config(max_requests_per_run=3, max_in_flight=3),
        capabilities=_enable_source(capabilities),
        entitlements=_grant_payload(entitlements),
        transport=transport,
    )

    def run() -> None:
        try:
            client.read_alerts(
                as_of_utc=REGISTRY_AS_OF,
                ticker="SPY",
                environ={"UNUSUAL_WHALES_API_TOKEN": SECRET},
            )
        except FlowError as error:
            results.append(str(error))
        else:
            results.append("ok")

    threads = [threading.Thread(target=run) for _ in range(5)]
    for thread in threads:
        thread.start()
    deadline = threading.Event()
    for _ in range(200):
        with lock:
            if len(started) >= 3 and results.count("concurrent-cap") >= 2:
                break
        deadline.wait(0.01)
    with lock:
        assert len(started) == 3
    assert results.count("concurrent-cap") == 2
    release.set()
    for thread in threads:
        thread.join(2)
        assert not thread.is_alive()
    assert results.count("ok") == 3
    assert sorted(results) == ["concurrent-cap", "concurrent-cap", "ok", "ok", "ok"]


def test_status_mapping_and_host_refusal() -> None:
    from ceres_feed_unusual_whales.client import (
        UrllibTransport,
        _NoRedirect,
        assert_official_url,
    )

    entitlements, capabilities = _registry()
    responses = [
        _Response(401, b'{"error":"nope"}'),
        _Response(429, b'{"code":"concurrent_limit_exceeded","current_limit":3}'),
    ]

    def transport(prepared: PreparedGet) -> _Response:
        assert prepared.url.startswith("https://api.unusualwhales.com/")
        assert SECRET not in prepared.url
        return responses.pop(0)

    client = FlowClient(
        config=_enabled_config(max_requests_per_run=3),
        capabilities=_enable_source(capabilities),
        entitlements=_grant_payload(entitlements),
        transport=transport,
    )
    with pytest.raises(FlowError, match="host-refused"):
        assert_official_url(
            "http://api.unusualwhales.com/api/option-trades/flow-alerts"
        )
    with pytest.raises(FlowError, match="auth-rejected") as rejected:
        client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ={"UNUSUAL_WHALES_API_TOKEN": SECRET},
        )
    assert "nope" not in str(rejected.value)
    with pytest.raises(FlowError, match="concurrent-cap"):
        client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ={"UNUSUAL_WHALES_API_TOKEN": SECRET},
        )
    captured: dict[str, object] = {}

    class _Body:
        status = 200

        def read(self, _n: int) -> bytes:
            return b'{"data":[]}'

        def __enter__(self) -> _Body:
            return self

        def __exit__(self, *_args: object) -> bool:
            return False

    def opener(request: urllib.request.Request, timeout: int = 0) -> _Body:
        captured["method"] = request.get_method()
        captured["timeout"] = timeout
        captured["auth"] = request.get_header("Authorization")
        return _Body()

    result = UrllibTransport(opener).open(
        PreparedGet(
            "GET",
            "https://api.unusualwhales.com/api/option-trades/flow-alerts?limit=1",
            (("Authorization", f"Bearer {SECRET}"),),
            10,
            100,
        )
    )
    assert result.status == 200
    assert captured == {
        "method": "GET",
        "timeout": 10,
        "auth": f"Bearer {SECRET}",
    }
    with pytest.raises(FlowError, match="request-failed"):
        _NoRedirect().redirect_request(
            None, None, 302, "see", {}, "https://example.invalid"
        )


def test_import_and_fixture_score_do_not_open_a_socket() -> None:
    import subprocess

    script = (
        "import urllib.request\n"
        "def boom(*args, **kwargs):\n"
        "    raise SystemExit('network')\n"
        "urllib.request.urlopen = boom\n"
        "from ceres_feed_unusual_whales import score_flow_payload\n"
        "score = score_flow_payload({'data': []}, as_of_utc=1)\n"
        "assert score.direction == 'insufficient'\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=ROOT,
        env={**__import__("os").environ, "PYTHONPATH": str(ROOT / "src")},
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_cli_refuses_and_scores_a_fixture_without_a_socket(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from ceres_feed_unusual_whales.__main__ import main

    def explode(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("network")

    monkeypatch.setattr(urllib.request, "urlopen", explode)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "ceres_feed_unusual_whales",
            "--read",
            "--as-of-utc",
            str(REGISTRY_AS_OF),
            "--governance-dir",
            str(CONFIG_DIR),
        ],
    )
    assert main() == 2
    refusal = json.loads(capsys.readouterr().out)
    assert refusal["reason"] == "source-disabled"
    assert refusal["network"] is False

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "ceres_feed_unusual_whales",
            "--fixture",
            str(PACKAGE / "data" / "fixtures" / "flow_alerts.json"),
            "--as-of-utc",
            str(LATER),
        ],
    )
    assert main() == 0
    score = json.loads(capsys.readouterr().out)
    assert score["direction"] == "mixed"
    assert score["veto"] is False
    assert score["bullish_count"] == 1
    assert score["bearish_count"] == 1
    assert score["unclassified_count"] == 1
    assert "total_ask_side_prem" not in json.dumps(score)


def test_alert_tag_cannot_flip_the_veto() -> None:
    tag = classify_alert(_alert(), as_of_utc=AS_OF)
    assert isinstance(tag, AlertTag)
    with pytest.raises(ValidationError):
        AlertTag.model_validate({**tag.model_dump(mode="json"), "sign": 2})

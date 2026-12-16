"""U1 Unusual Whales flow read and fill-side direction evidence.

Synthetic fixtures only. The committed registry row stays disabled.
"""

from __future__ import annotations

import hashlib
import json
import socket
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
    TimestampContractRegistry,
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
    *,
    freshness: str = "live",
    delay_seconds: int = 0,
    intraday: bool = True,
) -> SourceCapabilityMatrix:
    payload = capabilities.model_dump(mode="json")
    row = next(item for item in payload["rows"] if item["source"] == "unusual-whales")
    row["enabled"] = True
    row["role"] = "primary-live"
    row["intraday"] = intraday
    row["ingestion"] = "owner-api"
    row["feeds"] = [
        {
            "schema_version": "1.0.0",
            "instrument": "spy",
            "freshness": freshness,
            "delay_seconds": delay_seconds,
            "notes": "Synthetic admission fixture.",
        }
    ]
    return SourceCapabilityMatrix.model_validate(payload)


def _grant_payload(
    entitlements: EntitlementRegistry,
    **updates: object,
) -> EntitlementRegistry:
    payload = entitlements.model_dump(mode="json")
    record = next(
        item for item in payload["records"] if item["source"] == "unusual-whales"
    )
    record["storage_right"] = "allowed"
    record["provider_payload_right"] = "allowed"
    record.update(updates)
    return EntitlementRegistry.model_validate(payload)


def _timestamps() -> TimestampContractRegistry:
    return load_yaml_model(
        CONFIG_DIR / "timestamp-contracts.yaml", TimestampContractRegistry
    )


def _mapping(
    field: str,
    kind: str,
    meaning: str,
    *,
    precision: str = "unknown",
    timezone: str = "unknown",
    source_field: str | None = None,
) -> dict[str, object]:
    payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "canonical_field": field,
        "mapping_kind": kind,
        "meaning": meaning,
        "precision": precision,
        "timezone": timezone,
    }
    if source_field is not None:
        payload["source_field"] = source_field
    return payload


def _flow_contract(
    delay_seconds: int = 0, available: str = "source-field"
) -> dict[str, object]:
    if available == "source-field":
        available_mapping = _mapping(
            "available_time_utc",
            "source-field",
            "Synthetic availability is created_at plus the declared delay.",
            precision="nanosecond",
            timezone="UTC",
            source_field="created_at",
        )
    else:
        available_mapping = _mapping(
            "available_time_utc",
            "unavailable",
            "Synthetic availability is not defined.",
        )
    return {
        "schema_version": "1.0.0",
        "contract_id": "timestamp:unusual-whales-spy",
        "source": "unusual-whales",
        "record_type": "spy",
        "mappings": [
            _mapping(
                "event_time_utc",
                "unavailable",
                "Synthetic event time is unset.",
            ),
            _mapping(
                "provider_time_utc",
                "unavailable",
                "Synthetic provider time is unset.",
            ),
            _mapping(
                "received_time_utc",
                "system-receipt",
                "Synthetic receipt boundary.",
                precision="nanosecond",
                timezone="UTC",
            ),
            available_mapping,
        ],
        "strict_replay_eligible": False,
        "availability_delay_seconds": delay_seconds,
        "unknown_intraday_availability": "exclude-from-strict-replay",
        "verification_status": "owner-confirmed",
        "evidence_refs": [],
        "reviewed_at_utc": REGISTRY_AS_OF,
        "expires_at_utc": 1828742400000000000,
    }


def _with_contract(
    timestamps: TimestampContractRegistry,
    delay_seconds: int = 0,
    available: str = "source-field",
) -> TimestampContractRegistry:
    payload = timestamps.model_dump(mode="json")
    payload["contracts"].append(_flow_contract(delay_seconds, available))
    return TimestampContractRegistry.model_validate(payload)


def _ready(
    *,
    freshness: str = "live",
    delay_seconds: int = 0,
    delivery_mode: str = "live",
    entitlement_delay: int = 0,
    schema: str = "yes",
    display: str = "allowed",
    available: str = "source-field",
    include_contract: bool = True,
) -> tuple[
    FlowConfig,
    SourceCapabilityMatrix,
    EntitlementRegistry,
    TimestampContractRegistry,
]:
    entitlements, capabilities = _registry()
    capabilities = _enable_source(
        capabilities, freshness=freshness, delay_seconds=delay_seconds
    )
    entitlements = _grant_payload(
        entitlements,
        display_right=display,
        delivery_mode=delivery_mode,
        delay_seconds=entitlement_delay,
        live_history_schema_consistent=schema,
    )
    timestamps = _timestamps()
    if include_contract:
        timestamps = _with_contract(timestamps, delay_seconds, available)
    return _enabled_config(), capabilities, entitlements, timestamps


def _enabled_config(**updates: object) -> FlowConfig:
    config = load_config().model_copy(update={"enabled": True, **updates})
    return FlowConfig.model_validate(config.model_dump(mode="json"))


def _tag(alert: Mapping[str, object], **kwargs: object):
    payload = {
        "availability_delay_ns": 0,
        "as_of_utc": AS_OF,
        "requested_ticker": "SPY",
    }
    payload.update(kwargs)
    return classify_alert(alert, **payload)


def _page(payload: object, **kwargs: object):
    arguments = {
        "availability_delay_ns": 0,
        "as_of_utc": AS_OF,
        "requested_ticker": "SPY",
    }
    arguments.update(kwargs)
    return score_flow_payload(payload, **arguments)


def _client(transport: object | None = None, **config_updates: object) -> FlowClient:
    config, capabilities, entitlements, timestamps = _ready()
    if config_updates:
        config = _enabled_config(**config_updates)
    return FlowClient(
        config=config,
        capabilities=capabilities,
        entitlements=entitlements,
        timestamps=timestamps,
        transport=transport,
    )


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


def test_package_is_in_the_wheel_and_the_auth_scan() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    packages = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"]
    assert "src/ceres_feed_unusual_whales" in packages
    auth = (ROOT / "tests" / "test_p1_auth.py").read_text(encoding="utf-8")
    block = auth.split("SCANNED_SOURCE_DIRS", 1)[1].split("FORBIDDEN", 1)[0]
    assert "ceres_feed_unusual_whales" in block
    assert "SANCTIONED_URLLIB_IMPORTS" in auth
    assert "ceres_feed_unusual_whales/client.py" in auth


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
    assert config.api_key_env == "UNUSUAL_WHALES_API_KEY"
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
    call_ask = _tag(_alert(), as_of_utc=AS_OF)
    assert call_ask.sign == 1
    assert call_ask.label == "call-ask"
    assert call_ask.fill_side == "ask"
    assert call_ask.veto is False
    assert call_ask.evidence_only is True
    assert call_ask.open_close == "not-inferred"
    assert call_ask.dealer_intent == "not-inferred"

    call_bid = _tag(
        _alert(type="call", total_ask_side_prem="1", total_bid_side_prem="2"),
        as_of_utc=AS_OF,
    )
    assert call_bid.label == "call-bid"
    assert call_bid.sign == -1

    put_ask = _tag(
        _alert(type="put", total_ask_side_prem="40", total_bid_side_prem="5"),
        as_of_utc=AS_OF,
    )
    assert put_ask.label == "put-ask"
    assert put_ask.sign == -1

    put_bid = _tag(
        _alert(type="put", total_ask_side_prem="5", total_bid_side_prem="40"),
        as_of_utc=AS_OF,
    )
    assert put_bid.label == "put-bid"
    assert put_bid.sign == 1

    same = _tag(
        _alert(total_ask_side_prem="10", total_bid_side_prem="10.0"),
        as_of_utc=AS_OF,
    )
    assert same.sign == 0
    assert same.label == "unclassified"

    multileg = _tag(_alert(has_multileg=True), as_of_utc=AS_OF)
    assert multileg.sign == 0
    assert multileg.label == "unclassified"

    large = _tag(
        _alert(total_ask_side_prem="3000", total_bid_side_prem="10"),
        as_of_utc=AS_OF,
    )
    small = _tag(_alert(), as_of_utc=AS_OF)
    assert large.sign == small.sign == 1


def test_volume_and_opening_flags_do_not_change_the_score() -> None:
    first = _page(_payload(_alert()), as_of_utc=AS_OF)
    swapped = _alert(
        volume=2,
        open_interest=9,
        volume_oi_ratio="0.1",
        all_opening_trades=False,
    )
    second = _page(_payload(swapped), as_of_utc=AS_OF)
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
    forward = _page(_payload(bearish, bullish, another), as_of_utc=AS_OF)
    reverse = _page(_payload(another, bullish, bearish), as_of_utc=AS_OF)
    assert forward.model_dump() == reverse.model_dump()
    assert forward.direction == "mixed"
    assert forward.bullish_count == 2
    assert forward.bearish_count == 1
    assert forward.net_sign == 1
    assert forward.veto is False
    with pytest.raises(ValidationError):
        DirectionScore.model_validate({**forward.model_dump(mode="json"), "veto": True})


def test_empty_unclassified_future_and_malformed_counts() -> None:
    empty = _page({"data": []}, as_of_utc=AS_OF)
    assert empty.direction == "insufficient"
    assert empty.input_sha256 == hashlib.sha256(b"[]").hexdigest()

    quiet = _page(
        _payload(_alert(total_ask_side_prem="3", total_bid_side_prem="3")),
        as_of_utc=AS_OF,
    )
    assert quiet.direction == "unclassified"
    assert quiet.unclassified_count == 1
    assert quiet.bullish_count == 0

    future = _page(_payload(_alert()), as_of_utc=AS_OF - 1)
    assert future.direction == "insufficient"
    assert future.excluded_after_as_of_count == 1
    assert future.input_sha256 == hashlib.sha256(b"[]").hexdigest()

    mixed_quality = _page(
        _payload(_alert(), _alert(id="bad", total_ask_side_prem="-1")),
        as_of_utc=AS_OF,
    )
    assert mixed_quality.direction == "bullish-tagged"
    assert mixed_quality.malformed_count == 1
    assert mixed_quality.bullish_count == 1


def test_duplicate_identity_fails_closed() -> None:
    with pytest.raises(FlowError, match="duplicate-alert"):
        _page(_payload(_alert(), _alert()), as_of_utc=AS_OF)
    later = _alert(created_at="2026-01-15T15:00:01Z")
    excluded = _page(_payload(later, later), as_of_utc=AS_OF)
    assert excluded.excluded_after_as_of_count == 2
    with pytest.raises(FlowError, match="invalid-payload"):
        _page([], as_of_utc=AS_OF)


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

    monkeypatch.setattr(urllib.request, "build_opener", explode)
    monkeypatch.setattr(socket, "create_connection", explode)
    entitlements, capabilities = _registry()
    client = FlowClient(
        config=load_config(),
        capabilities=capabilities,
        entitlements=entitlements,
        timestamps=_timestamps(),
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
    timestamps = _timestamps()
    with pytest.raises(FlowError, match="source-not-enabled"):
        admit_read(
            enabled,
            capabilities,
            entitlements,
            timestamps,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )
    granted_source = _enable_source(capabilities)
    with pytest.raises(FlowError, match="entitlement-denied"):
        admit_read(
            enabled,
            granted_source,
            entitlements,
            timestamps,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )
    stored = _grant_payload(entitlements)
    with pytest.raises(FlowError, match="display-denied"):
        admit_read(
            enabled,
            granted_source,
            stored,
            timestamps,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )
    displayed = _grant_payload(entitlements, display_right="allowed")
    with pytest.raises(FlowError, match="delivery-mode-unknown"):
        admit_read(
            enabled,
            granted_source,
            displayed,
            timestamps,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )
    delivered = _grant_payload(
        entitlements,
        display_right="allowed",
        delivery_mode="live",
    )
    with pytest.raises(FlowError, match="schema-consistency-unknown"):
        admit_read(
            enabled,
            granted_source,
            delivered,
            timestamps,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )
    explicit = _grant_payload(
        entitlements,
        display_right="allowed",
        delivery_mode="live",
        live_history_schema_consistent="yes",
    )
    with pytest.raises(FlowError, match="timestamp-contract-missing"):
        admit_read(
            enabled,
            granted_source,
            explicit,
            timestamps,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )
    with pytest.raises(FlowError, match="ticker-not-allowlisted"):
        admit_read(
            enabled,
            granted_source,
            explicit,
            timestamps,
            as_of_utc=REGISTRY_AS_OF,
            ticker="QQQ",
        )
    undefined = _with_contract(timestamps, available="unavailable")
    with pytest.raises(FlowError, match="availability-undefined"):
        admit_read(
            enabled,
            granted_source,
            explicit,
            undefined,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )
    end_of_day = _enable_source(
        capabilities, freshness="end-of-day", delay_seconds=86400
    )
    with pytest.raises(FlowError, match="source-use-contradiction"):
        admit_read(
            enabled,
            end_of_day,
            explicit,
            _with_contract(timestamps),
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )
    delayed = _enable_source(capabilities, freshness="delayed", delay_seconds=900)
    with pytest.raises(FlowError, match="source-use-contradiction"):
        admit_read(
            enabled,
            delayed,
            explicit,
            _with_contract(timestamps, delay_seconds=900),
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )
    config, ready_source, ready_rights, ready_times = _ready()
    assert (
        admit_read(
            config,
            ready_source,
            ready_rights,
            ready_times,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        ).delay_ns
        == 0
    )
    with pytest.raises(FlowError, match="history-window-lookahead"):
        admit_read(
            config,
            ready_source,
            ready_rights,
            ready_times,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            newer_than_utc=REGISTRY_AS_OF - 1,
            older_than_utc=REGISTRY_AS_OF + 1,
        )
    with pytest.raises(FlowError, match="history-window-unconfigured"):
        admit_read(
            config,
            ready_source,
            ready_rights,
            ready_times,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            newer_than_utc=REGISTRY_AS_OF - 1_000_000_000,
            older_than_utc=REGISTRY_AS_OF,
        )


def test_credential_loader_never_returns_the_secret_in_an_error(tmp_path: Path) -> None:
    env_file = tmp_path / "uw.env"
    env_file.write_text(
        "\n".join(
            (
                "# comment",
                "OTHER=nope",
                f"export UNUSUAL_WHALES_API_KEY='{SECRET}'",
                "",
            )
        ),
        encoding="utf-8",
    )
    assert (
        load_credential(
            "UNUSUAL_WHALES_API_KEY",
            {},
            env_file,
        )
        == SECRET
    )
    assert (
        load_credential(
            "UNUSUAL_WHALES_API_KEY",
            {"UNUSUAL_WHALES_API_KEY": SECRET},
            env_file,
        )
        == SECRET
    )
    with pytest.raises(FlowError, match="credential-ambiguous") as raised:
        load_credential(
            "UNUSUAL_WHALES_API_KEY",
            {"UNUSUAL_WHALES_API_KEY": "other-secret"},
            env_file,
        )
    assert SECRET not in str(raised.value)
    assert "other-secret" not in str(raised.value)
    with pytest.raises(FlowError, match="credential-missing"):
        load_credential("UNUSUAL_WHALES_API_KEY", {}, None)


def test_admitted_read_is_one_get_and_hides_the_credential(
    caplog: pytest.LogCaptureFixture,
) -> None:
    seen: list[PreparedGet] = []

    def transport(prepared: PreparedGet) -> _Response:
        seen.append(prepared)
        body = json.dumps(_payload(_alert())).encode()
        return _Response(200, body)

    client = _client(transport)
    with caplog.at_level(0):
        result = client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ={"UNUSUAL_WHALES_API_KEY": SECRET, "OTHER": "x"},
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
    assert SECRET not in repr(prepared)
    assert "<redacted>" in repr(prepared)
    dumped = result.model_dump(mode="json")
    rendered = json.dumps(dumped)
    assert SECRET not in rendered
    assert SECRET not in caplog.text
    assert "total_ask_side_prem" not in dumped
    assert "total_bid_side_prem" not in dumped


def test_request_budget_blocks_a_second_attempt() -> None:
    calls = {"n": 0}

    def transport(_prepared: PreparedGet) -> _Response:
        calls["n"] += 1
        raise RuntimeError("synthetic failure")

    client = _client(transport)
    with pytest.raises(FlowError, match="request-failed"):
        client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ={"UNUSUAL_WHALES_API_KEY": SECRET},
        )
    with pytest.raises(FlowError, match="request-cap"):
        client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ={"UNUSUAL_WHALES_API_KEY": SECRET},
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
    lock = threading.Lock()
    started: list[int] = []
    results: list[str] = []
    release = threading.Event()

    def transport(_prepared: PreparedGet) -> _Response:
        with lock:
            started.append(1)
        assert release.wait(2)
        return _Response(200, b'{"data":[]}')

    client = _client(transport, max_requests_per_run=3, max_in_flight=3)

    def run() -> None:
        try:
            client.read_alerts(
                as_of_utc=REGISTRY_AS_OF,
                ticker="SPY",
                environ={"UNUSUAL_WHALES_API_KEY": SECRET},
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

    responses = [
        _Response(401, b'{"error":"nope"}'),
        _Response(429, b'{"code":"concurrent_limit_exceeded","current_limit":3}'),
    ]

    def transport(prepared: PreparedGet) -> _Response:
        assert prepared.url.startswith("https://api.unusualwhales.com/")
        assert SECRET not in prepared.url
        return responses.pop(0)

    client = _client(transport, max_requests_per_run=3)
    with pytest.raises(FlowError, match="host-refused"):
        assert_official_url(
            "http://api.unusualwhales.com/api/option-trades/flow-alerts"
        )
    with pytest.raises(FlowError, match="auth-rejected") as rejected:
        client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ={"UNUSUAL_WHALES_API_KEY": SECRET},
        )
    assert "nope" not in str(rejected.value)
    with pytest.raises(FlowError, match="concurrent-cap"):
        client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ={"UNUSUAL_WHALES_API_KEY": SECRET},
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

    config, capabilities, entitlements, timestamps = _ready()
    ticket = admit_read(
        config,
        capabilities,
        entitlements,
        timestamps,
        as_of_utc=REGISTRY_AS_OF,
        ticker="SPY",
    ).ticket
    prepared = PreparedGet(
        "GET",
        "https://api.unusualwhales.com/api/option-trades/flow-alerts?limit=1",
        (("Authorization", f"Bearer {SECRET}"),),
        10,
        100,
    )
    result = UrllibTransport(opener).open(prepared, admitted=ticket)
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
        "import socket\n"
        "import urllib.request\n"
        "def boom(*args, **kwargs):\n"
        "    raise SystemExit('network')\n"
        "urllib.request.build_opener = boom\n"
        "socket.create_connection = boom\n"
        "from ceres_feed_unusual_whales import score_flow_payload\n"
        "score = score_flow_payload(\n"
        "    {'data': []},\n"
        "    as_of_utc=1,\n"
        "    availability_delay_ns=0,\n"
        "    requested_ticker='SPY',\n"
        ")\n"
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

    monkeypatch.setattr(urllib.request, "build_opener", explode)
    monkeypatch.setattr(socket, "create_connection", explode)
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


def test_todo_verify_contract_is_refused() -> None:
    config, capabilities, entitlements, timestamps = _ready()
    payload = timestamps.model_dump(mode="json")
    matched = [
        item for item in payload["contracts"] if item["source"] == "unusual-whales"
    ]
    assert len(matched) == 1
    matched[0]["verification_status"] = "todo-verify"
    unverified = TimestampContractRegistry.model_validate(payload)
    with pytest.raises(FlowError, match="timestamp-contract-unverified"):
        admit_read(
            config,
            capabilities,
            entitlements,
            unverified,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )


def test_schema_consistency_no_is_refused() -> None:
    config, capabilities, entitlements, timestamps = _ready(schema="no")
    with pytest.raises(FlowError, match="schema-consistency-refused"):
        admit_read(
            config,
            capabilities,
            entitlements,
            timestamps,
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
        )


def test_classify_alert_requires_the_requested_ticker() -> None:
    with pytest.raises(TypeError):
        classify_alert(_alert(), as_of_utc=AS_OF, availability_delay_ns=0)
    with pytest.raises(FlowError, match="excluded-ticker"):
        classify_alert(
            _alert(),
            as_of_utc=AS_OF,
            availability_delay_ns=0,
            requested_ticker=None,
        )


def test_credential_failure_retires_the_admission_ticket() -> None:
    from ceres_feed_unusual_whales.client import _LIVE_TICKETS

    before = dict(_LIVE_TICKETS)
    client = _client()
    with pytest.raises(FlowError, match="credential-missing"):
        client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ={},
        )
    assert _LIVE_TICKETS == before


def test_admission_ticket_is_single_use() -> None:
    import copy

    from ceres_feed_unusual_whales.client import UrllibTransport

    calls: list[str] = []

    class _Once:
        status = 200

        def read(self, _n: int) -> bytes:
            return b"{}"

        def __enter__(self) -> _Once:
            return self

        def __exit__(self, *_args: object) -> bool:
            return False

    def opener(*_args: object, **_kwargs: object) -> _Once:
        calls.append("open")
        return _Once()

    def explode(*_args: object, **_kwargs: object) -> None:
        calls.append("socket")
        raise AssertionError("network")

    config, capabilities, entitlements, timestamps = _ready()
    ticket = admit_read(
        config,
        capabilities,
        entitlements,
        timestamps,
        as_of_utc=REGISTRY_AS_OF,
        ticker="SPY",
    ).ticket
    cloned = copy.copy(ticket)
    prepared = PreparedGet(
        "GET",
        "https://api.unusualwhales.com/api/option-trades/flow-alerts",
        (),
        1,
        8,
    )
    refused = UrllibTransport(explode)
    with pytest.raises(FlowError, match="not-admitted"):
        refused.open(prepared, admitted=object())
    with pytest.raises(FlowError, match="not-admitted"):
        refused.open(prepared, admitted=cloned)
    assert calls == []
    opened = UrllibTransport(opener).open(prepared, admitted=ticket)
    assert opened.status == 200
    assert calls == ["open"]
    with pytest.raises(FlowError, match="not-admitted"):
        refused.open(prepared, admitted=ticket)
    with pytest.raises(FlowError, match="not-admitted"):
        refused.open(prepared, admitted=cloned)
    assert calls == ["open"]


def test_transport_refuses_without_an_admitted_read() -> None:
    from ceres_feed_unusual_whales.client import UrllibTransport

    def explode(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("network")

    transport = UrllibTransport(explode)
    with pytest.raises(FlowError, match="not-admitted"):
        transport.open(
            PreparedGet(
                "GET",
                "https://api.unusualwhales.com/api/option-trades/flow-alerts",
                (),
                1,
                8,
            )
        )


def test_alert_tag_cannot_flip_the_veto() -> None:
    tag = _tag(_alert(), as_of_utc=AS_OF)
    assert isinstance(tag, AlertTag)
    with pytest.raises(ValidationError):
        AlertTag.model_validate({**tag.model_dump(mode="json"), "sign": 2})


def test_delay_ticker_and_bad_vendor_time_do_not_vote() -> None:
    held = _page(_payload(_alert()), availability_delay_ns=1_000_000_000)
    assert held.direction == "insufficient"
    assert held.excluded_after_as_of_count == 1
    assert held.bullish_count == 0
    released = _page(
        _payload(_alert()),
        as_of_utc=AS_OF + 1_000_000_000,
        availability_delay_ns=1_000_000_000,
    )
    assert released.bullish_count == 1

    other = _page(
        _payload(_alert(id="qqq", ticker="QQQ", option_chain="SYNTHETIC-QQQ"))
    )
    assert other.excluded_ticker_count == 1
    assert other.malformed_count == 0
    assert other.bullish_count == 0

    early = _page(_payload(_alert(created_at="1969-12-31T23:59:59Z")))
    assert early.malformed_count == 1
    assert early.direction == "insufficient"
    shifted = _page(_payload(_alert(created_at="2026-01-15T15:00:00+00:00")))
    assert shifted.malformed_count == 1

    numbered = _page(_payload(_alert(total_ask_side_prem=30, total_bid_side_prem=10)))
    assert numbered.malformed_count == 1
    floated = _page(
        _payload(_alert(total_ask_side_prem=30.0, total_bid_side_prem=10.0))
    )
    assert floated.malformed_count == 1


def test_unknown_row_cannot_reach_a_credential_or_a_socket() -> None:
    entitlements, capabilities = _registry()
    client = FlowClient(
        config=_enabled_config(),
        capabilities=_enable_source(capabilities),
        entitlements=_grant_payload(entitlements),
        timestamps=_timestamps(),
        transport=lambda _prepared: (_ for _ in ()).throw(AssertionError("transport")),
    )
    with pytest.raises(FlowError, match="display-denied"):
        client.read_alerts(
            as_of_utc=REGISTRY_AS_OF,
            ticker="SPY",
            environ=_BoomEnviron(),
        )


def test_matching_delay_excludes_an_alert_until_it_is_available() -> None:
    config, capabilities, entitlements, timestamps = _ready(
        freshness="delayed",
        delay_seconds=900,
        delivery_mode="delayed",
        entitlement_delay=900,
    )
    seen: list[int] = []

    def transport(_prepared: PreparedGet) -> _Response:
        seen.append(1)
        body = json.dumps(_payload(_alert(created_at="2026-12-14T00:00:00Z"))).encode()
        return _Response(200, body)

    client = FlowClient(
        config=config,
        capabilities=capabilities,
        entitlements=entitlements,
        timestamps=timestamps,
        transport=transport,
    )
    result = client.read_alerts(
        as_of_utc=REGISTRY_AS_OF,
        ticker="SPY",
        environ={"UNUSUAL_WHALES_API_KEY": SECRET},
    )
    assert seen == [1]
    assert result.bullish_count == 0
    assert result.excluded_after_as_of_count == 1


def test_two_clients_share_one_process_gate() -> None:
    lock = threading.Lock()
    depth = {"n": 0, "max": 0}
    results: list[str] = []
    release = threading.Event()

    def transport(_prepared: PreparedGet) -> _Response:
        with lock:
            depth["n"] += 1
            depth["max"] = max(depth["max"], depth["n"])
        assert release.wait(2)
        with lock:
            depth["n"] -= 1
        return _Response(200, b'{"data":[]}')

    first = _client(transport, max_requests_per_run=3, max_in_flight=3)
    second = _client(transport, max_requests_per_run=3, max_in_flight=3)

    def run(client: FlowClient) -> None:
        try:
            client.read_alerts(
                as_of_utc=REGISTRY_AS_OF,
                ticker="SPY",
                environ={"UNUSUAL_WHALES_API_KEY": SECRET},
            )
        except FlowError as error:
            results.append(str(error))
        else:
            results.append("ok")

    threads = [threading.Thread(target=run, args=(first,)) for _ in range(3)]
    threads.extend(threading.Thread(target=run, args=(second,)) for _ in range(3))
    for thread in threads:
        thread.start()
    pause = threading.Event()
    for _ in range(200):
        with lock:
            held = depth["n"] == 3 and results.count("concurrent-cap") == 3
        if held:
            break
        pause.wait(0.01)
    with lock:
        assert depth["max"] == 3
    assert results.count("concurrent-cap") == 3
    release.set()
    for thread in threads:
        thread.join(2)
        assert not thread.is_alive()
    assert results.count("ok") == 3
    assert depth["n"] == 0

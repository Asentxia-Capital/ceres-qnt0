from __future__ import annotations

import ast
import builtins
import inspect
import json
import os
import socket
import subprocess
import urllib.request
from copy import deepcopy
from pathlib import Path

import jsonschema
import pytest
from pydantic import ValidationError

from ceres_contracts import (
    EntitlementRegistry,
    IbkrSyntheticReadOnlyAdapter,
    ProviderAdapterResult,
    ProviderEntitlement,
    ProviderTimestampContract,
    SourceCapabilityMatrix,
    SyntheticIbkrOptionQuote,
    TimestampContractRegistry,
    load_yaml_model,
    provider_boundary,
    validate_governance_bundle,
)
from ceres_contracts.schema import SCHEMA_PATH

FIXTURE_DIR = Path(__file__).parent / "fixtures"
CONFIG_DIR = Path(__file__).parents[1] / "config"
SCHEMA = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
P1_ADAPTER = pytest.mark.__getattr__("P1-ADAPTER")


def load_fixture(name: str) -> dict[str, object]:
    return json.loads((FIXTURE_DIR / name).read_text(encoding="utf-8"))


def fixture_adapter() -> tuple[
    IbkrSyntheticReadOnlyAdapter,
    SyntheticIbkrOptionQuote,
]:
    entitlement = ProviderEntitlement.model_validate(
        load_fixture("ibkr_synthetic_entitlement.json")
    )
    timestamp_contract = ProviderTimestampContract.model_validate(
        load_fixture("ibkr_synthetic_timestamp_contract.json")
    )
    record = SyntheticIbkrOptionQuote.model_validate(
        load_fixture("ibkr_synthetic_option_quote.json")
    )
    return (
        IbkrSyntheticReadOnlyAdapter(
            entitlement=entitlement,
            timestamp_contract=timestamp_contract,
        ),
        record,
    )


@P1_ADAPTER
def test_synthetic_ibkr_fixture_maps_to_canonical_market_event() -> None:
    adapter, record = fixture_adapter()
    receipt_time = 1796913000002000000

    result = adapter.adapt(
        record,
        received_time_utc=receipt_time,
        as_of_utc=receipt_time,
    )

    assert result.quality_state == "green"
    assert result.strict_replay_eligible is False
    assert result.reason_codes == ()
    assert result.market_event is not None
    event = result.market_event
    assert event.source == "ibkr"
    assert event.source_symbol == record.source_symbol
    assert event.canonical_symbol == "SPXW"
    assert event.event_time_utc == record.fixture_event_time_utc
    assert event.provider_time_utc == record.fixture_provider_time_utc
    assert event.received_time_utc == receipt_time
    assert event.available_time_utc == receipt_time
    assert event.entitlement_policy == "entitlement:ibkr-synthetic-fixture"
    assert event.raw_payload_ref is None


@P1_ADAPTER
@pytest.mark.parametrize(
    ("model", "fixture"),
    [
        (SyntheticIbkrOptionQuote, "ibkr_synthetic_option_quote.json"),
    ],
)
def test_synthetic_adapter_models_have_schema_parity(
    model: type,
    fixture: str,
) -> None:
    payload = load_fixture(fixture)
    definition = {
        "$ref": f"#/$defs/{model.__name__}",
        "$defs": SCHEMA["$defs"],
    }

    model.model_validate(payload)
    jsonschema.validate(payload, definition)

    invalid = deepcopy(payload)
    invalid["unexpected"] = True
    with pytest.raises(ValidationError):
        model.model_validate(invalid)
    with pytest.raises(jsonschema.exceptions.ValidationError):
        jsonschema.validate(invalid, definition)


@P1_ADAPTER
def test_adapter_result_schema_is_published_with_canonical_market_event() -> None:
    adapter, record = fixture_adapter()
    result = adapter.adapt(
        record,
        received_time_utc=1796913000002000000,
        as_of_utc=1796913000002000000,
    )
    definition = {
        "$ref": "#/$defs/ProviderAdapterResult",
        "$defs": SCHEMA["$defs"],
    }

    jsonschema.validate(result.model_dump(mode="json"), definition)


@P1_ADAPTER
def test_operational_ibkr_governance_bundle_remains_fail_closed() -> None:
    entitlements = load_yaml_model(
        CONFIG_DIR / "entitlements.yaml",
        EntitlementRegistry,
    )
    capabilities = load_yaml_model(
        CONFIG_DIR / "source-capabilities.yaml",
        SourceCapabilityMatrix,
    )
    timestamps = load_yaml_model(
        CONFIG_DIR / "timestamp-contracts.yaml",
        TimestampContractRegistry,
    )

    validate_governance_bundle(entitlements, capabilities, timestamps)
    entitlement = next(
        record for record in entitlements.records if record.source == "ibkr"
    )
    timestamp_contract = next(
        contract
        for contract in timestamps.contracts
        if contract.source == "ibkr" and contract.record_type == "es"
    )
    as_of_utc = 1797206400000000000
    assert entitlement.allows_storage(as_of_utc) is False
    assert entitlement.allows_display(as_of_utc) is False
    assert entitlement.trading == "forbidden"
    assert timestamp_contract.strict_replay_eligible is True
    assert timestamp_contract.availability_delay_seconds == 600
    assert timestamp_contract.is_strict_replay_eligible(as_of_utc) is True
    with pytest.raises(ValueError, match="synthetic IBKR entitlement policy"):
        IbkrSyntheticReadOnlyAdapter(
            entitlement=entitlement,
            timestamp_contract=timestamp_contract,
        )


@P1_ADAPTER
@pytest.mark.parametrize(
    ("record_mutation", "expected_reason"),
    [
        ({"connection_state": "disconnected"}, "provider-disconnected"),
        ({"quality_state": "red"}, "source-quality-red"),
        ({"quality_state": "unknown"}, "source-quality-unknown"),
    ],
)
def test_provider_health_or_quality_suppresses_output(
    record_mutation: dict[str, str],
    expected_reason: str,
) -> None:
    payload = load_fixture("ibkr_synthetic_option_quote.json")
    payload.update(record_mutation)
    record = SyntheticIbkrOptionQuote.model_validate(payload)
    adapter, _ = fixture_adapter()

    result = adapter.adapt(
        record,
        received_time_utc=1796913000002000000,
        as_of_utc=1796913000002000000,
    )

    assert result.market_event is None
    assert result.quality_state == "red"
    assert result.reason_codes == (expected_reason,)


@P1_ADAPTER
def test_stale_heartbeat_suppresses_output() -> None:
    adapter, record = fixture_adapter()

    result = adapter.adapt(
        record,
        received_time_utc=1796913000002000000,
        as_of_utc=1796913006002000000,
    )

    assert result.market_event is None
    assert result.reason_codes == ("heartbeat-stale",)


@P1_ADAPTER
def test_fresh_heartbeat_does_not_mask_stale_quote() -> None:
    adapter, record = fixture_adapter()
    as_of_utc = 1796913006002000000
    record = record.model_copy(update={"last_heartbeat_time_utc": as_of_utc})

    result = adapter.adapt(
        record,
        received_time_utc=1796913000002000000,
        as_of_utc=as_of_utc,
    )

    assert result.market_event is None
    assert result.reason_codes == ("provider-stale",)


@P1_ADAPTER
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("reviewed_at_utc", 1796913000002000001),
        ("expires_at_utc", 1796913000002000000),
    ],
)
def test_timestamp_contract_effective_period_is_enforced(
    field: str,
    value: int,
) -> None:
    entitlement = ProviderEntitlement.model_validate(
        load_fixture("ibkr_synthetic_entitlement.json")
    )
    contract_payload = load_fixture("ibkr_synthetic_timestamp_contract.json")
    contract_payload[field] = value
    timestamp_contract = ProviderTimestampContract.model_validate(contract_payload)
    adapter = IbkrSyntheticReadOnlyAdapter(
        entitlement=entitlement,
        timestamp_contract=timestamp_contract,
    )
    record = SyntheticIbkrOptionQuote.model_validate(
        load_fixture("ibkr_synthetic_option_quote.json")
    )
    as_of_utc = 1796913000002000000

    result = adapter.adapt(
        record,
        received_time_utc=1796913000002000000,
        as_of_utc=as_of_utc,
    )

    assert result.market_event is None
    assert result.reason_codes == ("timestamp-contract-not-effective",)


@P1_ADAPTER
def test_entitlement_revocation_suppresses_output() -> None:
    adapter, record = fixture_adapter()

    result = adapter.adapt(
        record,
        received_time_utc=1796913000002000000,
        as_of_utc=4102444800000000000,
    )

    assert result.market_event is None
    assert result.reason_codes == ("entitlement-storage-not-allowed",)


@P1_ADAPTER
def test_adapter_rejects_duck_typed_governance_objects() -> None:
    entitlement = ProviderEntitlement.model_validate(
        load_fixture("ibkr_synthetic_entitlement.json")
    )
    timestamp_contract = ProviderTimestampContract.model_validate(
        load_fixture("ibkr_synthetic_timestamp_contract.json")
    )

    class DuckEntitlement:
        source = entitlement.source
        delivery_mode = entitlement.delivery_mode

        def allows_storage(self, as_of_utc: int) -> bool:
            return True

    with pytest.raises(TypeError, match="validated ProviderEntitlement"):
        IbkrSyntheticReadOnlyAdapter(
            entitlement=DuckEntitlement(),  # type: ignore[arg-type]
            timestamp_contract=timestamp_contract,
        )

    with pytest.raises(TypeError, match="validated ProviderTimestampContract"):
        IbkrSyntheticReadOnlyAdapter(
            entitlement=entitlement,
            timestamp_contract=object(),  # type: ignore[arg-type]
        )


@P1_ADAPTER
def test_adapter_revalidates_model_construct_bypasses() -> None:
    entitlement = ProviderEntitlement.model_validate(
        load_fixture("ibkr_synthetic_entitlement.json")
    )
    timestamp_contract = ProviderTimestampContract.model_validate(
        load_fixture("ibkr_synthetic_timestamp_contract.json")
    )
    invalid_entitlement_payload = entitlement.model_dump()
    invalid_entitlement_payload["source"] = "IBKR"
    invalid_entitlement = ProviderEntitlement.model_construct(
        **invalid_entitlement_payload
    )

    with pytest.raises(ValidationError):
        IbkrSyntheticReadOnlyAdapter(
            entitlement=invalid_entitlement,
            timestamp_contract=timestamp_contract,
        )

    adapter, record = fixture_adapter()
    invalid_record_payload = record.model_dump()
    invalid_record_payload["fixture_only"] = False
    invalid_record = SyntheticIbkrOptionQuote.model_construct(**invalid_record_payload)
    with pytest.raises(ValidationError):
        adapter.adapt(
            invalid_record,
            received_time_utc=1796913000002000000,
            as_of_utc=1796913000002000000,
        )


@P1_ADAPTER
def test_synthetic_fixture_marker_cannot_be_disabled() -> None:
    payload = load_fixture("ibkr_synthetic_option_quote.json")
    payload["fixture_only"] = False

    with pytest.raises(ValidationError):
        SyntheticIbkrOptionQuote.model_validate(payload)


@P1_ADAPTER
@pytest.mark.parametrize("stale_after_ns", [60_000_000_001, 9_000_000_000_000_000])
def test_synthetic_stale_window_is_bounded(stale_after_ns: int) -> None:
    payload = load_fixture("ibkr_synthetic_option_quote.json")
    payload["stale_after_ns"] = stale_after_ns

    with pytest.raises(ValidationError):
        SyntheticIbkrOptionQuote.model_validate(payload)


@P1_ADAPTER
def test_synthetic_stale_window_accepts_maximum() -> None:
    payload = load_fixture("ibkr_synthetic_option_quote.json")
    payload["stale_after_ns"] = 60_000_000_000

    assert SyntheticIbkrOptionQuote.model_validate(payload)


@P1_ADAPTER
def test_synthetic_fixture_cannot_claim_live_delivery() -> None:
    payload = load_fixture("ibkr_synthetic_entitlement.json")
    payload["delivery_mode"] = "live"
    entitlement = ProviderEntitlement.model_validate(payload)
    timestamp_contract = ProviderTimestampContract.model_validate(
        load_fixture("ibkr_synthetic_timestamp_contract.json")
    )

    with pytest.raises(ValueError, match="offline synthetic fixtures only"):
        IbkrSyntheticReadOnlyAdapter(
            entitlement=entitlement,
            timestamp_contract=timestamp_contract,
        )


@P1_ADAPTER
@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        (
            "entitlement_policy",
            "entitlement:ibkr-read-only-target",
            "synthetic IBKR entitlement policy",
        ),
        ("data_classification", "raw-provider", "normalized fixtures"),
        ("display_right", "allowed", "denied display and retention rights"),
    ],
)
def test_adapter_rejects_non_fixture_ibkr_entitlement(
    field: str,
    value: str,
    message: str,
) -> None:
    payload = load_fixture("ibkr_synthetic_entitlement.json")
    payload[field] = value
    entitlement = ProviderEntitlement.model_validate(payload)
    timestamp_contract = ProviderTimestampContract.model_validate(
        load_fixture("ibkr_synthetic_timestamp_contract.json")
    )

    with pytest.raises(ValueError, match=message):
        IbkrSyntheticReadOnlyAdapter(
            entitlement=entitlement,
            timestamp_contract=timestamp_contract,
        )


@P1_ADAPTER
def test_synthetic_fixture_cannot_enable_strict_replay() -> None:
    payload = load_fixture("ibkr_synthetic_timestamp_contract.json")
    payload["strict_replay_eligible"] = True
    payload["verification_status"] = "owner-confirmed"
    contract = ProviderTimestampContract.model_validate(payload)
    entitlement = ProviderEntitlement.model_validate(
        load_fixture("ibkr_synthetic_entitlement.json")
    )

    with pytest.raises(ValueError, match="cannot enable strict replay"):
        IbkrSyntheticReadOnlyAdapter(
            entitlement=entitlement,
            timestamp_contract=contract,
        )


@P1_ADAPTER
def test_published_result_rejects_reason_codes_and_other_sources() -> None:
    adapter, record = fixture_adapter()
    result = adapter.adapt(
        record,
        received_time_utc=1796913000002000000,
        as_of_utc=1796913000002000000,
    )
    assert result.market_event is not None

    with pytest.raises(ValidationError, match="cannot carry reason_codes"):
        ProviderAdapterResult.model_validate(
            result.model_copy(update={"reason_codes": ("provider-stale",)}).model_dump()
        )

    databento_event = result.market_event.model_copy(update={"source": "databento"})
    with pytest.raises(ValidationError, match="only ibkr source events"):
        ProviderAdapterResult.model_validate(
            result.model_copy(update={"market_event": databento_event}).model_dump()
        )


@P1_ADAPTER
def test_suppressed_result_rejects_unconstrained_reason_code() -> None:
    with pytest.raises(ValidationError):
        ProviderAdapterResult.model_validate(
            {
                "schema_version": "1.0.0",
                "market_event": None,
                "quality_state": "red",
                "strict_replay_eligible": False,
                "reason_codes": ("invented-reason",),
            }
        )


@P1_ADAPTER
def test_adapter_exposes_no_transport_credentials_or_write_operations() -> None:
    source = Path(inspect.getsourcefile(provider_boundary)).read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported_modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported_modules.add(node.module.split(".")[0])
    assert imported_modules.isdisjoint(
        {
            "aiohttp",
            "httpx",
            "ib_async",
            "ib_insync",
            "ibapi",
            "requests",
            "socket",
            "urllib",
        }
    )
    adapter_signature = inspect.signature(IbkrSyntheticReadOnlyAdapter.adapt)
    assert "credential" not in str(adapter_signature).lower()
    public_methods = {
        name
        for name in IbkrSyntheticReadOnlyAdapter.__dict__
        if not name.startswith("_")
    }
    assert public_methods == {"adapt"}


@P1_ADAPTER
def test_runtime_adapter_cannot_reach_network_or_process_io(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def forbidden(*args: object, **kwargs: object) -> object:
        raise AssertionError("adapter attempted network or process I/O")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "socket", forbidden)
    monkeypatch.setattr(urllib.request, "urlopen", forbidden)
    monkeypatch.setattr(subprocess, "Popen", forbidden)
    monkeypatch.setattr(os, "system", forbidden)
    real_import = builtins.__import__

    def guarded_import(
        name: str,
        globals: dict[str, object] | None = None,
        locals: dict[str, object] | None = None,
        fromlist: tuple[str, ...] = (),
        level: int = 0,
    ) -> object:
        if name.split(".", 1)[0] in {
            "aiohttp",
            "http",
            "httpx",
            "requests",
            "socket",
            "subprocess",
            "urllib",
            "websockets",
        }:
            raise AssertionError(f"adapter dynamically imported {name}")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", guarded_import)
    adapter, record = fixture_adapter()

    result = adapter.adapt(
        record,
        received_time_utc=1796913000002000000,
        as_of_utc=1796913000002000000,
    )

    assert result.market_event is not None


@P1_ADAPTER
def test_non_spxw_or_non_synthetic_input_is_rejected() -> None:
    payload = load_fixture("ibkr_synthetic_option_quote.json")
    payload["source_symbol"] = "SPX-ACTUAL-CONTRACT"
    with pytest.raises(ValidationError):
        SyntheticIbkrOptionQuote.model_validate(payload)

    payload = load_fixture("ibkr_synthetic_option_quote.json")
    payload["broker_write_endpoint"] = "/orders"
    with pytest.raises(ValidationError):
        SyntheticIbkrOptionQuote.model_validate(payload)

from __future__ import annotations

import json
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path

import jsonschema
import pytest
from pydantic import ValidationError
from pydantic.type_adapter import TypeAdapter

from ceres_contracts.contracts import (
    CANONICAL_CONTRACT_MODELS,
    CANONICAL_CONTRACT_NAMES,
    FORBIDDEN_ALIAS_NAMES,
    AnalysisResult,
    AuditRecord,
    CodeVersion,
    EntitlementPolicy,
    EvidenceClaim,
    ExactDecimal,
    FeatureSet,
    FeatureVersion,
    MarketEvent,
    MarketSnapshot,
    OwnerConfigReference,
    PolicyDecision,
    PolicyVersion,
    PriceValue,
    ReplayManifest,
    TradeSuggestion,
    VersionedIdentifier,
)
from ceres_contracts.schema import SCHEMA_PATH, render_schema

FIXTURE_DIR = Path(__file__).parent / "fixtures"


def load_fixture(name: str) -> dict[str, object]:
    return json.loads((FIXTURE_DIR / name).read_text())


def validation_result(callback: Callable[[], object]) -> bool:
    try:
        callback()
    except (ValidationError, jsonschema.exceptions.ValidationError):
        return False
    return True


def assert_validation_parity(
    *,
    pydantic_call: Callable[[], object],
    json_schema_call: Callable[[], object],
    expected: bool,
) -> None:
    pydantic_valid = validation_result(pydantic_call)
    json_schema_valid = validation_result(json_schema_call)
    assert pydantic_valid is json_schema_valid is expected


@pytest.mark.parametrize(
    ("fixture", "model"),
    [
        ("market_event.json", MarketEvent),
        ("market_snapshot.json", MarketSnapshot),
        ("feature_set.json", FeatureSet),
        ("evidence_claim.json", EvidenceClaim),
        ("trade_suggestion.json", TradeSuggestion),
        ("analysis_result.json", AnalysisResult),
        ("policy_decision.json", PolicyDecision),
        ("audit_record.json", AuditRecord),
    ],
)
def test_synthetic_fixtures_validate(fixture: str, model: type) -> None:
    instance = model.model_validate(load_fixture(fixture))
    assert instance.schema_version == "1.0.0"


def test_canonical_names_and_aliases() -> None:
    assert tuple(CANONICAL_CONTRACT_MODELS) == CANONICAL_CONTRACT_NAMES
    assert set(FORBIDDEN_ALIAS_NAMES).isdisjoint(CANONICAL_CONTRACT_MODELS)


def test_market_event_timestamp_ordering_is_exact() -> None:
    fixture = load_fixture("market_event.json")
    fixture["available_time_utc"] = fixture["event_time_utc"] - 1
    with pytest.raises(ValidationError):
        MarketEvent.model_validate(fixture)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("100", True),
        ("0.05", True),
        (100, False),
        (100.0, False),
        (True, False),
        ("1e2", True),
        (" 100", False),
        ("-0", True),
        ("", False),
    ],
)
def test_exact_decimal_wire_parity(value: object, expected: bool) -> None:
    schema = json.loads(SCHEMA_PATH.read_text())
    payload = {
        "schema_version": "1.0.0",
        "value": value,
        "tick_size": "0.05",
        "multiplier": "100",
        "currency": "USD",
    }
    assert_validation_parity(
        pydantic_call=lambda: PriceValue.model_validate(payload),
        json_schema_call=lambda: jsonschema.validate(
            payload,
            schema["$defs"]["PriceValue"],
        ),
        expected=expected,
    )


def test_decimal_object_is_accepted_from_python() -> None:
    price = PriceValue.model_validate(
        {
            "schema_version": "1.0.0",
            "value": Decimal("100"),
            "tick_size": Decimal("0.05"),
            "multiplier": Decimal("100"),
            "currency": "USD",
        }
    )
    assert price.value == Decimal("100")


@pytest.mark.parametrize(
    ("adapter", "property_schema", "valid", "invalid"),
    [
        (
            TypeAdapter(ExactDecimal),
            ("PriceValue", "value"),
            "100",
            "100\n",
        ),
        (
            TypeAdapter(ExactDecimal),
            ("PriceValue", "value"),
            "1e308",
            "1e309",
        ),
        (
            TypeAdapter(ExactDecimal),
            ("PriceValue", "value"),
            "1e-999999999999999999",
            "1e-9999999999999999999",
        ),
        (
            TypeAdapter(VersionedIdentifier),
            ("MarketEvent", "event_id"),
            "market-event:1",
            "market-event:1\n",
        ),
        (
            TypeAdapter(OwnerConfigReference),
            ("PolicyDecision", "owner_config_version"),
            "owner-config:1",
            "owner-config:1\n",
        ),
        (
            TypeAdapter(CodeVersion),
            ("AuditRecord", "code_version"),
            "0" * 40,
            "0" * 40 + "\n",
        ),
        (
            TypeAdapter(PolicyVersion),
            ("PolicyDecision", "policy_version"),
            "policy:1",
            "policy:1\n",
        ),
        (
            TypeAdapter(FeatureVersion),
            ("FeatureSet", "feature_version"),
            "feature:1",
            "feature:1\n",
        ),
        (
            TypeAdapter(EntitlementPolicy),
            ("MarketEvent", "entitlement_policy"),
            "entitlement:synthetic",
            "entitlement:synthetic\n",
        ),
    ],
)
def test_pattern_field_parity(
    adapter: TypeAdapter,
    property_schema: tuple[str, str],
    valid: str,
    invalid: str,
) -> None:
    schema = json.loads(SCHEMA_PATH.read_text())
    model_name, field_name = property_schema
    property_definition = schema["$defs"][model_name]["properties"][field_name]
    for value, expected in ((valid, True), (invalid, False)):
        assert_validation_parity(
            pydantic_call=lambda value=value: adapter.validate_python(value),
            json_schema_call=lambda value=value: jsonschema.validate(
                value,
                property_definition,
            ),
            expected=expected,
        )


def test_schema_version_is_required() -> None:
    fixture = load_fixture("market_event.json")
    fixture.pop("schema_version")
    with pytest.raises(ValidationError):
        MarketEvent.model_validate(fixture)


@pytest.mark.parametrize(
    "source_watermarks",
    [
        {"source": -1},
        {"source": 1.0},
    ],
)
def test_market_snapshot_watermarks_are_strict_non_negative(
    source_watermarks: dict[str, object],
) -> None:
    fixture = load_fixture("market_snapshot.json")
    fixture["source_watermarks"] = source_watermarks
    with pytest.raises(ValidationError):
        MarketSnapshot.model_validate(fixture)


@pytest.mark.parametrize(
    "source_watermarks",
    [
        {"source": -1},
        {"source": 1.0},
    ],
)
def test_replay_manifest_watermarks_are_strict_non_negative(
    source_watermarks: dict[str, object],
) -> None:
    with pytest.raises(ValidationError):
        ReplayManifest.model_validate(
            {
                "manifest_id": "manifest:1",
                "replay_id": "replay:1",
                "seed": 0,
                "source_watermarks": source_watermarks,
                "event_ids": [],
                "start_time_utc": 0,
                "end_time_utc": 1,
                "created_time_utc": 2,
            }
        )


def test_unknown_snapshot_quality_is_not_rejected() -> None:
    fixture = load_fixture("market_snapshot.json")
    fixture["quality_state"] = "unknown"
    fixture["actionability"] = "informational-only"
    snapshot = MarketSnapshot.model_validate(fixture)
    assert snapshot.quality_state == "unknown"


def test_unbounded_trade_suggestion_is_rejected() -> None:
    fixture = load_fixture("trade_suggestion.json")
    fixture["maximum_loss"]["amount"] = "0"
    with pytest.raises(ValidationError):
        TradeSuggestion.model_validate(fixture)


def test_schema_is_checked_in() -> None:
    assert SCHEMA_PATH.read_text() == render_schema()

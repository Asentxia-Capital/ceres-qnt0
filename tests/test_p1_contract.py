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
    SUBORDINATE_RECORD_MODELS,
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
    exact_remainder,
)
from ceres_contracts.schema import SCHEMA_PATH, render_schema

FIXTURE_DIR = Path(__file__).parent / "fixtures"

P1_CONTRACT_01 = pytest.mark.__getattr__("P1-CONTRACT-01")
P1_CONTRACT_02 = pytest.mark.__getattr__("P1-CONTRACT-02")
P1_CONTRACT_03 = pytest.mark.__getattr__("P1-CONTRACT-03")
P1_CONTRACT_04 = pytest.mark.__getattr__("P1-CONTRACT-04")
P1_CONTRACT_05 = pytest.mark.__getattr__("P1-CONTRACT-05")
P1_CONTRACT_06 = pytest.mark.__getattr__("P1-CONTRACT-06")
P1_CONTRACT_07 = pytest.mark.__getattr__("P1-CONTRACT-07")
P1_CONTRACT_08 = pytest.mark.__getattr__("P1-CONTRACT-08")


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


def iter_exact_decimal_property_schemas(
    schema: dict[str, object],
) -> list[dict[str, object]]:
    exact_pattern = schema["$defs"]["PriceValue"]["properties"]["value"]["pattern"]
    matches: list[dict[str, object]] = []

    def walk(value: object) -> None:
        if isinstance(value, dict):
            if value.get("type") == "string" and value.get("pattern") == exact_pattern:
                matches.append(value)
            for child in value.values():
                walk(child)
        elif isinstance(value, list):
            for child in value:
                walk(child)

    walk(schema)
    return matches


def iter_pattern_property_cases(
    schema: dict[str, object],
) -> list[tuple[TypeAdapter, dict[str, object], str, str]]:
    pattern_cases = {
        schema["$defs"]["MarketEvent"]["properties"]["event_id"]["pattern"]: (
            TypeAdapter(VersionedIdentifier),
            "market-event:1",
            "market-event:1\n",
        ),
        schema["$defs"]["PolicyDecision"]["properties"]["owner_config_version"][
            "pattern"
        ]: (
            TypeAdapter(OwnerConfigReference),
            "owner-config:1",
            "owner-config:1\n",
        ),
        schema["$defs"]["AuditRecord"]["properties"]["code_version"]["pattern"]: (
            TypeAdapter(CodeVersion),
            "0" * 40,
            "0" * 40 + "\n",
        ),
        schema["$defs"]["PolicyDecision"]["properties"]["policy_version"]["pattern"]: (
            TypeAdapter(PolicyVersion),
            "policy:1",
            "policy:1\n",
        ),
        schema["$defs"]["FeatureSet"]["properties"]["feature_version"]["pattern"]: (
            TypeAdapter(FeatureVersion),
            "feature:1",
            "feature:1\n",
        ),
        schema["$defs"]["MarketEvent"]["properties"]["entitlement_policy"]["pattern"]: (
            TypeAdapter(EntitlementPolicy),
            "entitlement:synthetic",
            "entitlement:synthetic\n",
        ),
    }
    cases: list[tuple[TypeAdapter, dict[str, object], str, str]] = []
    for model_definition in schema["$defs"].values():
        for property_schema in model_definition.get("properties", {}).values():
            pattern_case = pattern_cases.get(property_schema.get("pattern"))
            if pattern_case is not None:
                adapter, valid, invalid = pattern_case
                cases.append((adapter, property_schema, valid, invalid))
    return cases


SCHEMA = json.loads(SCHEMA_PATH.read_text())
EXACT_DECIMAL_PROPERTY_SCHEMAS = iter_exact_decimal_property_schemas(SCHEMA)
PATTERN_FIELD_CASES = iter_pattern_property_cases(SCHEMA)


@P1_CONTRACT_01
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


@P1_CONTRACT_02
def test_subordinate_record_models_are_versioned() -> None:
    assert set(SUBORDINATE_RECORD_MODELS) == {
        "InstrumentDefinition",
        "Bar",
        "Zone",
        "StructureState",
        "FlowState",
        "Scenario",
        "PositionObservation",
        "ChartDelta",
        "PolicyDecision",
        "AuditRecord",
        "ReplayManifest",
    }
    for model in SUBORDINATE_RECORD_MODELS.values():
        assert model.model_fields["schema_version"].is_required()
        assert model.model_json_schema()["properties"]["schema_version"]["const"] == (
            "1.0.0"
        )


@P1_CONTRACT_03
def test_canonical_names_and_aliases() -> None:
    assert list(CANONICAL_CONTRACT_MODELS) == [
        "MarketEvent",
        "MarketSnapshot",
        "FeatureSet",
        "EvidenceClaim",
        "AnalysisResult",
        "TradeSuggestion",
    ]
    assert CANONICAL_CONTRACT_NAMES == (
        "MarketEvent",
        "MarketSnapshot",
        "FeatureSet",
        "EvidenceClaim",
        "AnalysisResult",
        "TradeSuggestion",
    )
    assert FORBIDDEN_ALIAS_NAMES == (
        "MarketData",
        "CurrentMarket",
        "SnapshotData",
        "MarketContext",
    )


@P1_CONTRACT_04
def test_market_event_timestamp_ordering_is_exact() -> None:
    fixture = load_fixture("market_event.json")
    fixture["available_time_utc"] = fixture["event_time_utc"] - 1
    with pytest.raises(ValidationError):
        MarketEvent.model_validate(fixture)


@P1_CONTRACT_05
def test_evidence_claim_suggestion_actionability() -> None:
    fixture = load_fixture("evidence_claim.json")
    fixture["actionability"] = "informational-only"
    with pytest.raises(ValidationError):
        EvidenceClaim.model_validate(fixture)


@P1_CONTRACT_04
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
        ("NaN", False),
        ("Infinity", False),
        ("-Infinity", False),
        ("+1", True),
        ("9e308", True),
        ("1.8e308", True),
        ("1" * 29, False),
        ("1" * 310, False),
        ("1" * 5000, False),
    ],
)
@pytest.mark.parametrize(
    "property_schema",
    EXACT_DECIMAL_PROPERTY_SCHEMAS,
    ids=[
        f"decimal-property-{index}"
        for index in range(len(EXACT_DECIMAL_PROPERTY_SCHEMAS))
    ],
)
def test_exact_decimal_wire_parity(
    value: object,
    expected: bool,
    property_schema: dict[str, object],
) -> None:
    adapter = TypeAdapter(ExactDecimal)
    assert_validation_parity(
        pydantic_call=lambda: adapter.validate_python(value),
        json_schema_call=lambda: jsonschema.validate(value, property_schema),
        expected=expected,
    )


@P1_CONTRACT_04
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
        ("NaN", False),
        ("Infinity", False),
        ("-Infinity", False),
        ("+1", True),
        ("9e308", True),
        ("1" * 29, False),
        ("1" * 310, False),
        ("1" * 5000, False),
    ],
)
def test_price_value_wire_schema_parity(value: object, expected: bool) -> None:
    property_schema = SCHEMA["$defs"]["PriceValue"]["properties"]["value"]
    assert_validation_parity(
        pydantic_call=lambda: PriceValue.model_validate(
            {
                "schema_version": "1.0.0",
                "value": value,
                "tick_size": "0.05",
                "multiplier": "100",
                "currency": "USD",
            }
        ),
        json_schema_call=lambda: jsonschema.validate(value, property_schema),
        expected=expected,
    )


@P1_CONTRACT_04
@pytest.mark.parametrize(
    ("value", "tick_size"),
    [
        ("9e308", "1e-18"),
        ("1e308", "0.05"),
    ],
)
def test_large_exact_remainder_is_computable(
    value: str,
    tick_size: str,
) -> None:
    price = PriceValue.model_validate(
        {
            "schema_version": "1.0.0",
            "value": value,
            "tick_size": tick_size,
            "multiplier": "100",
            "currency": "USD",
        }
    )
    assert exact_remainder(price.value, price.tick_size) == 0


@P1_CONTRACT_04
@pytest.mark.parametrize(
    ("value", "tick_size"),
    [
        ("9e308", "7e-18"),
        ("1", "1e-999999999999999999"),
    ],
)
def test_large_invalid_or_excessive_remainder_is_rejected(
    value: str, tick_size: str
) -> None:
    with pytest.raises(ValidationError):
        PriceValue.model_validate(
            {
                "schema_version": "1.0.0",
                "value": value,
                "tick_size": tick_size,
                "multiplier": "100",
                "currency": "USD",
            }
        )


@P1_CONTRACT_04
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


@P1_CONTRACT_04
@pytest.mark.parametrize(
    "value",
    [Decimal("1E+500"), Decimal("1" * 29), Decimal("NaN"), Decimal("Infinity")],
)
def test_out_of_bounds_decimal_object_is_rejected(
    value: Decimal,
) -> None:
    with pytest.raises(ValidationError):
        PriceValue.model_validate(
            {
                "schema_version": "1.0.0",
                "value": value,
                "tick_size": "0.05",
                "multiplier": "100",
                "currency": "USD",
            }
        )


@P1_CONTRACT_04
@pytest.mark.parametrize(
    "value",
    [Decimal("1E-999"), Decimal("1.234567890123456789012345678e+308")],
)
def test_decimal_object_serializes_within_schema(value: Decimal) -> None:
    adapter = TypeAdapter(ExactDecimal)
    validated = adapter.validate_python(value)
    wire = json.loads(adapter.dump_json(validated))
    for property_schema in EXACT_DECIMAL_PROPERTY_SCHEMAS:
        jsonschema.validate(wire, property_schema)
    assert Decimal(wire) == value


@P1_CONTRACT_04
def test_large_wire_decimal_serializes_within_schema() -> None:
    adapter = TypeAdapter(ExactDecimal)
    validated = adapter.validate_python("99e308")
    wire = json.loads(adapter.dump_json(validated))
    for property_schema in EXACT_DECIMAL_PROPERTY_SCHEMAS:
        jsonschema.validate(wire, property_schema)
    assert Decimal(wire) == validated


@P1_CONTRACT_04
def test_exact_remainder_converts_invalid_operation_to_value_error() -> None:
    with pytest.raises(ValueError):
        exact_remainder(Decimal("sNaN"), Decimal("1"))


@P1_CONTRACT_04
@pytest.mark.parametrize(
    ("adapter", "property_schema", "valid", "invalid"),
    PATTERN_FIELD_CASES,
)
def test_pattern_field_parity(
    adapter: TypeAdapter,
    property_schema: dict[str, object],
    valid: str,
    invalid: str,
) -> None:
    for value, expected in ((valid, True), (invalid, False)):
        assert_validation_parity(
            pydantic_call=lambda value=value: adapter.validate_python(value),
            json_schema_call=lambda value=value: jsonschema.validate(
                value,
                property_schema,
            ),
            expected=expected,
        )


@P1_CONTRACT_07
def test_malformed_policy_publication_lineage_is_rejected() -> None:
    fixture = load_fixture("trade_suggestion.json")
    fixture.pop("policy_decision_id")
    with pytest.raises(ValidationError):
        TradeSuggestion.model_validate(fixture)

    audit_fixture = load_fixture("audit_record.json")
    audit_fixture["policy_decision_id"] = "policy-decision:synthetic-001"
    audit_fixture["snapshot_id"] = "market-snapshot:synthetic-001"
    audit_fixture["record_id"] = "trade-suggestion:synthetic-001"
    audit = AuditRecord.model_validate(audit_fixture)
    assert audit.policy_decision_id == "policy-decision:synthetic-001"
    assert audit.snapshot_id == "market-snapshot:synthetic-001"
    assert audit.record_id == "trade-suggestion:synthetic-001"


@P1_CONTRACT_08
def test_policy_decision_and_publication_audit_are_separate() -> None:
    policy_fixture = load_fixture("policy_decision.json")
    policy_fixture["publication_action"] = "published"
    with pytest.raises(ValidationError):
        PolicyDecision.model_validate(policy_fixture)

    audit_fixture = load_fixture("audit_record.json")
    audit_fixture["decision"] = "allow"
    with pytest.raises(ValidationError):
        AuditRecord.model_validate(audit_fixture)


@P1_CONTRACT_08
def test_trade_suggestion_rejects_transmit_and_audit_rejects_decision() -> None:
    suggestion_fixture = load_fixture("trade_suggestion.json")
    suggestion_fixture["transmit"] = True
    with pytest.raises(ValidationError):
        TradeSuggestion.model_validate(suggestion_fixture)

    audit_fixture = load_fixture("audit_record.json")
    audit_fixture["bounded_maximum_loss"] = {
        "schema_version": "1.0.0",
        "amount": "250.00",
        "currency": "USD",
    }
    with pytest.raises(ValidationError):
        AuditRecord.model_validate(audit_fixture)


@P1_CONTRACT_01
def test_schema_version_is_required() -> None:
    fixture = load_fixture("market_event.json")
    fixture.pop("schema_version")
    with pytest.raises(ValidationError):
        MarketEvent.model_validate(fixture)


@P1_CONTRACT_04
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


@P1_CONTRACT_04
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
    payload = {
        "schema_version": "1.0.0",
        "manifest_id": "manifest:1",
        "replay_id": "replay:1",
        "seed": 0,
        "source_watermarks": {"source": 0},
        "event_ids": [],
        "start_time_utc": 0,
        "end_time_utc": 1,
        "created_time_utc": 2,
    }
    accepted = ReplayManifest.model_validate(payload)
    assert accepted.source_watermarks["source"] == 0
    payload["source_watermarks"] = source_watermarks
    with pytest.raises(ValidationError, match="source_watermarks"):
        ReplayManifest.model_validate(payload)


@P1_CONTRACT_04
def test_validated_watermark_mappings_are_immutable() -> None:
    snapshot = MarketSnapshot.model_validate(load_fixture("market_snapshot.json"))
    manifest = ReplayManifest.model_validate(
        {
            "schema_version": "1.0.0",
            "manifest_id": "manifest:1",
            "replay_id": "replay:1",
            "seed": 0,
            "source_watermarks": {"source": 0},
            "event_ids": [],
            "start_time_utc": 0,
            "end_time_utc": 1,
            "created_time_utc": 2,
        }
    )
    snapshot_key = next(iter(snapshot.source_watermarks))
    with pytest.raises(TypeError):
        snapshot.source_watermarks[snapshot_key] = snapshot.source_watermarks[
            snapshot_key
        ]
    with pytest.raises(TypeError):
        manifest.source_watermarks["source"] = 1
    assert type(snapshot.model_dump()["source_watermarks"]) is dict
    assert type(manifest.model_dump()["source_watermarks"]) is dict
    assert (
        MarketSnapshot.model_validate(snapshot.model_dump()).source_watermarks[
            snapshot_key
        ]
        == snapshot.source_watermarks[snapshot_key]
    )


@P1_CONTRACT_04
def test_unknown_snapshot_quality_is_not_rejected() -> None:
    fixture = load_fixture("market_snapshot.json")
    fixture["quality_state"] = "unknown"
    fixture["actionability"] = "informational-only"
    snapshot = MarketSnapshot.model_validate(fixture)
    assert snapshot.quality_state == "unknown"


@P1_CONTRACT_06
def test_unbounded_trade_suggestion_is_rejected() -> None:
    fixture = load_fixture("trade_suggestion.json")
    fixture["maximum_loss"]["amount"] = "0"
    with pytest.raises(ValidationError):
        TradeSuggestion.model_validate(fixture)


@P1_CONTRACT_01
def test_schema_is_checked_in() -> None:
    assert SCHEMA_PATH.read_text() == render_schema()

from __future__ import annotations

import json
from collections.abc import Callable
from copy import deepcopy
from pathlib import Path
from typing import Any

import jsonschema
import pytest
import yaml
from pydantic import ValidationError

from ceres_contracts import (
    CAPABILITY_DIMENSIONS,
    REGISTERED_SOURCES,
    CapabilityAssessment,
    EntitlementRegistry,
    ProviderEntitlement,
    ProviderTimestampContract,
    SourceCapabilityMatrix,
    SourceCapabilityRow,
    TimestampContractRegistry,
    TimestampMapping,
    load_yaml_model,
    validate_data_source_registry,
    validate_governance_bundle,
)
from ceres_contracts.schema import SCHEMA_PATH

FIXTURE_DIR = Path(__file__).parent / "fixtures"
CONFIG_DIR = Path(__file__).parents[1] / "config"
SCHEMA = json.loads(SCHEMA_PATH.read_text())
P1_ENTITLEMENTS = pytest.mark.__getattr__("P1-ENTITLEMENTS")
P1_CAPABILITIES = pytest.mark.__getattr__("P1-CAPABILITIES")
P1_TIMESTAMPS = pytest.mark.__getattr__("P1-TIMESTAMPS")


def load_fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURE_DIR / name).read_text())


def validation_result(callback: Callable[[], object]) -> bool:
    try:
        callback()
    except (ValidationError, jsonschema.exceptions.ValidationError, ValueError):
        return False
    return True


def assert_schema_parity(model: type, payload: dict[str, Any], valid: bool) -> None:
    definition = {
        "$ref": f"#/$defs/{model.__name__}",
        "$defs": SCHEMA["$defs"],
    }
    assert validation_result(lambda: model.model_validate(payload)) is valid
    assert validation_result(lambda: jsonschema.validate(payload, definition)) is valid


@pytest.mark.parametrize(
    ("model", "payload"),
    [
        pytest.param(
            ProviderEntitlement,
            load_fixture("provider_entitlement.json"),
            marks=P1_ENTITLEMENTS,
        ),
        pytest.param(
            EntitlementRegistry,
            {
                "schema_version": "1.0.0",
                "records": [load_fixture("provider_entitlement.json")],
            },
            marks=P1_ENTITLEMENTS,
        ),
        pytest.param(
            CapabilityAssessment,
            load_fixture("source_capability_matrix.json")["rows"][0]["assessments"][0],
            marks=P1_CAPABILITIES,
        ),
        pytest.param(
            SourceCapabilityRow,
            load_fixture("source_capability_matrix.json")["rows"][0],
            marks=P1_CAPABILITIES,
        ),
        pytest.param(
            SourceCapabilityMatrix,
            load_fixture("source_capability_matrix.json"),
            marks=P1_CAPABILITIES,
        ),
        pytest.param(
            TimestampMapping,
            load_fixture("provider_timestamp_contract.json")["mappings"][0],
            marks=P1_TIMESTAMPS,
        ),
        pytest.param(
            ProviderTimestampContract,
            load_fixture("provider_timestamp_contract.json"),
            marks=P1_TIMESTAMPS,
        ),
        pytest.param(
            TimestampContractRegistry,
            {
                "schema_version": "1.0.0",
                "contracts": [load_fixture("provider_timestamp_contract.json")],
            },
            marks=P1_TIMESTAMPS,
        ),
    ],
)
def test_new_models_have_json_schema_parity(
    model: type, payload: dict[str, Any]
) -> None:
    assert_schema_parity(model, payload, True)
    invalid = deepcopy(payload)
    invalid["unexpected"] = True
    assert_schema_parity(model, invalid, False)


@P1_ENTITLEMENTS
@pytest.mark.parametrize("right", ["storage", "display"])
@pytest.mark.parametrize(
    ("status", "as_of_utc", "expected"),
    [
        ("verified", 1704067200000000000, True),
        ("owner-confirmed", 1704067200000000000, True),
        ("proposal", 1704067200000000000, False),
        ("todo-verify", 1704067200000000000, False),
        ("owner-confirmed", 1704067199999999999, False),
        ("owner-confirmed", 4102444800000000000, False),
    ],
)
def test_provider_entitlement_current_rights(
    right: str, status: str, as_of_utc: int, expected: bool
) -> None:
    payload = load_fixture("provider_entitlement.json")
    payload["verification_status"] = status
    if status == "verified":
        payload["evidence_refs"] = ["synthetic:verified"]
    entitlement = ProviderEntitlement.model_validate(payload)

    method = (
        entitlement.allows_storage if right == "storage" else entitlement.allows_display
    )
    assert method(as_of_utc) is expected


@P1_ENTITLEMENTS
@pytest.mark.parametrize("right", ["storage_right", "display_right"])
@pytest.mark.parametrize("value", ["denied", "unknown"])
def test_provider_entitlement_nonallowed_right_never_allows(
    right: str, value: str
) -> None:
    payload = load_fixture("provider_entitlement.json")
    payload[right] = value
    if right == "storage_right":
        payload["retention_right"] = "denied"
        payload["retention_days"] = None
    entitlement = ProviderEntitlement.model_validate(payload)
    method = (
        entitlement.allows_storage
        if right == "storage_right"
        else entitlement.allows_display
    )

    assert method(1704067200000000000) is False


@P1_ENTITLEMENTS
@pytest.mark.parametrize("classification", ["raw-opra", "raw-provider"])
def test_raw_data_cannot_be_redistributed(classification: str) -> None:
    payload = load_fixture("provider_entitlement.json")
    payload["data_classification"] = classification
    payload["redistribution_right"] = "unknown"

    with pytest.raises(ValidationError, match="redistribution must be denied"):
        ProviderEntitlement.model_validate(payload)


@P1_ENTITLEMENTS
def test_opra_source_cannot_bypass_raw_opra_classification() -> None:
    payload = load_fixture("provider_entitlement.json")
    payload["source"] = "opra-vendor"
    payload["data_classification"] = "raw-provider"
    payload["redistribution_right"] = "denied"

    with pytest.raises(ValidationError, match="raw-opra"):
        ProviderEntitlement.model_validate(payload)


@P1_ENTITLEMENTS
def test_unverified_raw_opra_payload_cannot_be_retained() -> None:
    payload = load_fixture("provider_entitlement.json")
    payload["source"] = "opra-vendor"
    payload["data_classification"] = "raw-opra"
    payload["provider_payload_right"] = "allowed"

    with pytest.raises(ValidationError, match="requires verification"):
        ProviderEntitlement.model_validate(payload)


@P1_ENTITLEMENTS
def test_databento_entitlement_is_inactive() -> None:
    for right in ("storage_right", "display_right"):
        payload = load_fixture("provider_entitlement.json")
        payload["source"] = "databento"
        payload[right] = "allowed"

        with pytest.raises(ValidationError, match="inactive"):
            ProviderEntitlement.model_validate(payload)


@P1_ENTITLEMENTS
def test_delayed_entitlement_requires_positive_delay() -> None:
    payload = load_fixture("provider_entitlement.json")
    payload["delay_seconds"] = 0

    with pytest.raises(ValidationError, match="positive delay"):
        ProviderEntitlement.model_validate(payload)


@P1_ENTITLEMENTS
def test_retention_days_require_allowed_retention() -> None:
    payload = load_fixture("provider_entitlement.json")
    payload["retention_right"] = "denied"

    with pytest.raises(ValidationError, match="requires allowed retention"):
        ProviderEntitlement.model_validate(payload)


@P1_ENTITLEMENTS
def test_entitlement_registry_rejects_duplicate_sources() -> None:
    payload = load_fixture("provider_entitlement.json")
    second = deepcopy(payload)
    second["entitlement_policy"] = "entitlement:synthetic-options-2"
    registry = {"schema_version": "1.0.0", "records": [payload, second]}

    with pytest.raises(ValidationError, match="sources must be unique"):
        EntitlementRegistry.model_validate(registry)


@P1_ENTITLEMENTS
def test_operational_entitlement_registry_is_fail_closed() -> None:
    registry = load_yaml_model(CONFIG_DIR / "entitlements.yaml", EntitlementRegistry)
    capabilities = load_yaml_model(
        CONFIG_DIR / "source-capabilities.yaml", SourceCapabilityMatrix
    )
    timestamps = load_yaml_model(
        CONFIG_DIR / "timestamp-contracts.yaml", TimestampContractRegistry
    )
    validate_data_source_registry(registry, capabilities, timestamps)

    assert {record.source for record in registry.records} == set(REGISTERED_SOURCES)
    as_of_utc = 1797206400000000000
    for entitlement in registry.records:
        assert entitlement.trading == "forbidden"
        assert entitlement.redistribution_right == "denied"
        assert entitlement.allows_storage(as_of_utc) is False
        assert entitlement.allows_display(as_of_utc) is False


@P1_CAPABILITIES
def test_source_capability_matrix_requires_every_dimension() -> None:
    payload = load_fixture("source_capability_matrix.json")
    matrix = SourceCapabilityMatrix.model_validate(payload)
    dimensions = {assessment.dimension for assessment in matrix.rows[0].assessments}

    assert dimensions == set(CAPABILITY_DIMENSIONS)

    payload["rows"][0]["assessments"].pop()
    with pytest.raises(ValidationError, match="every required dimension"):
        SourceCapabilityMatrix.model_validate(payload)


@P1_CAPABILITIES
def test_source_capability_matrix_rejects_duplicate_dimensions() -> None:
    payload = load_fixture("source_capability_matrix.json")
    payload["rows"][0]["assessments"].append(payload["rows"][0]["assessments"][0])

    with pytest.raises(ValidationError, match="dimensions must be unique"):
        SourceCapabilityMatrix.model_validate(payload)


@P1_CAPABILITIES
def test_source_capability_matrix_rejects_duplicate_rows() -> None:
    payload = load_fixture("source_capability_matrix.json")
    payload["rows"].append(deepcopy(payload["rows"][0]))

    with pytest.raises(ValidationError, match="unique sources"):
        SourceCapabilityMatrix.model_validate(payload)


@P1_CAPABILITIES
def test_operational_source_matrix_keeps_ibkr_live_quotes_delayed() -> None:
    matrix = load_yaml_model(
        CONFIG_DIR / "source-capabilities.yaml", SourceCapabilityMatrix
    )
    ibkr = next(row for row in matrix.rows if row.source == "ibkr")
    results = {item.dimension: item.result for item in ibkr.assessments}

    assert results["live-index-nbbo"] == "unsupported"
    assert results["live-option-nbbo"] == "unsupported"
    delays = {feed.instrument: feed.delay_seconds for feed in ibkr.feeds}
    assert delays == {"es": 600, "spx": 900, "spxw": 900, "spy": 0}


@P1_TIMESTAMPS
def test_provider_timestamp_contract_maps_all_canonical_fields() -> None:
    contract = ProviderTimestampContract.model_validate(
        load_fixture("provider_timestamp_contract.json")
    )

    assert {mapping.canonical_field for mapping in contract.mappings} == {
        "event_time_utc",
        "provider_time_utc",
        "received_time_utc",
        "available_time_utc",
    }
    assert contract.is_strict_replay_eligible(1704067200000000000) is True
    assert contract.is_strict_replay_eligible(1704067199999999999) is False
    assert contract.is_strict_replay_eligible(4102444800000000000) is False


@P1_TIMESTAMPS
def test_false_strict_replay_contract_remains_ineligible() -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["strict_replay_eligible"] = False
    contract = ProviderTimestampContract.model_validate(payload)

    assert contract.is_strict_replay_eligible(1704067200000000000) is False


@P1_TIMESTAMPS
@pytest.mark.parametrize("status", ["proposal", "todo-verify"])
def test_unapproved_timestamp_contract_cannot_enable_strict_replay(
    status: str,
) -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["verification_status"] = status

    with pytest.raises(ValidationError, match="strict replay requires"):
        ProviderTimestampContract.model_validate(payload)


@P1_TIMESTAMPS
@pytest.mark.parametrize("mapping_index", range(4))
def test_unavailable_mapping_cannot_enable_strict_replay(
    mapping_index: int,
) -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["mappings"][mapping_index]["mapping_kind"] = "unavailable"
    payload["mappings"][mapping_index]["source_field"] = None

    with pytest.raises(ValidationError, match="unavailable timestamp"):
        ProviderTimestampContract.model_validate(payload)


@P1_TIMESTAMPS
def test_available_time_cannot_reuse_event_source_field() -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["mappings"][-1]["source_field"] = payload["mappings"][0]["source_field"]

    with pytest.raises(ValidationError, match="reuse the event source field"):
        ProviderTimestampContract.model_validate(payload)


@P1_TIMESTAMPS
@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("timezone", "UTC", "requires America/New_York"),
        ("precision", "millisecond", "requires second or date-only"),
    ],
)
def test_next_business_day_mapping_has_fixed_policy(
    field: str, value: str, message: str
) -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    available = payload["mappings"][-1]
    available["mapping_kind"] = "next-business-day-0800-et"
    available["source_field"] = None
    available["timezone"] = "America/New_York"
    available["precision"] = "second"
    available[field] = value

    with pytest.raises(ValidationError, match=message):
        ProviderTimestampContract.model_validate(payload)


@P1_TIMESTAMPS
def test_next_business_day_mapping_accepts_plan_policy() -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    available = payload["mappings"][-1]
    available["mapping_kind"] = "next-business-day-0800-et"
    available["source_field"] = None
    available["timezone"] = "America/New_York"
    available["precision"] = "second"

    assert ProviderTimestampContract.model_validate(payload)


@P1_TIMESTAMPS
@pytest.mark.parametrize("source", ["fred", "alfred"])
def test_fred_sources_require_conservative_availability(source: str) -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["source"] = source
    payload["verification_status"] = "verified"
    payload["evidence_refs"] = ["synthetic:fred-policy"]

    with pytest.raises(ValidationError, match="FRED/ALFRED"):
        ProviderTimestampContract.model_validate(payload)


@P1_TIMESTAMPS
@pytest.mark.parametrize("source", ["fred", "alfred"])
def test_owner_confirmed_fred_sources_may_override_conservative_policy(
    source: str,
) -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["source"] = source
    contract = ProviderTimestampContract.model_validate(payload)

    assert contract.is_strict_replay_eligible(1704067200000000000) is True


@P1_TIMESTAMPS
def test_date_only_availability_requires_calendar_mapping() -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["mappings"][-1]["precision"] = "date-only"

    with pytest.raises(ValidationError, match="date-only precision"):
        ProviderTimestampContract.model_validate(payload)


@P1_TIMESTAMPS
@pytest.mark.parametrize("source", ["synthetic-provider", "fred", "alfred"])
def test_date_only_event_time_allows_source_field_mapping(source: str) -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["source"] = source
    if source in {"fred", "alfred"}:
        payload["verification_status"] = "owner-confirmed"
        payload["evidence_refs"] = ["synthetic:fred-policy"]
    for mapping in payload["mappings"]:
        if mapping["canonical_field"] == "event_time_utc":
            mapping["mapping_kind"] = "source-field"
            mapping["source_field"] = "observation_date"
            mapping["precision"] = "date-only"
            mapping["timezone"] = "UTC"
        elif mapping["canonical_field"] == "available_time_utc":
            mapping["mapping_kind"] = "next-business-day-0800-et"
            mapping["source_field"] = None
            mapping["precision"] = "second"
            mapping["timezone"] = "America/New_York"
            mapping["meaning"] = "Available at the next business-day release."

    contract = ProviderTimestampContract.model_validate(payload)
    event_mapping = next(
        mapping
        for mapping in contract.mappings
        if mapping.canonical_field == "event_time_utc"
    )
    available_mapping = next(
        mapping
        for mapping in contract.mappings
        if mapping.canonical_field == "available_time_utc"
    )

    assert event_mapping.mapping_kind == "source-field"
    assert event_mapping.precision == "date-only"
    assert available_mapping.mapping_kind == "next-business-day-0800-et"
    payload["mappings"][-1]["precision"] = "date-only"
    payload["mappings"][-1]["mapping_kind"] = "source-field"
    payload["mappings"][-1]["source_field"] = "available_date"
    payload["mappings"][-1]["timezone"] = "UTC"
    with pytest.raises(ValidationError, match="date-only"):
        ProviderTimestampContract.model_validate(payload)


@P1_TIMESTAMPS
def test_databento_timestamp_contract_is_inactive() -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["source"] = "databento"

    with pytest.raises(ValidationError, match="inactive"):
        ProviderTimestampContract.model_validate(payload)


@P1_TIMESTAMPS
def test_non_source_mapping_cannot_claim_provider_field() -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["mappings"][2]["source_field"] = "received_at"

    with pytest.raises(ValidationError, match="cannot declare source_field"):
        ProviderTimestampContract.model_validate(payload)


@P1_TIMESTAMPS
def test_timestamp_registry_rejects_duplicate_source_records() -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    second = deepcopy(payload)
    second["contract_id"] = "timestamp:synthetic-options-2"
    registry = {"schema_version": "1.0.0", "contracts": [payload, second]}

    with pytest.raises(ValidationError, match="source/record"):
        TimestampContractRegistry.model_validate(registry)


@P1_TIMESTAMPS
def test_operational_ibkr_timestamp_contracts_apply_declared_delays() -> None:
    registry = load_yaml_model(
        CONFIG_DIR / "timestamp-contracts.yaml", TimestampContractRegistry
    )
    ibkr = {
        contract.record_type: contract
        for contract in registry.contracts
        if contract.source == "ibkr"
    }

    assert {
        record_type: contract.availability_delay_seconds
        for record_type, contract in ibkr.items()
    } == {"es": 600, "spx-index": 900, "spxw-option": 900, "spy": 0}
    as_of_utc = 1797206400000000000
    assert all(
        contract.is_strict_replay_eligible(as_of_utc) for contract in ibkr.values()
    )
    for record_type in ("es", "spx-index", "spxw-option"):
        assert any(
            mapping.mapping_kind == "receipt-minus-declared-delay"
            for mapping in ibkr[record_type].mappings
        )


@P1_ENTITLEMENTS
def test_governance_bundle_matches_sources_and_entitlement_policies() -> None:
    entitlements = EntitlementRegistry.model_validate(
        {
            "schema_version": "1.0.0",
            "records": [load_fixture("provider_entitlement.json")],
        }
    )
    capabilities = SourceCapabilityMatrix.model_validate(
        load_fixture("source_capability_matrix.json")
    )
    timestamps = TimestampContractRegistry.model_validate(
        {
            "schema_version": "1.0.0",
            "contracts": [load_fixture("provider_timestamp_contract.json")],
        }
    )

    assert validate_governance_bundle(entitlements, capabilities, timestamps) is None


@P1_ENTITLEMENTS
@pytest.mark.parametrize(
    ("target", "field", "value", "message"),
    [
        ("capability", "entitlement_policy", "entitlement:missing", "is missing"),
        ("capability", "source", "other-source", "does not match entitlement"),
        ("timestamp", "source", "other-source", "has no entitlement"),
    ],
)
def test_governance_bundle_rejects_broken_references(
    target: str, field: str, value: str, message: str
) -> None:
    entitlement_payload = load_fixture("provider_entitlement.json")
    capability_payload = load_fixture("source_capability_matrix.json")
    timestamp_payload = load_fixture("provider_timestamp_contract.json")
    if target == "capability":
        capability_payload["rows"][0][field] = value
    else:
        timestamp_payload[field] = value
    entitlements = EntitlementRegistry.model_validate(
        {"schema_version": "1.0.0", "records": [entitlement_payload]}
    )
    capabilities = SourceCapabilityMatrix.model_validate(capability_payload)
    timestamps = TimestampContractRegistry.model_validate(
        {"schema_version": "1.0.0", "contracts": [timestamp_payload]}
    )

    with pytest.raises(ValueError, match=message):
        validate_governance_bundle(entitlements, capabilities, timestamps)


@P1_ENTITLEMENTS
@pytest.mark.parametrize(
    ("document", "message"),
    [
        ("", "cannot be empty"),
        ("# only a comment\n", "only comments"),
        (
            "schema_version: '1.0.0'\nrecords: []\nrecords: []\n",
            "duplicate key",
        ),
        (
            "schema_version: '1.0.0'\nrecords: []\nunknown: true\n",
            "Extra inputs are not permitted",
        ),
        (
            "schema_version: '1.0.0'\nrecords:\n  - source: yes\n",
            "validation error",
        ),
    ],
)
def test_yaml_loader_rejects_invalid_documents(
    tmp_path: Path, document: str, message: str
) -> None:
    path = tmp_path / "entitlements.yaml"
    path.write_text(document, encoding="utf-8")

    with pytest.raises(
        (ValidationError, ValueError, yaml.constructor.ConstructorError),
        match=message,
    ):
        load_yaml_model(path, EntitlementRegistry)


@P1_ENTITLEMENTS
@pytest.mark.parametrize(
    ("value", "valid"),
    [
        (True, False),
        (1, False),
        (1.5, False),
        ("ALLOWED", False),
        ("allowed", True),
    ],
)
def test_entitlement_strict_fields_have_schema_parity(
    value: object, valid: bool
) -> None:
    payload = load_fixture("provider_entitlement.json")
    payload["storage_right"] = value
    assert_schema_parity(ProviderEntitlement, payload, valid)


@P1_ENTITLEMENTS
@pytest.mark.parametrize("value", [True, 1.5, "86400"])
def test_entitlement_integer_fields_are_strict(value: object) -> None:
    payload = load_fixture("provider_entitlement.json")
    payload["delay_seconds"] = value

    assert_schema_parity(ProviderEntitlement, payload, False)


@P1_TIMESTAMPS
@pytest.mark.parametrize(
    ("value", "valid"),
    [
        (1, False),
        (0, False),
        (1.0, False),
        ("true", False),
        (True, True),
    ],
)
def test_timestamp_boolean_has_schema_parity(value: object, valid: bool) -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["strict_replay_eligible"] = value
    assert_schema_parity(ProviderTimestampContract, payload, valid)


@P1_ENTITLEMENTS
@pytest.mark.parametrize(
    ("path", "value"),
    [
        ("source", " "),
        ("tier", "\t"),
    ],
)
def test_entitlement_strings_reject_whitespace(path: str, value: str) -> None:
    payload = load_fixture("provider_entitlement.json")
    payload[path] = value

    with pytest.raises(ValidationError):
        ProviderEntitlement.model_validate(payload)


@P1_ENTITLEMENTS
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("source", "Synthetic-Provider"),
        ("source", "synthetic_provider"),
        ("source", "synthetic provider"),
        ("evidence_refs", [" "]),
    ],
)
def test_source_slug_and_evidence_entries_are_strict(field: str, value: object) -> None:
    payload = load_fixture("provider_entitlement.json")
    payload[field] = value

    with pytest.raises(ValidationError):
        ProviderEntitlement.model_validate(payload)


@P1_CAPABILITIES
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("notes", " "),
        ("observed_value", "\t"),
        ("evidence_refs", [""]),
    ],
)
def test_capability_strings_reject_whitespace(field: str, value: object) -> None:
    payload = load_fixture("source_capability_matrix.json")
    payload["rows"][0]["assessments"][0][field] = value

    with pytest.raises(ValidationError):
        SourceCapabilityMatrix.model_validate(payload)


@P1_TIMESTAMPS
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("meaning", " "),
        ("source_field", "\t"),
    ],
)
def test_timestamp_mapping_strings_reject_whitespace(field: str, value: str) -> None:
    payload = load_fixture("provider_timestamp_contract.json")
    payload["mappings"][0][field] = value

    with pytest.raises(ValidationError):
        ProviderTimestampContract.model_validate(payload)


@P1_ENTITLEMENTS
def test_new_models_reject_unknown_fields() -> None:
    fixtures = [
        (ProviderEntitlement, "provider_entitlement.json"),
        (
            ProviderTimestampContract,
            "provider_timestamp_contract.json",
        ),
        (SourceCapabilityMatrix, "source_capability_matrix.json"),
    ]
    for model, fixture_name in fixtures:
        payload = load_fixture(fixture_name)
        payload["unexpected"] = True
        assert_schema_parity(model, payload, False)


@P1_ENTITLEMENTS
def test_source_slug_pattern_has_json_schema_parity() -> None:
    payload = load_fixture("provider_entitlement.json")
    payload["source"] = "Synthetic"

    assert_schema_parity(ProviderEntitlement, payload, False)

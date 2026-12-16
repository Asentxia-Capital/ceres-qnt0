"""Owner-confirmed data-source registry: schema checks and fail-closed cases."""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import jsonschema
import pytest
from pydantic import ValidationError

from ceres_contracts import (
    REGISTERED_SOURCES,
    EntitlementRegistry,
    ProviderEntitlement,
    ProviderTimestampContract,
    SourceCapabilityMatrix,
    SourceCapabilityRow,
    TimestampContractRegistry,
    load_yaml_model,
    require_registered_source,
    validate_data_source_registry,
)
from ceres_contracts.schema import SCHEMA_PATH

CONFIG_DIR = Path(__file__).parents[1] / "config"
SCHEMA = json.loads(SCHEMA_PATH.read_text())
P1_CAPABILITIES = pytest.mark.__getattr__("P1-CAPABILITIES")


def _load_registry() -> tuple[
    EntitlementRegistry,
    SourceCapabilityMatrix,
    TimestampContractRegistry,
]:
    entitlements = load_yaml_model(
        CONFIG_DIR / "entitlements.yaml", EntitlementRegistry
    )
    capabilities = load_yaml_model(
        CONFIG_DIR / "source-capabilities.yaml", SourceCapabilityMatrix
    )
    timestamps = load_yaml_model(
        CONFIG_DIR / "timestamp-contracts.yaml", TimestampContractRegistry
    )
    return entitlements, capabilities, timestamps


def _definition(model: type) -> dict[str, Any]:
    return {"$ref": f"#/$defs/{model.__name__}", "$defs": SCHEMA["$defs"]}


@P1_CAPABILITIES
def test_every_registry_row_matches_schema() -> None:
    entitlements, capabilities, timestamps = _load_registry()
    validate_data_source_registry(entitlements, capabilities, timestamps)

    rows = (
        (ProviderEntitlement, entitlements.records),
        (SourceCapabilityRow, capabilities.rows),
        (ProviderTimestampContract, timestamps.contracts),
    )
    assert {row.source for row in capabilities.rows} == set(REGISTERED_SOURCES)
    for model, records in rows:
        definition = _definition(model)
        assert records
        for record in records:
            payload = record.model_dump(mode="json")
            model.model_validate(payload)
            jsonschema.validate(payload, definition)


@P1_CAPABILITIES
def test_moomoo_snapshot_ladder_has_no_chain_list() -> None:
    _, capabilities, _ = _load_registry()
    moomoo = require_registered_source("moomoo", capabilities)

    assert moomoo.role == "primary-live"
    assert moomoo.chain_list is False
    assert moomoo.snapshot_ladder is True
    assert moomoo.builds_own_contract_codes is True
    assert moomoo.option_ladder_call == "snapshot"
    assert moomoo.vendor_greeks == "informational-only"
    assert moomoo.authoritative_greeks == "repository-quant-only"
    feeds = {feed.instrument: feed for feed in moomoo.feeds}
    assert feeds["spx"].freshness == "live"
    assert feeds["spxw"].freshness == "live"
    assert feeds["vix"].freshness == "live"
    assert "quote call" in feeds["spxw"].notes


@P1_CAPABILITIES
def test_registry_rejects_unknown_source() -> None:
    entitlements, capabilities, timestamps = _load_registry()
    payload = capabilities.model_dump(mode="json")
    payload["rows"][0]["source"] = "polygon"
    mutated = SourceCapabilityMatrix.model_validate(payload)

    with pytest.raises(ValueError, match="unknown source"):
        validate_data_source_registry(entitlements, mutated, timestamps)
    with pytest.raises(ValueError, match="unknown source"):
        require_registered_source("polygon", capabilities)


@P1_CAPABILITIES
def test_registry_rejects_missing_field() -> None:
    _, capabilities, _ = _load_registry()
    payload = capabilities.model_dump(mode="json")
    moomoo = next(row for row in payload["rows"] if row["source"] == "moomoo")
    del moomoo["enabled"]

    with pytest.raises(ValidationError, match="missing field"):
        SourceCapabilityMatrix.model_validate(payload)


@P1_CAPABILITIES
def test_enabled_registry_source_requires_feeds() -> None:
    _, capabilities, _ = _load_registry()
    payload = capabilities.model_dump(mode="json")
    ibkr = next(row for row in payload["rows"] if row["source"] == "ibkr")
    ibkr["feeds"] = []

    with pytest.raises(ValidationError, match="missing field"):
        SourceCapabilityMatrix.model_validate(payload)


@P1_CAPABILITIES
def test_registry_rejects_wrong_delay_type() -> None:
    _, capabilities, _ = _load_registry()
    payload = capabilities.model_dump(mode="json")
    ibkr = next(row for row in payload["rows"] if row["source"] == "ibkr")
    es = next(feed for feed in ibkr["feeds"] if feed["instrument"] == "es")
    es["delay_seconds"] = "600"

    with pytest.raises(ValidationError, match="delay_seconds"):
        SourceCapabilityMatrix.model_validate(payload)


@P1_CAPABILITIES
def test_registry_rejects_live_claim_on_delayed_or_eod_source() -> None:
    _, capabilities, _ = _load_registry()
    payload = capabilities.model_dump(mode="json")
    thetadata = next(row for row in payload["rows"] if row["source"] == "thetadata")
    live_index = next(
        assessment
        for assessment in thetadata["assessments"]
        if assessment["dimension"] == "live-index-nbbo"
    )
    live_index["result"] = "supported"
    live_index["observed_value"] = "live"

    with pytest.raises(ValidationError, match="live claim on a delayed/EOD source"):
        SourceCapabilityMatrix.model_validate(payload)

    entitlements, _, timestamps = _load_registry()
    entitlement_payload = entitlements.model_dump(mode="json")
    fred = next(
        record
        for record in entitlement_payload["records"]
        if record["source"] == "fred"
    )
    fred["delivery_mode"] = "live"
    fred["delay_seconds"] = 0
    mutated = EntitlementRegistry.model_validate(entitlement_payload)
    with pytest.raises(ValueError, match="live claim on a delayed/EOD source"):
        validate_data_source_registry(mutated, capabilities, timestamps)


@P1_CAPABILITIES
def test_inactive_sources_stay_in_the_registry_and_cannot_be_used() -> None:
    entitlements, capabilities, timestamps = _load_registry()
    validate_data_source_registry(entitlements, capabilities, timestamps)
    inactive = {
        "databento": "disabled",
        "unusual-whales": "planned",
        "benzinga": "human-use-only",
    }

    for source, role in inactive.items():
        row = next(item for item in capabilities.rows if item.source == source)
        assert row.role == role
        assert row.enabled is False
        with pytest.raises(ValueError, match="not enabled"):
            require_registered_source(source, capabilities)

    benzinga = next(row for row in capabilities.rows if row.source == "benzinga")
    assert benzinga.ingestion == "human-only"
    thetadata = next(row for row in capabilities.rows if row.source == "thetadata")
    assert thetadata.history_start == "2023-06-01"
    assert thetadata.intraday is False
    assert thetadata.paid_endpoints == "refused"
    fred = next(row for row in capabilities.rows if row.source == "fred")
    assert fred.intraday is False
    assert fred.feeds[0].instrument == "risk-free-rate"
    assert fred.feeds[0].freshness == "end-of-day"
    ibkr_delays = {
        contract.record_type: contract.availability_delay_seconds
        for contract in timestamps.contracts
        if contract.source == "ibkr"
    }
    assert ibkr_delays == {"es": 600, "spx-index": 900, "spxw-option": 900, "spy": 0}
    assert all(
        record.redistribution_right == "denied" for record in entitlements.records
    )


@P1_CAPABILITIES
def test_registry_rejects_authoritative_vendor_greeks() -> None:
    _, capabilities, _ = _load_registry()
    payload = deepcopy(capabilities.model_dump(mode="json"))
    payload["rows"][0]["vendor_greeks"] = "authoritative"

    with pytest.raises(ValidationError):
        SourceCapabilityMatrix.model_validate(payload)


def _mark_supported(
    row: dict[str, Any],
    dimension: str,
    instruments: list[str],
) -> None:
    assessment = next(
        item for item in row["assessments"] if item["dimension"] == dimension
    )
    assessment["result"] = "supported"
    assessment["observed_value"] = "claimed live"
    assessment["verification_status"] = "owner-confirmed"
    assessment["instruments"] = instruments


@P1_CAPABILITIES
def test_ibkr_spy_only_feeds_cannot_claim_live_index_or_option_nbbo() -> None:
    _, capabilities, _ = _load_registry()
    payload = capabilities.model_dump(mode="json")
    ibkr = next(row for row in payload["rows"] if row["source"] == "ibkr")
    ibkr["feeds"] = [feed for feed in ibkr["feeds"] if feed["instrument"] == "spy"]
    _mark_supported(ibkr, "live-index-nbbo", ["spx"])
    _mark_supported(ibkr, "live-option-nbbo", ["spxw"])

    with pytest.raises(ValidationError, match="instrument's real-time feed"):
        SourceCapabilityMatrix.model_validate(payload)


@P1_CAPABILITIES
def test_ibkr_without_spx_feed_cannot_claim_live_index() -> None:
    _, capabilities, _ = _load_registry()
    payload = capabilities.model_dump(mode="json")
    ibkr = next(row for row in payload["rows"] if row["source"] == "ibkr")
    ibkr["feeds"] = [feed for feed in ibkr["feeds"] if feed["instrument"] != "spx"]
    _mark_supported(ibkr, "live-index-nbbo", ["spx"])

    with pytest.raises(ValidationError, match="instrument's real-time feed"):
        SourceCapabilityMatrix.model_validate(payload)


@P1_CAPABILITIES
def test_delayed_timestamp_contract_requires_a_matching_feed() -> None:
    entitlements, capabilities, timestamps = _load_registry()
    payload = capabilities.model_dump(mode="json")
    ibkr = next(row for row in payload["rows"] if row["source"] == "ibkr")
    ibkr["feeds"] = [feed for feed in ibkr["feeds"] if feed["instrument"] != "es"]
    mutated = SourceCapabilityMatrix.model_validate(payload)

    with pytest.raises(ValueError, match="has no matching feed"):
        validate_data_source_registry(entitlements, mutated, timestamps)


@P1_CAPABILITIES
def test_mixed_or_delayed_feeds_cannot_use_live_delivery() -> None:
    entitlements, capabilities, timestamps = _load_registry()
    payload = entitlements.model_dump(mode="json")
    ibkr = next(record for record in payload["records"] if record["source"] == "ibkr")
    ibkr["delivery_mode"] = "live"
    ibkr["delay_seconds"] = 0
    mutated = EntitlementRegistry.model_validate(payload)

    with pytest.raises(ValueError, match="delayed or mixed delivery"):
        validate_data_source_registry(mutated, capabilities, timestamps)


@P1_CAPABILITIES
def test_thetadata_eod_is_available_at_the_next_session_not_midnight_utc() -> None:
    _, _, timestamps = _load_registry()
    contract = next(item for item in timestamps.contracts if item.source == "thetadata")
    available = next(
        mapping
        for mapping in contract.mappings
        if mapping.canonical_field == "available_time_utc"
    )
    assert available.mapping_kind == "next-session"
    assert available.timezone == "America/New_York"
    assert available.precision == "second"
    assert contract.availability_delay_seconds == 86400

    payload = timestamps.model_dump(mode="json")
    row = next(item for item in payload["contracts"] if item["source"] == "thetadata")
    available_payload = next(
        mapping
        for mapping in row["mappings"]
        if mapping["canonical_field"] == "available_time_utc"
    )
    available_payload["mapping_kind"] = "system-receipt"
    available_payload["timezone"] = "UTC"
    available_payload["meaning"] = "Available at midnight UTC plus one day."

    with pytest.raises(ValidationError, match="not midnight UTC"):
        TimestampContractRegistry.model_validate(payload)

    removed = timestamps.model_dump(mode="json")
    removed_row = next(
        item for item in removed["contracts"] if item["source"] == "thetadata"
    )
    removed_available = next(
        mapping
        for mapping in removed_row["mappings"]
        if mapping["canonical_field"] == "available_time_utc"
    )
    removed_available["mapping_kind"] = "session-date-plus-declared-delay"
    removed_available["timezone"] = "UTC"
    removed_available["meaning"] = "Available at midnight UTC plus one day."
    with pytest.raises(ValidationError, match="session-date-plus-declared-delay"):
        TimestampContractRegistry.model_validate(removed)


@P1_CAPABILITIES
def test_live_spx_claim_is_not_satisfied_by_a_live_vix_feed() -> None:
    _, capabilities, _ = _load_registry()
    payload = capabilities.model_dump(mode="json")
    moomoo = next(row for row in payload["rows"] if row["source"] == "moomoo")
    spx = next(feed for feed in moomoo["feeds"] if feed["instrument"] == "spx")
    spx["freshness"] = "delayed"
    spx["delay_seconds"] = 900
    spx["notes"] = "SPX is delayed."
    live_index = next(
        assessment
        for assessment in moomoo["assessments"]
        if assessment["dimension"] == "live-index-nbbo"
    )
    live_index["instruments"] = ["spx"]
    live_index["observed_value"] = "SPX is live"

    with pytest.raises(ValidationError, match="instrument's real-time feed"):
        SourceCapabilityMatrix.model_validate(payload)


@P1_CAPABILITIES
def test_ibkr_live_vix_feed_does_not_cover_delayed_spx() -> None:
    _, capabilities, _ = _load_registry()
    payload = capabilities.model_dump(mode="json")
    ibkr = next(row for row in payload["rows"] if row["source"] == "ibkr")
    spy = next(feed for feed in ibkr["feeds"] if feed["instrument"] == "spy")
    vix = deepcopy(spy)
    vix["instrument"] = "vix"
    vix["freshness"] = "live"
    vix["delay_seconds"] = 0
    vix["notes"] = "VIX is live."
    ibkr["feeds"].append(vix)
    _mark_supported(ibkr, "live-index-nbbo", ["spx"])

    with pytest.raises(ValidationError, match="instrument's real-time feed"):
        SourceCapabilityMatrix.model_validate(payload)


@P1_CAPABILITIES
def test_primary_live_feed_requires_a_timestamp_contract() -> None:
    entitlements, capabilities, timestamps = _load_registry()
    payload = timestamps.model_dump(mode="json")
    payload["contracts"] = [
        contract
        for contract in payload["contracts"]
        if not (contract["source"] == "moomoo" and contract["record_type"] == "vix")
    ]
    mutated = TimestampContractRegistry.model_validate(payload)

    with pytest.raises(ValueError, match="timestamp contract for 'vix' is missing"):
        validate_data_source_registry(entitlements, capabilities, mutated)


@P1_CAPABILITIES
def test_zero_delay_contract_requires_a_matching_feed() -> None:
    entitlements, capabilities, timestamps = _load_registry()
    payload = timestamps.model_dump(mode="json")
    spy = deepcopy(
        next(
            contract
            for contract in payload["contracts"]
            if contract["record_type"] == "spy"
        )
    )
    spy["contract_id"] = "timestamp:ibkr-orphan"
    spy["record_type"] = "orphan"
    spy["availability_delay_seconds"] = 0
    payload["contracts"].append(spy)
    mutated = TimestampContractRegistry.model_validate(payload)

    with pytest.raises(ValueError, match="has no matching feed"):
        validate_data_source_registry(entitlements, capabilities, mutated)


@P1_CAPABILITIES
def test_fred_cannot_use_the_next_session_rule() -> None:
    _, _, timestamps = _load_registry()
    fred = next(
        contract for contract in timestamps.contracts if contract.source == "fred"
    )
    assert fred.availability_rule == "next-business-day-0800-et"
    thetadata = next(
        contract for contract in timestamps.contracts if contract.source == "thetadata"
    )
    assert thetadata.availability_rule == "next-session"

    payload = timestamps.model_dump(mode="json")
    row = next(
        contract for contract in payload["contracts"] if contract["source"] == "fred"
    )
    available = next(
        mapping
        for mapping in row["mappings"]
        if mapping["canonical_field"] == "available_time_utc"
    )
    available["mapping_kind"] = "next-session"
    available["timezone"] = "America/New_York"
    available["precision"] = "second"
    available["meaning"] = "Switched onto the next-session rule."

    with pytest.raises(ValidationError, match="cannot use next-session"):
        TimestampContractRegistry.model_validate(payload)


def _set_delay_shift(mapping: dict[str, Any], kind: str) -> None:
    mapping["mapping_kind"] = kind
    mapping["precision"] = "second"
    mapping["timezone"] = "UTC"
    mapping["source_field"] = None
    mapping["meaning"] = "Delay-shifted clock."


@P1_CAPABILITIES
def test_available_time_cannot_subtract_the_declared_delay() -> None:
    _, _, timestamps = _load_registry()
    payload = timestamps.model_dump(mode="json")
    es = next(
        contract for contract in payload["contracts"] if contract["record_type"] == "es"
    )
    assert es["strict_replay_eligible"] is True
    assert es["availability_delay_seconds"] == 600
    available = next(
        mapping
        for mapping in es["mappings"]
        if mapping["canonical_field"] == "available_time_utc"
    )
    _set_delay_shift(available, "receipt-minus-declared-delay")

    with pytest.raises(ValidationError, match="must add the declared delay"):
        TimestampContractRegistry.model_validate(payload)


@P1_CAPABILITIES
def test_received_time_cannot_take_a_delay_shift() -> None:
    _, _, timestamps = _load_registry()
    payload = timestamps.model_dump(mode="json")
    spxw = next(
        contract
        for contract in payload["contracts"]
        if contract["record_type"] == "spxw-option"
    )
    assert spxw["strict_replay_eligible"] is True
    assert spxw["availability_delay_seconds"] == 900
    received = next(
        mapping
        for mapping in spxw["mappings"]
        if mapping["canonical_field"] == "received_time_utc"
    )
    _set_delay_shift(received, "receipt-minus-declared-delay")

    with pytest.raises(ValidationError, match="cannot move received_time"):
        TimestampContractRegistry.model_validate(payload)


@P1_CAPABILITIES
def test_thetadata_without_an_availability_rule_rejects_midnight_utc() -> None:
    _, _, timestamps = _load_registry()
    payload = timestamps.model_dump(mode="json")
    row = next(
        contract
        for contract in payload["contracts"]
        if contract["source"] == "thetadata"
    )
    row["availability_rule"] = None

    with pytest.raises(ValidationError, match="require an availability rule"):
        TimestampContractRegistry.model_validate(payload)


@P1_CAPABILITIES
def test_fred_without_an_availability_rule_fails_closed() -> None:
    _, _, timestamps = _load_registry()
    payload = timestamps.model_dump(mode="json")
    fred = next(
        contract for contract in payload["contracts"] if contract["source"] == "fred"
    )
    assert fred["verification_status"] == "owner-confirmed"
    fred["availability_rule"] = None

    with pytest.raises(ValidationError, match="require an availability rule"):
        TimestampContractRegistry.model_validate(payload)


@P1_CAPABILITIES
def test_instrument_names_are_unique_and_live_only() -> None:
    _, capabilities, _ = _load_registry()
    duplicate = capabilities.model_dump(mode="json")
    moomoo = next(row for row in duplicate["rows"] if row["source"] == "moomoo")
    live_index = next(
        assessment
        for assessment in moomoo["assessments"]
        if assessment["dimension"] == "live-index-nbbo"
    )
    live_index["instruments"] = ["spx", "spx"]

    with pytest.raises(ValidationError, match="instrument names must be unique"):
        SourceCapabilityMatrix.model_validate(duplicate)

    misplaced = capabilities.model_dump(mode="json")
    moomoo = next(row for row in misplaced["rows"] if row["source"] == "moomoo")
    coverage = next(
        assessment
        for assessment in moomoo["assessments"]
        if assessment["dimension"] == "rth-coverage"
    )
    coverage["instruments"] = ["spx"]

    with pytest.raises(ValidationError, match="only on live dimensions"):
        SourceCapabilityMatrix.model_validate(misplaced)


@pytest.mark.parametrize("record_type", ["es", "spxw-option"])
@P1_CAPABILITIES
def test_ibkr_intraday_cannot_use_session_date_plus_delay(record_type: str) -> None:
    _, _, timestamps = _load_registry()
    payload = timestamps.model_dump(mode="json")
    contract = next(
        item for item in payload["contracts"] if item["record_type"] == record_type
    )
    assert contract["strict_replay_eligible"] is True
    available = next(
        mapping
        for mapping in contract["mappings"]
        if mapping["canonical_field"] == "available_time_utc"
    )
    _set_delay_shift(available, "session-date-plus-declared-delay")

    with pytest.raises(ValidationError, match="session-date-plus-declared-delay"):
        TimestampContractRegistry.model_validate(payload)


@pytest.mark.parametrize("source", ["thetadata", "fred"])
@P1_CAPABILITIES
def test_reclassified_backup_cannot_use_midnight_utc(source: str) -> None:
    entitlements, capabilities, timestamps = _load_registry()
    cap_payload = capabilities.model_dump(mode="json")
    row = next(item for item in cap_payload["rows"] if item["source"] == source)
    row["role"] = "read-only-backup"
    for feed in row["feeds"]:
        feed["delay_seconds"] = 3600
    ts_payload = timestamps.model_dump(mode="json")
    contract = next(
        item for item in ts_payload["contracts"] if item["source"] == source
    )
    contract["availability_delay_seconds"] = 3600
    contract["availability_rule"] = None
    available = next(
        mapping
        for mapping in contract["mappings"]
        if mapping["canonical_field"] == "available_time_utc"
    )
    _set_delay_shift(available, "session-date-plus-declared-delay")
    available["meaning"] = "Available at midnight UTC plus one hour."

    with pytest.raises(ValidationError, match="session-date-plus-declared-delay"):
        mutated_timestamps = TimestampContractRegistry.model_validate(ts_payload)
        mutated_capabilities = SourceCapabilityMatrix.model_validate(cap_payload)
        validate_data_source_registry(
            entitlements, mutated_capabilities, mutated_timestamps
        )

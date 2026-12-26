"""Synthetic committed-storage regression for the optional Desk ratios."""

from decimal import Decimal

import pytest
from test_moomoo_history import _synthetic_entitlements
from test_p2_features_cross_vol import at, observation, request
from test_p2_features_cross_vol import bindings as bindings
from test_spxw_publisher import _committed_record

from ceres_bridge.spx_stream import (
    SpxStreamEvidence,
    bind_desk_volatility,
    require_current_desk_volatility,
)
from ceres_contracts.contracts import MarketEvent
from ceres_contracts.storage_segments import (
    DuckDBHistoryReader,
    ParquetSegmentStorage,
    StorageLayout,
)
from ceres_features.cross_market import CrossConfig
from ceres_features.models import FeatureIntegrityError


@pytest.fixture
def regime(tmp_path):
    cutoff = at()
    observations = []
    records = []
    for sequence, (symbol, level) in enumerate(
        (("SPX", 6000), ("VIX", 20), ("VIX1D", 30), ("VIX9D", 12)), 1
    ):
        obs = observation(
            symbol,
            level,
            source="synthetic-live",
            event=cutoff - 1_000_000_000,
            available=cutoff,
            body_provenance="committed-storage",
            sequence_number=sequence,
            entitlement_policy="entitlement:synthetic-live",
        )
        record = _committed_record(
            obs.body,
            source=obs.stream.source,
            record_type="index-level",
            canonical_symbol=symbol,
            entitlement_policy=obs.entitlement_policy,
            record_id=obs.record_id,
            event_time_utc=obs.event_time_utc,
            available_time_utc=cutoff,
            sequence_number=obs.sequence_number,
            correlation_id=obs.correlation_id,
        )
        event = MarketEvent.model_validate_json(record.payload_json)
        record = record.model_copy(
            update={
                "payload_json": event.model_copy(
                    update={"quality_state": "green"}
                ).model_dump_json()
            }
        )
        observations.append(obs)
        records.append(record)
    with ParquetSegmentStorage(tmp_path) as storage:
        storage.write_segment(tuple(records), _synthetic_entitlements(cutoff), cutoff)
    reader = DuckDBHistoryReader(StorageLayout(tmp_path))
    proof = SpxStreamEvidence(observations[0], records[0], (), reader, cutoff, "")
    inputs = request(
        *observations[1:],
        clock=cutoff,
        age=15_000_000_000,
        config=CrossConfig(
            sync_tolerance_ns=15_000_000_000, agreement_bars=1, min_abs_return="0.001"
        ),
    )
    return proof, inputs, tuple(records[1:])


def test_binds_volatility_to_committed_records_and_expires(regime, bindings):
    proof, inputs, records = regime
    result = bind_desk_volatility(
        proof,
        inputs,
        records,
        bindings,
        _synthetic_entitlements(proof.cutoff),
        proof.cutoff,
    )
    assert result.issue(proof.cutoff) is None
    assert result.volatility.vix1d_vix.value == Decimal("1.5")
    assert result.volatility.vix9d_vix.value == Decimal("0.6")
    assert result.volatility.visible(proof.cutoff + 14_000_000_001) is None
    assert result.volatility.visible(proof.cutoff, proof.cutoff) is None
    assert result.records == proof.records
    assert result.volatility_records == records


@pytest.mark.parametrize(
    "fault", ("future-cutoff", "duplicate", "body-mismatch", "normalized-only")
)
def test_refuses_altered_volatility_evidence(regime, bindings, fault):
    proof, inputs, records = regime
    if fault == "future-cutoff":
        inputs = inputs.model_copy(update={"as_of_utc": proof.cutoff + 1})
    elif fault == "duplicate":
        records += (records[0],)
    else:
        rows = inputs.observations
        if fault == "body-mismatch":
            changed = rows[0].model_copy(
                update={
                    "body": rows[0].body.model_copy(update={"level": Decimal("27")})
                }
            )
        else:
            changed = rows[0].model_copy(
                update={"body_provenance": "caller-supplied-unverified"}
            )
        inputs = inputs.model_copy(update={"observations": (changed, *rows[1:])})
    with pytest.raises(FeatureIntegrityError):
        bind_desk_volatility(
            proof,
            inputs,
            records,
            bindings,
            _synthetic_entitlements(proof.cutoff),
            proof.cutoff,
        )


def test_does_not_hide_newer_bodyless_index_record(regime, bindings):
    proof, inputs, records = regime
    current = next(row for row in records if row.canonical_symbol == "VIX")
    # A new provider row can arrive while the prior accepted row is still fresh.
    now = proof.cutoff + 1
    original = MarketEvent.model_validate_json(current.payload_json)
    newer = original.model_copy(
        update={
            "event_id": "record:vix-new",
            "quality_state": "red",
            "sequence_number": 10,
            "event_time_utc": proof.cutoff,
            "provider_time_utc": proof.cutoff,
            "received_time_utc": now,
            "available_time_utc": now,
        }
    )
    later = current.model_copy(
        update={
            "record_id": "record:vix-new",
            "sequence_number": 10,
            "event_time_utc": proof.cutoff,
            "provider_time_utc": proof.cutoff,
            "received_time_utc": now,
            "available_time_utc": now,
            "value_body_json": None,
            "value_body_sha256": None,
            "payload_json": newer.model_dump_json(),
        }
    )
    entitlements = _synthetic_entitlements(proof.cutoff)
    with ParquetSegmentStorage(proof.reader.layout.root) as storage:
        storage.write_segment((later,), entitlements, now)
    assert proof.issue(now) is None
    with pytest.raises(FeatureIntegrityError, match="volatility evidence superseded"):
        require_current_desk_volatility(proof, records, entitlements, now)
    with pytest.raises(FeatureIntegrityError, match="volatility evidence superseded"):
        bind_desk_volatility(proof, inputs, records, bindings, entitlements, now)

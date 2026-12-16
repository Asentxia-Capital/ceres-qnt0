"""Spec-required WP-11a contract and admission tests.

Helpers drive a real ReplayEngine. ``body_key`` is a test adapter for the
``(source, record_type, record_id, revision)`` tuple; it is not a library export.
"""

from __future__ import annotations

import hashlib
import math
import os
import subprocess
import sys
import tomllib
from decimal import Decimal
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from p2_features_fixtures import (
    BASE,
    make_disposition,
    run_records,
    run_stream,
    storage_record,
    stream_record,
    unknown_factory,
)
from pydantic import ValidationError

from ceres_contracts.contracts import Bar, MarketEvent
from ceres_contracts.storage_contracts import StorageRecord
from ceres_features import (
    FeatureCheckpoint,
    FeatureEngineConfig,
    FeatureIntegrityError,
    FeatureSpec,
    FeatureValue,
    FeatureWatermark,
    MarketState,
    OptionQuoteObservation,
    QuoteObservation,
    StabilizationReport,
    StreamCapability,
    StreamKey,
    admit,
    admit_next,
    build_market_state,
    config_sha256,
    feature_fresh_until,
    fresh_until,
    model_sha256,
    open_checkpoint,
    seal_checkpoint,
    to_exact_decimal,
    validate_catalog,
)
from ceres_features.watermark import disposition_merge_key
from ceres_replay import (
    ReplayCheckpointAuthenticator,
    ReplayEventDisposition,
    canonical_model_bytes,
)
from ceres_replay.engine import ReplayEngine
from ceres_replay.models import canonical_payload_bytes

P2_FEATURES_01 = pytest.mark.__getattr__("P2-FEATURES-01")
P2_FEATURES_02 = pytest.mark.__getattr__("P2-FEATURES-02")
P2_FEATURES_03 = pytest.mark.__getattr__("P2-FEATURES-03")
ROOT = Path(__file__).resolve().parents[1]
KEY = ReplayCheckpointAuthenticator(hashlib.sha256(b"wp11a-feature-test").digest())
OTHER_KEY = ReplayCheckpointAuthenticator(hashlib.sha256(b"wp11a-other").digest())
END = BASE + 100_000
STATUSES = (
    "OK",
    "DEGRADED",
    "INSUFFICIENT_DATA",
    "UNSUPPORTED_INSTRUMENT",
    "SEQUENCE_GAP",
    "STALE_INPUT",
    "ARBITRAGE_VIOLATION",
    "OOD_ABSTAIN",
    "SENTINEL_ABSTAIN",
)


def body_key(record: StorageRecord) -> tuple[str, str, str, int]:
    return (record.source, record.record_type, record.record_id, record.revision)


def stream_key(symbol: str = "SPX") -> StreamKey:
    return StreamKey(
        schema_version="1.0.0",
        source="synthetic",
        canonical_symbol=symbol,
        record_type="bar",
    )


def watermark(as_of: int = 100) -> FeatureWatermark:
    return FeatureWatermark(
        schema_version="1.0.0",
        as_of_utc=as_of,
        source_watermarks={"synthetic": as_of},
        streams=(),
    )


def feature(name: str, value: str | None, status: str = "OK") -> FeatureValue:
    reasons = () if status == "OK" else ("REASON",)
    return FeatureValue(
        schema_version="1.0.0",
        name=name,
        status=status,
        value=None if value is None else Decimal(value),
        reason_codes=reasons,
        fresh_until_utc=None if value is None else 1_000,
    )


def state_fields(**updates: object) -> dict[str, object]:
    fields: dict[str, object] = {
        "schema_version": "1.0.0",
        "feature_version": "feature:1",
        "config_sha256": "a" * 64,
        "as_of_utc": 100,
        "primary_symbol": "SPX",
        "session": "rth",
        "watermark": watermark(),
        "sentinel_status": "GREEN",
        "tradability": "active",
        "abstain_reasons": (),
        "features": (feature("price.atr_14", "1.5"), feature("price.true_range", "2")),
        "valid_until_utc": 1_000,
        "registry_revisions": ("calendar:cboe-us-options:r1",),
        "inputs_sha256": "b" * 64,
    }
    fields.update(updates)
    return fields


def walk_no_float(value: object) -> None:
    if isinstance(value, float):
        raise AssertionError("float leaked into wire bytes")
    if isinstance(value, dict):
        for item in value.values():
            walk_no_float(item)
    if isinstance(value, list | tuple):
        for item in value:
            walk_no_float(item)


@P2_FEATURES_01
@pytest.mark.parametrize("status", STATUSES)
@pytest.mark.parametrize("has_value", [True, False])
@pytest.mark.parametrize("has_reason", [True, False])
def test_feature_value_envelope_matrix(
    status: str, has_value: bool, has_reason: bool
) -> None:
    kwargs = {
        "schema_version": "1.0.0",
        "name": "price.atr_14",
        "status": status,
        "value": Decimal("1") if has_value else None,
        "reason_codes": ("R",) if has_reason else (),
        "fresh_until_utc": 1_000 if has_value else None,
    }
    if status == "OK":
        allowed = has_value
    elif status == "DEGRADED":
        allowed = has_reason
    else:
        allowed = (not has_value) and has_reason
    if allowed:
        FeatureValue(**kwargs)
    else:
        with pytest.raises(ValidationError):
            FeatureValue(**kwargs)


@P2_FEATURES_01
@pytest.mark.parametrize("name", ["atr", "Price.atr", "price.", "price.atr\n"])
def test_feature_name_pattern_rejects(name: str) -> None:
    with pytest.raises(ValidationError):
        feature(name, "1")


@P2_FEATURES_01
def test_exact_decimal_boundary() -> None:
    assert to_exact_decimal(-0.0) == Decimal("0.0")
    assert str(to_exact_decimal(-0.0)) == "0.0"
    assert to_exact_decimal(0.1) == Decimal("0.1")
    for bad in (math.nan, math.inf, -math.inf, True):
        with pytest.raises(ValueError):
            to_exact_decimal(bad)


@P2_FEATURES_01
def test_g1_negative_zero_is_folded_but_repo_bytes_are_not() -> None:
    neg = FeatureValue(
        schema_version="1.0.0",
        name="price.atr_14",
        status="OK",
        value=to_exact_decimal(-0.0),
        fresh_until_utc=1,
    )
    pos = FeatureValue(
        schema_version="1.0.0",
        name="price.atr_14",
        status="OK",
        value=to_exact_decimal(0.0),
        fresh_until_utc=1,
    )
    assert model_sha256(neg) == model_sha256(pos)
    assert canonical_payload_bytes({"x": -0.0}) != canonical_payload_bytes({"x": 0.0})
    with pytest.raises(ValueError):
        canonical_payload_bytes({"x": float("nan")})


@P2_FEATURES_01
def test_market_state_hash_is_deterministic_and_tamper_evident() -> None:
    first = build_market_state(**state_fields())
    second = build_market_state(**state_fields())
    assert first.state_sha256 == second.state_sha256
    assert first.state_id == "market-state:" + first.state_sha256
    changed = build_market_state(**state_fields(session="gth"))
    assert changed.state_sha256 != first.state_sha256
    tampered = first.model_dump(mode="json")
    tampered["state_sha256"] = "c" * 64
    with pytest.raises(ValidationError):
        MarketState.model_validate(tampered)
    walk_no_float(first.model_dump(mode="json"))
    assert "node_execution_count" not in MarketState.model_fields
    assert StabilizationReport.__name__ not in str(MarketState.model_fields)


@P2_FEATURES_01
def test_market_state_rejects_unsorted_features() -> None:
    unsorted = (feature("price.true_range", "2"), feature("price.atr_14", "1"))
    with pytest.raises(ValidationError):
        build_market_state(**state_fields(features=unsorted))


@P2_FEATURES_01
def test_watermark_and_bodies_validate() -> None:
    with pytest.raises(ValidationError):
        FeatureWatermark(
            schema_version="1.0.0",
            as_of_utc=10,
            source_watermarks={"synthetic": 11},
            streams=(),
        )
    with pytest.raises(ValidationError):
        OptionQuoteObservation(
            schema_version="1.0.0",
            record_id="event:1-0",
            revision=0,
            canonical_symbol="SPXW",
            option_right="call",
            strike="7000",
            expiration_date="2026-12-18",
            bid="1",
            ask="2",
            bid_size="1",
            ask_size="1",
            iv="0.2",
        )


@P2_FEATURES_01
def test_config_hash_and_catalog() -> None:
    cap = StreamCapability(schema_version="1.0.0", stream=stream_key(), max_age_ns=5)
    base = FeatureEngineConfig(
        schema_version="1.0.0",
        max_retained_observations_per_stream=10,
        reseed_after_observations=2,
        capabilities=(cap,),
    )
    other = base.model_copy(
        update={"capabilities": (cap.model_copy(update={"max_age_ns": 6}),)}
    )
    assert config_sha256(base) == config_sha256(base)
    assert config_sha256(base) != config_sha256(other)
    spec = FeatureSpec(
        schema_version="1.0.0",
        name="price.atr_14",
        group="price",
        definition="d",
        inputs=("bars",),
        event_time_rule="r",
        warm_up="w",
        missing_data_behavior="m",
        cadence="c",
        version="feature:1",
        tests=("t",),
        owner="o",
        rationale="r",
        limitations="l",
        expected_range="[0, inf)",
    )
    validate_catalog((spec,))
    with pytest.raises(ValueError):
        validate_catalog((spec, spec))


@P2_FEATURES_03
def test_package_is_registered_and_scanned() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    packages = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"]
    assert "src/ceres_features" in packages
    markers = pyproject["tool"]["pytest"]["ini_options"]["markers"]
    expected_markers = (
        (
            "P2-FEATURES-01: feature contracts, exact-decimal boundary, "
            "and canonical hashing"
        ),
        (
            "P2-FEATURES-02: replay-disposition admission, watermarks, "
            "and correction revisions"
        ),
        "P2-FEATURES-03: package registration and authority-scan coverage",
        "P2-FEATURES-04: DAG compile, heights, and exact cutoff",
        "P2-FEATURES-05: incremental equals batch replay identity",
        "P2-FEATURES-06: bindings, capability refusal, quote and contiguity guards",
        "P2-FEATURES-07: price structure and sessions",
        "P2-FEATURES-08: related-market flow gating",
        "P2-FEATURES-09: cross-market and volatility",
        "P2-FEATURES-10: options chain via ceres_quant",
        "P2-FEATURES-11: OOD novelty gate",
        "P2-FEATURES-12: MarketState assembly, precedence, and FeatureSet mapping",
    )
    for text in expected_markers:
        assert text in markers
    auth_text = (ROOT / "tests" / "test_p1_auth.py").read_text(encoding="utf-8")
    block = auth_text.split("SCANNED_SOURCE_DIRS", 1)[1].split("FORBIDDEN", 1)[0]
    assert '"ceres_features",' in block
    package = ROOT / "src" / "ceres_features"
    assert package.is_dir()
    for path in package.rglob("*"):
        lowered = path.name.lower()
        for name in ("adapter", "adapters", "broker", "simulator"):
            assert name not in lowered


@P2_FEATURES_01
def test_signed_decimal_zero_is_normalized() -> None:
    for neg, pos in (("-0", "0"), ("-0.00", "0.00")):
        a = feature("price.atr_14", neg)
        b = feature("price.atr_14", pos)
        assert model_sha256(a) == model_sha256(b)


@P2_FEATURES_01
def test_market_state_more_rejections() -> None:
    first = build_market_state(**state_fields())
    bad_id = first.model_dump(mode="json")
    bad_id["state_id"] = "market-state:" + "d" * 64
    with pytest.raises(ValidationError):
        MarketState.model_validate(bad_id)
    dup = (feature("price.atr_14", "1"), feature("price.atr_14", "1"))
    with pytest.raises(ValidationError):
        build_market_state(**state_fields(features=dup))
    with pytest.raises(ValidationError):
        build_market_state(**state_fields(valid_until_utc=999))
    with pytest.raises(ValidationError):
        build_market_state(**state_fields(registry_revisions=("b", "a")))
    changed = build_market_state(**state_fields(config_sha256="e" * 64))
    assert changed.state_sha256 != first.state_sha256


@P2_FEATURES_01
def test_spec_requires_expected_range_and_bodies_reject_compact_date() -> None:
    assert "expected_range" in FeatureSpec.model_fields
    assert FeatureSpec.model_fields["expected_range"].is_required()
    with pytest.raises(ValidationError):
        OptionQuoteObservation(
            schema_version="1.0.0",
            record_id="event:1-0",
            revision=0,
            canonical_symbol="SPXW",
            option_right="call",
            strike="7000",
            expiration_date="20261218",
            bid="1",
            ask="2",
            bid_size="1",
            ask_size="1",
        )
    with pytest.raises(ValidationError):
        OptionQuoteObservation(
            schema_version="1.0.0",
            record_id="event:1-0",
            revision=0,
            canonical_symbol="SPXW",
            option_right="call",
            strike="0",
            expiration_date="2026-12-18",
            bid="1",
            ask="2",
            bid_size="1",
            ask_size="1",
        )


def config(limit: int = 100, reseed: int = 2) -> FeatureEngineConfig:
    return FeatureEngineConfig(
        schema_version="1.0.0",
        max_retained_observations_per_stream=limit,
        reseed_after_observations=reseed,
    )


def body_for(record: StorageRecord, bid: str = "10.00") -> OptionQuoteObservation:
    return OptionQuoteObservation(
        schema_version="1.0.0",
        record_id=record.record_id,
        revision=record.revision,
        canonical_symbol=record.canonical_symbol or "SPXW",
        option_right="call",
        strike="7000",
        expiration_date="2026-06-19",
        bid=bid,
        ask="10.10",
        bid_size="2",
        ask_size="3",
    )


def price(value: str) -> dict[str, str]:
    return {
        "schema_version": "1.0.0",
        "value": value,
        "tick_size": "0.01",
        "multiplier": "1",
        "currency": "USD",
    }


def bar_for(record: StorageRecord, high: str = "7010", start: int | None = None):
    begin = record.event_time_utc - 60 if start is None else start
    return Bar(
        schema_version="1.0.0",
        bar_id="bar:" + record.record_id.split(":", 1)[1],
        instrument_id="instrument:spx",
        start_time_utc=begin,
        end_time_utc=record.event_time_utc,
        event_time_utc=record.event_time_utc,
        received_time_utc=record.received_time_utc,
        available_time_utc=record.available_time_utc,
        open=price("7000"),
        high=price(high),
        low=price("6990"),
        close=price("7005"),
        volume="0",
        source=record.source,
        sequence_number=record.sequence_number,
    )


def bodies_for(records) -> dict:
    return {body_key(r): body_for(r) for r in records}


def batch_bytes(batch: object) -> bytes:
    return canonical_model_bytes(batch)


def correction_records() -> tuple[StorageRecord, ...]:
    original = storage_record(1, sequence=1, record_id="event:corrected")
    later = storage_record(2, sequence=2)
    correction = storage_record(
        3,
        sequence=3,
        revision=1,
        record_id="event:corrected",
        event_time_utc=original.event_time_utc,
        available_time_utc=later.available_time_utc + 20,
    )
    return original, later, correction


@P2_FEATURES_02
def test_accepted_records_are_admitted_with_replay_identity() -> None:
    records = (storage_record(1), storage_record(2))
    result = run_records(records)
    batch = admit(
        (result.state.dispositions,),
        bodies_for(records),
        as_of_utc=END,
        config=config(),
    )
    (log,) = batch.logs
    assert log.stream.canonical_symbol == "SPXW"
    assert log.stream.record_type == "option-quote"
    first = log.observations[0]
    disposition = result.state.dispositions[0]
    assert first.slot == 0
    assert first.snapshot_id == disposition.snapshot.snapshot_id
    assert first.correlation_id == disposition.storage_record.correlation_id
    assert first.sentinel_status == disposition.sentinel_evaluation.gate.status


@P2_FEATURES_02
def test_unknown_sentinel_and_missing_evaluation_map_to_unknown() -> None:
    records = (storage_record(1),)
    result = run_records(records, factory=unknown_factory)
    batch = admit(
        (result.state.dispositions,),
        bodies_for(records),
        as_of_utc=END,
        config=config(),
    )
    assert batch.logs[0].observations[0].sentinel_status == "UNKNOWN"
    plain = run_records(records).state.dispositions[0]
    data = plain.model_dump()
    data["sentinel_evaluation"] = None
    try:
        bare = ReplayEventDisposition.model_validate(data)
    except ValueError:
        pytest.skip("ReplayEventDisposition requires an evaluation when accepted")
    batch = admit(((bare,),), bodies_for(records), as_of_utc=END, config=config())
    assert batch.logs[0].observations[0].sentinel_status == "UNKNOWN"


@P2_FEATURES_02
def test_ignored_dispositions_are_counted_not_admitted() -> None:
    on_time = storage_record(2, sequence=2)
    late = storage_record(
        1, sequence=1, event_time_utc=BASE + 10, available_time_utc=BASE + 30
    )
    records = (late, on_time, on_time)
    result = run_records(records)
    batch = admit(
        (result.state.dispositions,),
        bodies_for(records),
        as_of_utc=END,
        config=config(),
    )
    admitted = [o.record_id for log in batch.logs for o in log.observations]
    assert admitted == [on_time.record_id]
    assert batch.ignored_counts["duplicate"] == 1
    assert batch.ignored_counts["late-arrival"] == 1


@P2_FEATURES_02
def test_future_records_do_not_change_batch_bytes() -> None:
    known = (storage_record(1), storage_record(2))
    future = storage_record(3, available_time_utc=BASE + 5000)
    as_of = BASE + 1000
    short = run_records(known, as_of_utc=BASE + 9000)
    full = run_records((*known, future), as_of_utc=BASE + 9000)
    bodies = bodies_for((*known, future))
    a = admit((short.state.dispositions,), bodies, as_of_utc=as_of, config=config())
    b = admit((full.state.dispositions,), bodies, as_of_utc=as_of, config=config())
    assert batch_bytes(a) == batch_bytes(b)


@P2_FEATURES_02
def test_valid_late_correction_goes_into_original_slot() -> None:
    records = correction_records()
    result = run_records(records)
    bodies = bodies_for(records)
    bodies[body_key(records[2])] = body_for(records[2], bid="9.50")
    runs = (result.state.dispositions,)
    before = admit(
        runs, bodies, as_of_utc=records[1].available_time_utc, config=config()
    )
    after = admit(
        runs, bodies, as_of_utc=records[2].available_time_utc, config=config()
    )
    assert before.logs[0].log_revision == 0
    log = after.logs[0]
    assert log.log_revision == 1
    assert log.superseded == (body_key(records[0]),)
    assert log.observations[0].slot == 0
    assert log.observations[0].revision == 1
    assert log.observations[0].body.bid == Decimal("9.50")
    again = admit(
        runs, bodies, as_of_utc=records[1].available_time_utc, config=config()
    )
    assert batch_bytes(again) == batch_bytes(before)


@P2_FEATURES_02
def test_retention_is_applied_per_observation() -> None:
    original, later, correction = correction_records()
    # original -> correction -> newer: only the newer record remains
    corr_first = storage_record(
        3,
        sequence=3,
        revision=1,
        record_id="event:corrected",
        event_time_utc=original.event_time_utc,
        available_time_utc=original.available_time_utc + 2,
    )
    newer = storage_record(4, sequence=4)
    recs = (original, corr_first, newer)
    result = run_records(recs)
    small = config(limit=1, reseed=2)
    batch = admit(
        (result.state.dispositions,), bodies_for(recs), as_of_utc=END, config=small
    )
    assert [o.record_id for o in batch.logs[0].observations] == [newer.record_id]
    assert batch.logs[0].correction_reasons == ()
    # original -> newer -> correction (target evicted): appended and flagged
    recs = (original, later, correction)
    result = run_records(recs)
    batch = admit(
        (result.state.dispositions,), bodies_for(recs), as_of_utc=END, config=small
    )
    log = batch.logs[0]
    assert [o.record_id for o in log.observations] == [later.record_id]
    assert log.dropped_correction_count == 1
    assert "CORRECTION_BEYOND_RETENTION" in dict(log.correction_reasons)
    tail = tuple(
        storage_record(seq, sequence=seq, event_time_utc=BASE + 50 + 10 * seq)
        for seq in (4, 5)
    )
    recs = (*recs, *tail)
    result = run_records(recs)
    batch = admit(
        (result.state.dispositions,), bodies_for(recs), as_of_utc=END, config=small
    )
    assert batch.logs[0].correction_reasons == ()


def bar_records() -> tuple[StorageRecord, ...]:
    return tuple(
        stream_record(i, record_type="bar", event_type="bar", symbol="SPX", sequence=i)
        for i in range(1, 6)
    )


@P2_FEATURES_02
def test_g15_corrected_bar_keeps_slot_sequence() -> None:
    bars = bar_records()
    target = bars[3]
    fix = stream_record(
        9,
        record_type="bar",
        event_type="bar",
        symbol="SPX",
        sequence=9,
        revision=1,
        record_id=target.record_id,
        event_time_utc=target.event_time_utc,
        available_time_utc=bars[-1].available_time_utc + 50,
    )
    recs = (*bars, fix)
    result = run_stream(recs, record_type="bar")
    assert "correction" in result.state.dispositions[-1].classifications
    bodies = {body_key(r): bar_for(r) for r in bars}
    bodies[body_key(fix)] = bar_for(fix, high="7006", start=target.event_time_utc - 60)
    runs = (result.state.dispositions,)
    before = admit(runs, bodies, as_of_utc=bars[-1].available_time_utc, config=config())
    after = admit(runs, bodies, as_of_utc=END, config=config())
    slots_before = [o.slot for o in before.logs[0].observations]
    slots_after = [o.slot for o in after.logs[0].observations]
    assert slots_before == slots_after
    assert after.logs[0].observations[3].body.high.value == Decimal("7006")
    assert after.logs[0].observations[3].body.start_time_utc == (
        before.logs[0].observations[3].body.start_time_utc
    )
    moved = dict(bodies)
    moved[body_key(fix)] = bar_for(fix, start=target.event_time_utc - 30)
    with pytest.raises(FeatureIntegrityError):
        admit(runs, moved, as_of_utc=END, config=config())


@P2_FEATURES_02
def test_duplicate_bar_interval_fails_closed() -> None:
    bars = bar_records()[:2]
    result = run_stream(bars, record_type="bar")
    bodies = {body_key(r): bar_for(r) for r in bars}
    bodies[body_key(bars[1])] = bar_for(bars[1], start=bars[0].event_time_utc - 60)
    bodies[body_key(bars[1])] = bodies[body_key(bars[1])].model_copy(
        update={"end_time_utc": bars[0].event_time_utc}
    )
    with pytest.raises(FeatureIntegrityError):
        admit((result.state.dispositions,), bodies, as_of_utc=END, config=config())


@P2_FEATURES_02
def test_g16_cross_source_record_ids_do_not_collide() -> None:
    # A bare (record_id, revision) key would join both runs to one body.
    a = stream_record(1, source="synthetic-provider", record_id="event:1-0")
    b = stream_record(1, source="synthetic-alt", record_id="event:1-0")
    run_a = run_stream((a,), source="synthetic-provider").state.dispositions
    run_b = run_stream((b,), source="synthetic-alt").state.dispositions
    bodies = {body_key(a): body_for(a, "10.00"), body_key(b): body_for(b, "11.00")}
    batch = admit((run_a, run_b), bodies, as_of_utc=END, config=config())
    assert len(batch.logs) == 2
    bids = {log.stream.source: log.observations[0].body.bid for log in batch.logs}
    assert bids == {
        "synthetic-alt": Decimal("11.00"),
        "synthetic-provider": Decimal("10.00"),
    }


@P2_FEATURES_02
def test_record_type_event_type_mismatch_fails_closed() -> None:
    rec = stream_record(1, event_type="trade")
    result = run_stream((rec,))
    with pytest.raises(FeatureIntegrityError):
        admit(
            (result.state.dispositions,),
            {body_key(rec): body_for(rec)},
            as_of_utc=END,
            config=config(),
        )


def fixture_correction():
    records = correction_records()
    bodies = bodies_for(records)
    bodies[body_key(records[2])] = body_for(records[2], bid="9.50")
    return records, bodies, config()


def fixture_ignored():
    on_time = storage_record(2, sequence=2)
    late = storage_record(
        1, sequence=1, event_time_utc=BASE + 10, available_time_utc=BASE + 30
    )
    records = (late, on_time, on_time, storage_record(3, sequence=3))
    return records, bodies_for(records), config()


def fixture_retained_correction():
    original = storage_record(1, sequence=1, record_id="event:corrected")
    corr = storage_record(
        3,
        sequence=3,
        revision=1,
        record_id="event:corrected",
        event_time_utc=original.event_time_utc,
        available_time_utc=original.available_time_utc + 2,
    )
    records = (original, corr, storage_record(4, sequence=4))
    return records, bodies_for(records), config(limit=1)


def fixture_evicted_correction():
    tail = tuple(
        storage_record(seq, sequence=seq, event_time_utc=BASE + 50 + 10 * seq)
        for seq in (4, 5)
    )
    records = (*correction_records(), *tail)
    return records, bodies_for(records), config(limit=1, reseed=2)


def fixture_missing_body():
    records = (storage_record(1), storage_record(2), storage_record(3))
    bodies = bodies_for(records)
    del bodies[body_key(records[1])]
    return records, bodies, config()


FIXTURES = {
    "correction": fixture_correction,
    "ignored": fixture_ignored,
    "retained-correction": fixture_retained_correction,
    "evicted-correction": fixture_evicted_correction,
    "missing-body": fixture_missing_body,
}


def splits_for(records) -> list[int]:
    times = sorted({r.available_time_utc for r in records})
    return sorted({BASE, *times, *(x - 1 for x in times)})


@P2_FEATURES_02
@pytest.mark.parametrize("name", sorted(FIXTURES))
def test_admit_next_equals_admit_at_every_split(name: str) -> None:
    records, bodies, cfg = FIXTURES[name]()
    runs = (run_records(records).state.dispositions,)
    whole = admit(runs, bodies, as_of_utc=END, config=cfg)
    for split in splits_for(records):
        first = admit(runs, bodies, as_of_utc=split, config=cfg)
        resumed = admit_next(first, runs, bodies, as_of_utc=END, config=cfg)
        assert batch_bytes(resumed) == batch_bytes(whole), split


@P2_FEATURES_02
@pytest.mark.parametrize("name", sorted(FIXTURES))
def test_checkpoint_resume_at_every_split(name: str) -> None:
    records, bodies, cfg = FIXTURES[name]()
    runs = (run_records(records).state.dispositions,)
    revs = ("calendar:cboe-us-options:r1",)
    whole = admit(runs, bodies, as_of_utc=END, config=cfg)
    for split in splits_for(records):
        sealed = seal_checkpoint(
            admit(runs, bodies, as_of_utc=split, config=cfg), cfg, revs, KEY
        )
        opened = open_checkpoint(sealed, cfg, revs, KEY)
        resumed = admit_next(opened, runs, bodies, as_of_utc=END, config=cfg)
        assert batch_bytes(resumed) == batch_bytes(whole), split


@P2_FEATURES_02
def test_evicted_correction_is_dropped_and_flag_clears() -> None:
    records, bodies, cfg = fixture_evicted_correction()
    runs = (run_records(records).state.dispositions,)
    mid = admit(runs, bodies, as_of_utc=records[2].available_time_utc, config=cfg)
    log = mid.logs[0]
    assert log.dropped_correction_count == 1
    assert "CORRECTION_BEYOND_RETENTION" in dict(log.correction_reasons)
    assert all(o.revision == 0 for o in log.observations)
    end = admit(runs, bodies, as_of_utc=END, config=cfg)
    assert end.logs[0].correction_reasons == ()
    assert end.logs[0].dropped_correction_count == 1


@P2_FEATURES_02
def test_late_body_raises() -> None:
    records, bodies, cfg = fixture_missing_body()
    runs = (run_records(records).state.dispositions,)
    first = admit(runs, bodies, as_of_utc=records[1].available_time_utc, config=cfg)
    assert len(first.logs[0].missing_body_keys) == 1
    with pytest.raises(FeatureIntegrityError):
        admit_next(first, runs, bodies_for(records), as_of_utc=END, config=cfg)


@P2_FEATURES_02
def test_n9_never_admitted_target_first_record() -> None:
    o, later, c = correction_records()
    runs = (run_records((o, later, c)).state.dispositions,)
    bodies = bodies_for((o, later, c))
    del bodies[body_key(o)]
    for limit in (1, 3, 100):
        batch = admit(runs, bodies, as_of_utc=END, config=config(limit=limit))
        log = batch.logs[0]
        assert log.dropped_unadmitted_correction_count == 1
        assert log.dropped_correction_count == 0
        (mark,) = batch.watermark.streams
        assert mark.degraded_reasons == (
            "BODY_MISSING",
            "CORRECTION_TARGET_NEVER_ADMITTED",
        )
    only_o = admit(runs, bodies, as_of_utc=o.available_time_utc, config=config())
    (mark,) = only_o.watermark.streams
    assert mark.observation_count == 0 and mark.last_available_time_utc is None
    assert mark.degraded_reasons == ("BODY_MISSING",)


@P2_FEATURES_02
def test_n13_no_records_stream_capped_and_visible() -> None:
    recs = tuple(storage_record(i) for i in range(1, 201))
    runs = (run_records(recs, as_of_utc=END).state.dispositions,)
    batch = admit(runs, {}, as_of_utc=END, config=config(limit=3))
    assert len(batch.logs[0].missing_body_keys) == 3
    (mark,) = batch.watermark.streams
    assert mark.observation_count == 0 and mark.last_sequence_number is None
    assert mark.degraded_reasons == ("BODY_MISSING",)
    early = admit(
        runs, {}, as_of_utc=recs[1].available_time_utc, config=config(limit=3)
    )
    late_store = bodies_for(recs[:1])
    with pytest.raises(FeatureIntegrityError):
        admit_next(early, runs, late_store, as_of_utc=END, config=config(limit=3))


@P2_FEATURES_02
def test_n15_both_reasons() -> None:
    a = storage_record(1, sequence=1, record_id="event:a")
    b = storage_record(2, sequence=2)
    o = storage_record(3, sequence=3, record_id="event:o")
    d = storage_record(4, sequence=4)
    co = storage_record(
        5,
        sequence=5,
        revision=1,
        record_id="event:o",
        event_time_utc=o.event_time_utc,
        available_time_utc=d.available_time_utc + 20,
    )
    ca = storage_record(
        6,
        sequence=6,
        revision=1,
        record_id="event:a",
        event_time_utc=a.event_time_utc,
        available_time_utc=d.available_time_utc + 30,
    )
    tail = tuple(storage_record(i, sequence=i) for i in (7, 8))
    seq = (a, b, o, d, co, ca, *tail)
    runs = (run_records(seq).state.dispositions,)
    bodies = bodies_for(seq)
    del bodies[body_key(o)]
    mid = admit(runs, bodies, as_of_utc=ca.available_time_utc, config=config(limit=2))
    log = mid.logs[0]
    assert log.dropped_correction_count == 1
    assert log.dropped_unadmitted_correction_count == 1
    assert set(dict(log.correction_reasons)) == {
        "CORRECTION_BEYOND_RETENTION",
        "CORRECTION_TARGET_NEVER_ADMITTED",
    }
    end = admit(runs, bodies, as_of_utc=END, config=config(limit=2))
    assert end.logs[0].correction_reasons == ()


@P2_FEATURES_02
def test_n14_ingest_gap_by_slot() -> None:
    recs = (
        storage_record(1),
        storage_record(3),
        storage_record(4),
        storage_record(5),
        storage_record(6),
    )
    result = run_records(recs)
    labels = [d.classifications for d in result.state.dispositions]
    runs = (result.state.dispositions,)
    gap_index = next(i for i, c in enumerate(labels) if "sequence-gap" in c)
    cfg = config(limit=3)
    at_gap = admit(
        runs, bodies_for(recs), as_of_utc=recs[gap_index].available_time_utc, config=cfg
    )
    assert "INGEST_GAP" in at_gap.watermark.streams[0].degraded_reasons
    held = admit(
        runs,
        bodies_for(recs),
        as_of_utc=recs[gap_index + 2].available_time_utc,
        config=cfg,
    )
    assert "INGEST_GAP" in held.watermark.streams[0].degraded_reasons
    gone = admit(
        runs,
        bodies_for(recs),
        as_of_utc=recs[gap_index + 3].available_time_utc,
        config=cfg,
    )
    assert "INGEST_GAP" not in gone.watermark.streams[0].degraded_reasons


@P2_FEATURES_02
def test_missing_key_leaves_window() -> None:
    recs = tuple(storage_record(i) for i in range(1, 7))
    runs = (run_records(recs).state.dispositions,)
    bodies = bodies_for(recs)
    del bodies[body_key(recs[1])]
    cfg = config(limit=3)
    early = admit(runs, bodies, as_of_utc=recs[2].available_time_utc, config=cfg)
    (mark,) = early.watermark.streams
    assert mark.missing_body_count == 1 and "BODY_MISSING" in mark.degraded_reasons
    still = admit(runs, bodies, as_of_utc=recs[4].available_time_utc, config=cfg)
    assert len(still.logs[0].missing_body_keys) == 1
    late = admit(runs, bodies, as_of_utc=recs[5].available_time_utc, config=cfg)
    assert late.logs[0].missing_body_keys == ()
    assert "BODY_MISSING" not in late.watermark.streams[0].degraded_reasons


@P2_FEATURES_02
def test_flags_change_market_state_hash() -> None:

    recs = tuple(storage_record(i) for i in range(1, 4))
    runs = (run_records(recs).state.dispositions,)
    full = admit(runs, bodies_for(recs), as_of_utc=END, config=config())
    gap = bodies_for(recs)
    del gap[body_key(recs[1])]
    holed = admit(runs, gap, as_of_utc=END, config=config())
    common = {"as_of_utc": END, "features": (), "valid_until_utc": END}
    a = build_market_state(**state_fields(watermark=full.watermark, **common))
    b = build_market_state(**state_fields(watermark=holed.watermark, **common))
    assert a.state_sha256 != b.state_sha256


SCHEDULE_FIXTURES = sorted(FIXTURES)


@P2_FEATURES_02
@settings(max_examples=20, deadline=None)
@given(
    name=st.sampled_from(SCHEDULE_FIXTURES),
    cuts=st.lists(st.integers(min_value=0, max_value=1500), max_size=5),
    seal_at=st.integers(min_value=0, max_value=5),
)
def test_schedule_independence(name: str, cuts: list[int], seal_at: int) -> None:
    records, bodies, cfg = FIXTURES[name]()
    runs = (run_records(records).state.dispositions,)
    cold = admit(runs, bodies, as_of_utc=END, config=cfg)
    schedule = sorted(set(BASE + c for c in cuts))
    batch = None
    for index, as_of in enumerate(schedule):
        if batch is None:
            batch = admit(runs, bodies, as_of_utc=as_of, config=cfg)
        else:
            batch = admit_next(batch, runs, bodies, as_of_utc=as_of, config=cfg)
        if index == seal_at:
            revs = ("calendar:cboe-us-options:r1",)
            batch = open_checkpoint(
                seal_checkpoint(batch, cfg, revs, KEY), cfg, revs, KEY
            )
    final = (
        admit(runs, bodies, as_of_utc=END, config=cfg)
        if batch is None
        else admit_next(batch, runs, bodies, as_of_utc=END, config=cfg)
    )
    assert batch_bytes(final) == batch_bytes(cold)


@P2_FEATURES_02
def test_skipped_unseen_old_disposition_is_not_admitted() -> None:
    records, bodies, cfg = fixture_correction()
    runs = (run_records(records).state.dispositions,)
    first = admit(runs, bodies, as_of_utc=END - 1, config=cfg)
    extra = stream_record(
        7, source="synthetic-alt", event_time_utc=BASE + 1, available_time_utc=BASE + 5
    )
    extra_run = run_stream((extra,), source="synthetic-alt").state.dispositions
    more = {**bodies, body_key(extra): body_for(extra)}
    resumed = admit_next(first, (*runs, extra_run), more, as_of_utc=END, config=cfg)
    assert [log.stream.source for log in resumed.logs] == ["synthetic-provider"]


@P2_FEATURES_02
def test_body_type_and_bar_source_are_checked() -> None:
    rec = storage_record(1)
    result = run_records((rec,))
    quote = QuoteObservation(
        schema_version="1.0.0",
        record_id=rec.record_id,
        revision=0,
        canonical_symbol="SPXW",
        bid="1",
        ask="2",
        bid_size="1",
        ask_size="1",
    )
    with pytest.raises(FeatureIntegrityError):
        admit(
            (result.state.dispositions,),
            {body_key(rec): quote},
            as_of_utc=END,
            config=config(),
        )
    bars = bar_records()[:1]
    bar_run = run_stream(bars, record_type="bar")
    wrong = bar_for(bars[0]).model_copy(update={"source": "other"})
    with pytest.raises(FeatureIntegrityError):
        admit(
            (bar_run.state.dispositions,),
            {body_key(bars[0]): wrong},
            as_of_utc=END,
            config=config(),
        )


@P2_FEATURES_02
def test_g18_feature_fresh_until_is_per_stream() -> None:
    minute = 60_000_000_000
    records, bodies, _ = fixture_correction()
    runs = (run_records(records).state.dispositions,)
    batch = admit(runs, bodies, as_of_utc=END, config=config())
    template = batch.logs[0].observations[0]
    window = [
        template.model_copy(
            update={
                "event_time_utc": m * minute,
                "available_time_utc": m * minute,
                "slot": m,
            }
        )
        for m in range(6, 21)
    ]
    cap = StreamCapability(
        schema_version="1.0.0", stream=template.stream, max_age_ns=5 * minute
    )
    cfg = FeatureEngineConfig(
        schema_version="1.0.0",
        max_retained_observations_per_stream=100,
        reseed_after_observations=2,
        capabilities=(cap,),
    )
    assert feature_fresh_until(window, cfg) == 25 * minute
    other_stream = template.stream.model_copy(update={"source": "synthetic-alt"})
    other = template.model_copy(
        update={"stream": other_stream, "event_time_utc": 15 * minute}
    )
    cap2 = cap.model_copy(update={"stream": other_stream})
    caps = tuple(sorted((cap, cap2), key=lambda c: c.stream))
    cfg2 = cfg.model_copy(update={"capabilities": caps})
    assert feature_fresh_until([*window, other], cfg2) == 20 * minute
    with pytest.raises(FeatureIntegrityError):
        feature_fresh_until([other], cfg)


def capability(delay: int = 0, max_age: int = 5) -> StreamCapability:
    return StreamCapability(
        schema_version="1.0.0",
        stream=StreamKey(
            schema_version="1.0.0",
            source="synthetic",
            canonical_symbol="SPX",
            record_type="index-level",
        ),
        declared_delay_ns=delay,
        max_age_ns=max_age,
    )


def state_with(as_of: int, fresh: int):

    fv = FeatureValue(
        schema_version="1.0.0",
        name="price.atr_14",
        status="OK",
        value=Decimal("1"),
        fresh_until_utc=fresh,
    )
    return build_market_state(
        **state_fields(
            as_of_utc=as_of,
            watermark=watermark(as_of),
            features=(fv,),
            valid_until_utc=fresh,
        )
    )


@P2_FEATURES_02
def test_freshness_budget_b2_arithmetic() -> None:
    assert fresh_until(100, capability(delay=7, max_age=5)) == 112
    with pytest.raises(ValueError):
        FeatureValue(
            schema_version="1.0.0", name="price.atr_14", status="OK", value=Decimal("1")
        )
    newest_available = 103
    budget = fresh_until(100, capability(max_age=10))
    state = state_with(as_of=newest_available + 1, fresh=budget)
    assert state.valid_until_utc >= state.as_of_utc
    with pytest.raises(ValueError):
        state_with(as_of=budget + 1, fresh=budget)


@P2_FEATURES_02
def test_missing_mismatched_and_conflicting_bodies() -> None:
    records = (storage_record(1), storage_record(2))
    result = run_records(records)
    runs = (result.state.dispositions,)
    partial = {body_key(records[0]): body_for(records[0])}
    batch = admit(runs, partial, as_of_utc=END, config=config())
    assert len(batch.logs[0].missing_body_keys) == 1
    wrong = bodies_for(records)
    wrong[body_key(records[1])] = body_for(records[0])
    with pytest.raises(FeatureIntegrityError):
        admit(runs, wrong, as_of_utc=END, config=config())
    first = admit(
        runs,
        bodies_for(records),
        as_of_utc=records[0].available_time_utc,
        config=config(),
    )
    changed = bodies_for(records)
    changed[body_key(records[0])] = body_for(records[0], bid="1.00")
    with pytest.raises(FeatureIntegrityError):
        admit_next(first, runs, changed, as_of_utc=END, config=config())


@P2_FEATURES_02
def test_merge_key_matches_public_replay_order() -> None:
    records = (
        storage_record(1, sequence=5, available_time_utc=BASE + 400),
        storage_record(2, sequence=1, available_time_utc=BASE + 100),
        storage_record(3, sequence=3, available_time_utc=BASE + 250),
    )
    result = run_records(records, as_of_utc=END)
    replay_ids = [row.storage_record.record_id for row in result.state.dispositions]
    by_public_key = [
        record.record_id for record in sorted(records, key=disposition_merge_key)
    ]
    assert replay_ids == by_public_key
    accepted_ids = [
        row.storage_record.record_id
        for row in result.state.dispositions
        if "accepted" in row.classifications
    ]
    batch = admit(
        (result.state.dispositions,),
        bodies_for(records),
        as_of_utc=END,
        config=config(),
    )
    admitted = [obs.record_id for obs in batch.logs[0].observations]
    assert admitted == accepted_ids


@P2_FEATURES_02
def test_two_source_merge_is_order_independent() -> None:
    a = tuple(stream_record(i, source="synthetic-provider") for i in (1, 2))
    b = tuple(stream_record(i, source="synthetic-alt") for i in (1, 3))
    run_a = run_stream(a, source="synthetic-provider").state.dispositions
    run_b = run_stream(b, source="synthetic-alt").state.dispositions
    bodies = bodies_for((*a, *b))
    one = admit((run_a, run_b), bodies, as_of_utc=END, config=config())
    two = admit(
        (tuple(reversed(run_b)), tuple(reversed(run_a))),
        bodies,
        as_of_utc=END,
        config=config(),
    )
    assert batch_bytes(one) == batch_bytes(two)
    assert len(one.logs) == 2


@P2_FEATURES_02
def test_single_run_source_watermark_matches_replay() -> None:
    records = (storage_record(1), storage_record(2))
    result = run_records(records)
    batch = admit(
        (result.state.dispositions,),
        bodies_for(records),
        as_of_utc=END,
        config=config(),
    )
    assert dict(batch.watermark.source_watermarks) == result.state.source_watermarks


HASH_SCRIPT = """
from p2_features_fixtures import run_records, storage_record
from test_p2_features_spec import END, bodies_for, config, state_fields
from ceres_features import admit, build_market_state, model_sha256
records = tuple(storage_record(i) for i in range(1, 6))
result = run_records(records)
runs = (result.state.dispositions,)
batch = admit(runs, bodies_for(records), as_of_utc=END, config=config())
state = build_market_state(**state_fields())
print(model_sha256(batch), state.state_sha256)
"""


@P2_FEATURES_01
def test_hash_seed_determinism_across_processes() -> None:
    outputs = []
    for seed in ("0", "4242"):
        env = {**os.environ, "PYTHONHASHSEED": seed}
        done = subprocess.run(
            [sys.executable, "-c", HASH_SCRIPT],
            cwd=Path(__file__).parent,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        outputs.append(done.stdout.strip())
    assert outputs[0] == outputs[1]
    assert len(outputs[0].split()) == 2


@P2_FEATURES_02
@settings(max_examples=25, deadline=None)
@given(cut=st.integers(min_value=0, max_value=800))
def test_prefix_property(cut: int) -> None:
    records = tuple(storage_record(i) for i in range(1, 8))
    result = run_records(records)
    bodies = bodies_for(records)
    runs = (result.state.dispositions,)
    full = admit(runs, bodies, as_of_utc=END, config=config())
    part = admit(runs, bodies, as_of_utc=BASE + cut, config=config())
    full_ids = [o.record_id for o in full.logs[0].observations]
    part_ids = [o.record_id for log in part.logs for o in log.observations]
    assert part_ids == full_ids[: len(part_ids)]


def _runs_for(name: str):
    if name in FIXTURES:
        records, bodies, _ = FIXTURES[name]()
        return (run_records(records).state.dispositions,), bodies
    if name == "gap":
        recs = (
            storage_record(1),
            storage_record(3),
            storage_record(4, event_time_utc=BASE + 5000),
            storage_record(5, event_time_utc=BASE + 5010),
            storage_record(6, event_time_utc=BASE + 5020),
        )
        return (run_records(recs).state.dispositions,), bodies_for(recs)
    if name == "leading-miss":
        o, later, c = correction_records()
        tail = tuple(
            storage_record(i, sequence=i, event_time_utc=BASE + 100 + 10 * i)
            for i in (4, 5, 6)
        )
        recs = (o, later, c, *tail)
        bodies = bodies_for(recs)
        del bodies[body_key(o)]
        return (run_records(recs).state.dispositions,), bodies
    if name == "no-records":
        recs = tuple(storage_record(i) for i in range(1, 9))
        return (run_records(recs).state.dispositions,), {}
    if name == "two-streams":
        a = tuple(stream_record(i, source="synthetic-provider") for i in (1, 3, 5))
        b = tuple(
            stream_record(i, source="synthetic-alt", event_time_utc=BASE + 100 * i + 50)
            for i in (1, 2, 4)
        )
        runs = (
            run_stream(a, source="synthetic-provider").state.dispositions,
            run_stream(b, source="synthetic-alt").state.dispositions,
        )
        bodies = bodies_for(a)
        bodies.update(bodies_for(b))
        del bodies[body_key(b[1])]
        return runs, bodies
    raise KeyError(name)


V24_FIXTURES = (*sorted(FIXTURES), "gap", "leading-miss", "no-records", "two-streams")


@P2_FEATURES_02
@pytest.mark.parametrize("name", V24_FIXTURES)
@pytest.mark.parametrize("limit", (1, 2, 3, 100))
def test_schedule_independence_every_split(name: str, limit: int) -> None:
    runs, bodies = _runs_for(name)
    cfg = config(limit=limit)
    times = sorted({d.storage_record.available_time_utc for run in runs for d in run})
    end = times[-1] + 1
    cold = batch_bytes(admit(runs, bodies, as_of_utc=end, config=cfg))
    revs = ("calendar:cboe-us-options:r1",)
    for t in times:
        first = admit(runs, bodies, as_of_utc=t, config=cfg)
        resumed = open_checkpoint(
            seal_checkpoint(first, cfg, revs, KEY), cfg, revs, KEY
        )
        for start in (first, resumed):
            final = admit_next(start, runs, bodies, as_of_utc=end, config=cfg)
            assert batch_bytes(final) == cold
    assert batch_bytes(admit(runs, bodies, as_of_utc=end, config=cfg)) == cold


@P2_FEATURES_02
@settings(max_examples=40, deadline=None)
@given(
    name=st.sampled_from(V24_FIXTURES),
    limit=st.sampled_from((1, 2, 3, 100)),
    cuts=st.lists(st.integers(min_value=0, max_value=6000), max_size=6),
    seal_at=st.integers(min_value=0, max_value=6),
)
def test_schedule_independence_random(
    name: str, limit: int, cuts: list[int], seal_at: int
) -> None:
    runs, bodies = _runs_for(name)
    cfg = config(limit=limit)
    times = sorted({d.storage_record.available_time_utc for run in runs for d in run})
    end = times[-1] + 1
    cold = batch_bytes(admit(runs, bodies, as_of_utc=end, config=cfg))
    revs = ("calendar:cboe-us-options:r1",)
    batch = None
    for index, as_of in enumerate(sorted({min(BASE + c, end) for c in cuts})):
        batch = (
            admit(runs, bodies, as_of_utc=as_of, config=cfg)
            if batch is None
            else admit_next(batch, runs, bodies, as_of_utc=as_of, config=cfg)
        )
        if index == seal_at:
            batch = open_checkpoint(
                seal_checkpoint(batch, cfg, revs, KEY), cfg, revs, KEY
            )
    final = (
        admit(runs, bodies, as_of_utc=end, config=cfg)
        if batch is None
        else admit_next(batch, runs, bodies, as_of_utc=end, config=cfg)
    )
    assert batch_bytes(final) == cold


@P2_FEATURES_01
def test_market_state_feature_and_watermark_changes_affect_hash() -> None:
    first = build_market_state(**state_fields())
    valued = build_market_state(
        **state_fields(
            features=(feature("price.atr_14", "9.00"),),
            valid_until_utc=1_000,
        )
    )
    assert valued.state_sha256 != first.state_sha256
    moved = FeatureWatermark(
        schema_version="1.0.0",
        as_of_utc=100,
        source_watermarks={"synthetic": 40},
        streams=(),
    )
    marked = build_market_state(**state_fields(watermark=moved))
    assert marked.state_sha256 != first.state_sha256
    walk_no_float(marked.model_dump(mode="json"))
    assert "node_execution_count" not in MarketState.model_fields


@P2_FEATURES_02
def test_admit_accepts_replay_result_and_disposition_sequences() -> None:
    records = (storage_record(1), storage_record(2))
    result = run_records(records)
    bodies = bodies_for(records)
    from_result = admit((result,), bodies, as_of_utc=END, config=config())
    from_rows = admit(
        (result.state.dispositions,), bodies, as_of_utc=END, config=config()
    )
    assert batch_bytes(from_result) == batch_bytes(from_rows)
    assert from_result.logs[0].observations[0].snapshot_id == (
        result.state.dispositions[0].snapshot.snapshot_id
    )

    class _Duck:
        def __init__(self, rows: object) -> None:
            self.dispositions = rows

    with pytest.raises(TypeError):
        admit(
            (_Duck(result.state.dispositions),), bodies, as_of_utc=END, config=config()
        )


@P2_FEATURES_02
def test_duplicate_run_matches_single_run_bytes() -> None:
    records = (storage_record(1), storage_record(2), storage_record(2))
    result = run_records(records)
    run = result.state.dispositions
    bodies = bodies_for(records)
    single = admit((run,), bodies, as_of_utc=END, config=config())
    doubled = admit((run, run), bodies, as_of_utc=END, config=config())
    assert batch_bytes(doubled) == batch_bytes(single)
    assert single.ignored_counts["duplicate"] == 1

    origin = storage_record(1, sequence=1, record_id="event:origin")
    other = storage_record(2, sequence=2, record_id="event:other")
    correction = storage_record(
        3,
        sequence=3,
        revision=1,
        record_id="event:origin",
        event_time_utc=origin.event_time_utc,
        available_time_utc=other.available_time_utc + 20,
    )
    window = (origin, other, correction)
    replayed = run_records(window).state.dispositions
    # Same bodies, different arrival indexes, so identity dedup does not apply.
    shifted = tuple(
        row.model_copy(
            update={
                "arrival_index": row.arrival_index + 50,
                "order_index": row.order_index + 50,
            }
        )
        for row in replayed
    )
    partial = {body_key(correction): body_for(correction)}
    small = config(limit=2)
    once = admit((replayed,), partial, as_of_utc=END, config=small)
    twice = admit((replayed, shifted), partial, as_of_utc=END, config=small)
    log = once.logs[0]
    assert log.dropped_unadmitted_correction_count == 1
    assert log.dropped_correction_count == 0
    assert batch_bytes(twice) == batch_bytes(once)


@P2_FEATURES_02
def test_missing_snapshot_on_accepted_disposition_fails_closed() -> None:
    record = storage_record(1)
    result = run_records((record,))
    bare = result.state.dispositions[0].model_copy(update={"snapshot": None})
    with pytest.raises(FeatureIntegrityError):
        admit(((bare,),), bodies_for((record,)), as_of_utc=END, config=config())


@P2_FEATURES_02
def test_correction_does_not_move_last_appended_fields() -> None:
    records = correction_records()
    result = run_records(records)
    bodies = bodies_for(records)
    batch = admit((result.state.dispositions,), bodies, as_of_utc=END, config=config())
    appended = records[1]
    log = batch.logs[0]
    assert log.last_available_time_utc == appended.available_time_utc
    assert log.last_sequence_number == appended.sequence_number
    mark = batch.watermark.streams[0]
    assert mark.last_available_time_utc == appended.available_time_utc
    assert mark.last_sequence_number == appended.sequence_number
    assert log.observations[0].available_time_utc == records[2].available_time_utc


@P2_FEATURES_02
def test_trade_with_body_counts_as_missing() -> None:
    record = stream_record(1, record_type="trade", event_type="trade", symbol="SPX")
    result = run_stream((record,), record_type="trade")
    quote = QuoteObservation(
        schema_version="1.0.0",
        record_id=record.record_id,
        revision=record.revision,
        canonical_symbol=record.canonical_symbol or "SPX",
        bid="1",
        ask="2",
        bid_size="1",
        ask_size="1",
    )
    batch = admit(
        (result.state.dispositions,),
        {body_key(record): quote},
        as_of_utc=END,
        config=config(),
    )
    assert batch.logs[0].observations == ()
    assert batch.logs[0].missing_body_keys[0][0] == body_key(record)
    assert batch.watermark.streams[0].degraded_reasons == ("BODY_MISSING",)
    assert batch.watermark.streams[0].observation_count == 0


@P2_FEATURES_02
def test_trade_with_body_resumes_like_cold_admit() -> None:
    records = tuple(
        stream_record(i, record_type="trade", event_type="trade", symbol="SPX")
        for i in range(1, 4)
    )
    runs = (run_stream(records, record_type="trade").state.dispositions,)
    bodies = {
        body_key(record): QuoteObservation(
            schema_version="1.0.0",
            record_id=record.record_id,
            revision=record.revision,
            canonical_symbol=record.canonical_symbol or "SPX",
            bid="1",
            ask="2",
            bid_size="1",
            ask_size="1",
        )
        for record in records
    }
    cfg = config()
    cold = admit(runs, bodies, as_of_utc=END, config=cfg)
    assert cold.logs[0].observations == ()
    assert len(cold.logs[0].missing_body_keys) == len(records)
    whole = batch_bytes(cold)
    revs = ("calendar:cboe-us-options:r1",)
    for split in splits_for(records):
        first = admit(runs, bodies, as_of_utc=split, config=cfg)
        assert batch_bytes(
            admit_next(first, runs, bodies, as_of_utc=END, config=cfg)
        ) == (whole)
        opened = open_checkpoint(seal_checkpoint(first, cfg, revs, KEY), cfg, revs, KEY)
        assert (
            batch_bytes(admit_next(opened, runs, bodies, as_of_utc=END, config=cfg))
            == whole
        )


@P2_FEATURES_02
def test_superseded_stays_bounded_for_many_corrections() -> None:
    original = storage_record(1, sequence=1, record_id="event:corrected")
    revisions = tuple(
        storage_record(
            index,
            sequence=index,
            revision=index - 1,
            record_id="event:corrected",
            event_time_utc=original.event_time_utc,
            available_time_utc=original.available_time_utc + index,
        )
        for index in range(2, 31)
    )
    records = (original, *revisions)
    result = run_records(records, as_of_utc=END)
    runs = (result.state.dispositions,)
    bodies = bodies_for(records)
    small = config(limit=1)
    batch = admit(runs, bodies, as_of_utc=END, config=small)
    assert len(batch.logs[0].observations) == 1
    assert len(batch.logs[0].superseded) <= 1
    assert "correction" in result.state.dispositions[-1].classifications
    midpoint = revisions[9].available_time_utc
    first = admit(runs, bodies, as_of_utc=midpoint, config=small)
    resumed = admit_next(first, runs, bodies, as_of_utc=END, config=small)
    assert batch_bytes(resumed) == batch_bytes(batch)
    assert len(resumed.logs[0].superseded) <= 1


@P2_FEATURES_02
def test_capped_superseded_key_with_different_body_fails_closed() -> None:
    original = storage_record(1, sequence=1, record_id="event:corrected")
    revisions = tuple(
        storage_record(
            index,
            sequence=index,
            revision=index - 1,
            record_id="event:corrected",
            event_time_utc=original.event_time_utc,
            available_time_utc=original.available_time_utc + index,
        )
        for index in range(2, 4)
    )
    records = (original, *revisions)
    result = run_records(records, as_of_utc=END)
    runs = (result.state.dispositions,)
    bodies = bodies_for(records)
    small = config(limit=1)
    covered = revisions[-1].available_time_utc
    batch = admit(runs, bodies, as_of_utc=covered, config=small)
    assert body_key(original) not in batch.logs[0].superseded
    assert batch.logs[0].observations[0].revision == revisions[-1].revision
    original_row = next(
        row
        for row in result.state.dispositions
        if row.storage_record.revision == 0
        and row.storage_record.record_id == original.record_id
    )
    late = original_row.model_copy(
        update={
            "storage_record": original_row.storage_record.model_copy(
                update={"available_time_utc": covered + 10}
            )
        }
    )
    conflict = dict(bodies)
    conflict[body_key(original)] = body_for(original, bid="1.00")
    with pytest.raises(FeatureIntegrityError):
        admit_next(
            batch,
            ((late,),),
            conflict,
            as_of_utc=covered + 20,
            config=small,
        )


@P2_FEATURES_02
def test_checkpoint_rejects_wrong_key_config_and_flipped_byte() -> None:
    records = (storage_record(1),)
    runs = (run_records(records).state.dispositions,)
    cfg = config()
    batch = admit(runs, bodies_for(records), as_of_utc=END, config=cfg)
    revs = ("calendar:cboe-us-options:r1",)
    sealed = seal_checkpoint(batch, cfg, revs, KEY)
    with pytest.raises(FeatureIntegrityError):
        open_checkpoint(sealed, cfg, revs, OTHER_KEY)
    other = cfg.model_copy(
        update={"reseed_after_observations": cfg.reseed_after_observations + 1}
    )
    with pytest.raises(FeatureIntegrityError):
        open_checkpoint(sealed, other, revs, KEY)
    with pytest.raises(FeatureIntegrityError):
        open_checkpoint(sealed, cfg, ("calendar:other:r1",), KEY)
    tampered_batch = sealed.batch.model_copy(
        update={"as_of_utc": sealed.batch.as_of_utc + 1}
    )
    flipped = FeatureCheckpoint.model_construct(
        schema_version=sealed.schema_version,
        batch=tampered_batch,
        config_sha256=sealed.config_sha256,
        registry_revisions=sealed.registry_revisions,
        checkpoint_sha256=sealed.checkpoint_sha256,
        authentication=sealed.authentication,
    )
    with pytest.raises(FeatureIntegrityError, match="sha256"):
        open_checkpoint(flipped, cfg, revs, KEY)


@P2_FEATURES_02
def test_first_seen_positive_revision_from_replay_is_admitted() -> None:
    record = storage_record(1, revision=1, record_id="event:first-rev")
    result = run_records((record,), as_of_utc=END)
    assert result.state.dispositions[0].classifications == ("accepted",)
    batch = admit(
        (result.state.dispositions,),
        bodies_for((record,)),
        as_of_utc=END,
        config=config(),
    )
    assert batch.logs[0].observations[0].revision == 1
    assert batch.logs[0].highest_revisions == (("event:first-rev", 1),)


@P2_FEATURES_02
def test_positive_high_water_marks_stay_within_four_windows() -> None:
    """Twenty revision-1 records and retention 1 do not leave twenty marks.

    The live record is still refused when a lower revision arrives. A mark
    that fell out of the four-window cap is no longer stored.
    """
    records = tuple(
        storage_record(
            index, sequence=index, revision=1, record_id=f"event:rev-{index}"
        )
        for index in range(1, 21)
    )
    result = run_records(records, as_of_utc=END)
    cfg = config(limit=1)
    batch = admit(
        (result.state.dispositions,),
        bodies_for(records),
        as_of_utc=END,
        config=cfg,
    )
    marks = batch.logs[0].highest_revisions
    assert len(marks) == 4
    live_id = batch.logs[0].observations[0].record_id
    assert (live_id, 1) in marks
    assert records[0].record_id not in {record_id for record_id, _rev in marks}
    retained_id = next(record_id for record_id, _rev in marks if record_id != live_id)
    retained = next(record for record in records if record.record_id == retained_id)
    late = retained.model_copy(update={"revision": 0, "available_time_utc": END + 10})
    bodies = bodies_for((*records, late))
    with pytest.raises(FeatureIntegrityError, match="below the highest revision seen"):
        admit_next(
            batch,
            ((make_disposition(late),),),
            bodies,
            as_of_utc=END + 20,
            config=cfg,
        )


@P2_FEATURES_02
def test_zero_revision_marks_do_not_accumulate() -> None:
    """A revision of zero cannot reject a later revision, so it is not stored.

    The map therefore does not grow with every admitted record. A mark above
    zero still survives eviction; that refusal is covered separately.
    """
    records = tuple(
        storage_record(index, sequence=index, record_id=f"event:plain-{index}")
        for index in range(1, 8)
    )
    result = run_records(records, as_of_utc=END)
    batch = admit(
        (result.state.dispositions,),
        bodies_for(records),
        as_of_utc=END,
        config=config(limit=1),
    )
    assert len(batch.logs[0].observations) == 1
    assert batch.logs[0].dropped_count == 6
    assert batch.logs[0].highest_revisions == ()


@P2_FEATURES_02
def test_late_lower_revision_after_eviction_is_refused() -> None:
    """A retired higher revision still refuses an accepted lower copy.

    Cold admit, resume, and checkpoint resume share the high-water mark.
    """
    record_id = "event:evicted"
    original = storage_record(1, sequence=1, record_id=record_id)
    revised = storage_record(
        2,
        sequence=2,
        revision=1,
        record_id=record_id,
        event_time_utc=original.event_time_utc,
        available_time_utc=original.available_time_utc + 10,
    )
    extras = tuple(
        storage_record(index, sequence=index, record_id=f"event:later-{index}")
        for index in range(3, 6)
    )
    records = (original, revised, *extras)
    result = run_records(records, as_of_utc=END)
    covered = extras[-1].available_time_utc
    mid = revised.available_time_utc
    head_rows = tuple(
        row
        for row in result.state.dispositions
        if row.storage_record.available_time_utc <= mid
    )
    tail_rows = tuple(
        row
        for row in result.state.dispositions
        if row.storage_record.available_time_utc > mid
    )
    bodies = bodies_for(records)
    cfg = config(limit=1)
    revs = ("calendar:cboe-us-options:r1",)
    cold = admit(
        (result.state.dispositions,),
        bodies,
        as_of_utc=covered,
        config=cfg,
    )
    head = admit((head_rows,), bodies, as_of_utc=mid, config=cfg)
    resumed = admit_next(head, (tail_rows,), bodies, as_of_utc=covered, config=cfg)
    opened = open_checkpoint(seal_checkpoint(head, cfg, revs, KEY), cfg, revs, KEY)
    from_checkpoint = admit_next(
        opened,
        (tail_rows,),
        bodies,
        as_of_utc=covered,
        config=cfg,
    )
    assert batch_bytes(cold) == batch_bytes(resumed) == batch_bytes(from_checkpoint)
    assert cold.logs[0].observations[0].record_id == extras[-1].record_id
    assert (record_id, 1) in cold.logs[0].highest_revisions
    late_record = original.model_copy(update={"available_time_utc": covered + 10})
    late = make_disposition(late_record)
    assert late.classifications == ("accepted",)
    late_time = covered + 20
    sealed_cold = open_checkpoint(
        seal_checkpoint(cold, cfg, revs, KEY),
        cfg,
        revs,
        KEY,
    )
    for prior, runs in (
        (None, (result.state.dispositions + (late,),)),
        (cold, ((late,),)),
        (sealed_cold, ((late,),)),
    ):
        with pytest.raises(
            FeatureIntegrityError,
            match="below the highest revision seen",
        ):
            admit_next(prior, runs, bodies, as_of_utc=late_time, config=cfg)


@P2_FEATURES_02
def test_retained_superseded_hash_matches_on_resume_and_cold_admit() -> None:
    """A retained superseded key keeps its hash, so resume matches cold admit."""
    original = storage_record(1, sequence=1, record_id="event:corrected")
    revised = storage_record(
        2,
        sequence=2,
        revision=1,
        record_id="event:corrected",
        event_time_utc=original.event_time_utc,
        available_time_utc=original.available_time_utc + 10,
    )
    records = (original, revised)
    result = run_records(records, as_of_utc=END)
    covered = revised.available_time_utc
    late_time = covered + 20
    original_row = next(
        row for row in result.state.dispositions if row.storage_record.revision == 0
    )
    late = original_row.model_copy(
        update={
            "storage_record": original_row.storage_record.model_copy(
                update={"available_time_utc": covered + 10}
            )
        }
    )
    bodies = bodies_for(records)
    cfg = config(limit=5)
    cold = admit(
        (result.state.dispositions + (late,),),
        bodies,
        as_of_utc=late_time,
        config=cfg,
    )
    first = admit(
        (result.state.dispositions,),
        bodies,
        as_of_utc=covered,
        config=cfg,
    )
    assert body_key(original) in first.logs[0].superseded
    assert first.logs[0].superseded_body_sha256[0][0] == body_key(original)
    resumed = admit_next(
        first,
        ((late,),),
        bodies,
        as_of_utc=late_time,
        config=cfg,
    )
    assert batch_bytes(resumed) == batch_bytes(cold)
    conflict = dict(bodies)
    conflict[body_key(original)] = body_for(original, bid="1.00")
    with pytest.raises(FeatureIntegrityError, match="unknown or differs"):
        admit_next(
            first,
            ((late,),),
            conflict,
            as_of_utc=late_time,
            config=cfg,
        )


@P2_FEATURES_02
def test_capped_superseded_key_fails_closed_on_cold_admit_and_resume() -> None:
    """Capped-out keys are not hashed, so cold admit and resume both fail closed."""
    original = storage_record(1, sequence=1, record_id="event:corrected")
    revisions = tuple(
        storage_record(
            index,
            sequence=index,
            revision=index - 1,
            record_id="event:corrected",
            event_time_utc=original.event_time_utc,
            available_time_utc=original.available_time_utc + index,
        )
        for index in range(2, 4)
    )
    records = (original, *revisions)
    result = run_records(records, as_of_utc=END)
    covered = revisions[-1].available_time_utc
    late_time = covered + 20
    original_row = next(
        row for row in result.state.dispositions if row.storage_record.revision == 0
    )
    late = original_row.model_copy(
        update={
            "storage_record": original_row.storage_record.model_copy(
                update={"available_time_utc": covered + 10}
            )
        }
    )
    bodies = bodies_for(records)
    small = config(limit=1)
    first = admit(
        (result.state.dispositions,),
        bodies,
        as_of_utc=covered,
        config=small,
    )
    assert body_key(original) not in first.logs[0].superseded
    with pytest.raises(FeatureIntegrityError, match="capped superseded"):
        admit(
            (result.state.dispositions + (late,),),
            bodies,
            as_of_utc=late_time,
            config=small,
        )
    with pytest.raises(FeatureIntegrityError, match="capped superseded"):
        admit_next(
            first,
            ((late,),),
            bodies,
            as_of_utc=late_time,
            config=small,
        )


@P2_FEATURES_02
def test_merge_key_hash_breaks_ties_like_replay() -> None:
    left = storage_record(1, sequence=4, record_id="event:tie")
    right = left.model_copy(
        update={"payload_json": left.payload_json.replace('"green"', '"amber"', 1)}
    )
    assert disposition_merge_key(left)[:-1] == disposition_merge_key(right)[:-1]
    assert disposition_merge_key(left)[-1] != disposition_merge_key(right)[-1]
    by_feature = sorted((right, left), key=disposition_merge_key)
    by_replay = sorted((right, left), key=ReplayEngine._record_sort_key)
    assert [row.payload_json for row in by_feature] == [
        row.payload_json for row in by_replay
    ]
    assert [disposition_merge_key(row)[-1] for row in by_feature] == sorted(
        disposition_merge_key(row)[-1] for row in (left, right)
    )
    again = sorted((left, right), key=disposition_merge_key)
    assert [row.payload_json for row in again] == [
        row.payload_json for row in by_feature
    ]
    sequenced = left.model_copy(update={"sequence_number": left.sequence_number + 1})
    sourced = left.model_copy(update={"source": "synthetic-other"})
    revised = left.model_copy(update={"revision": left.revision + 1})
    assert disposition_merge_key(left)[:7] == disposition_merge_key(sequenced)[:7]
    assert disposition_merge_key(left)[7] != disposition_merge_key(sequenced)[7]
    assert disposition_merge_key(left)[:4] == disposition_merge_key(sourced)[:4]
    assert disposition_merge_key(left)[4] != disposition_merge_key(sourced)[4]
    assert disposition_merge_key(left)[:9] == disposition_merge_key(revised)[:9]
    assert disposition_merge_key(left)[9] != disposition_merge_key(revised)[9]
    for other in (sequenced, sourced, revised):
        feature_sorted = sorted((other, left), key=disposition_merge_key)
        replay_sorted = sorted((other, left), key=ReplayEngine._record_sort_key)
        assert [disposition_merge_key(row) for row in feature_sorted] == [
            ReplayEngine._record_sort_key(row) for row in replay_sorted
        ]


@P2_FEATURES_02
def test_recomputed_checkpoint_sha_still_fails_hmac() -> None:
    records = (storage_record(1),)
    runs = (run_records(records).state.dispositions,)
    cfg = config()
    batch = admit(runs, bodies_for(records), as_of_utc=END, config=cfg)
    revs = ("calendar:cboe-us-options:r1",)
    sealed = seal_checkpoint(batch, cfg, revs, KEY)
    tampered_batch = sealed.batch.model_copy(
        update={"as_of_utc": sealed.batch.as_of_utc + 1}
    )
    draft = FeatureCheckpoint.model_construct(
        schema_version=sealed.schema_version,
        batch=tampered_batch,
        config_sha256=sealed.config_sha256,
        registry_revisions=sealed.registry_revisions,
        checkpoint_sha256="0" * 64,
        authentication=sealed.authentication,
    )
    payload = draft.model_dump(
        mode="json",
        exclude={"checkpoint_sha256", "authentication"},
    )
    recomputed = hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()
    forged = FeatureCheckpoint(
        schema_version=sealed.schema_version,
        batch=tampered_batch,
        config_sha256=sealed.config_sha256,
        registry_revisions=sealed.registry_revisions,
        checkpoint_sha256=recomputed,
        authentication=sealed.authentication,
    )
    with pytest.raises(FeatureIntegrityError, match="authentication"):
        open_checkpoint(forged, cfg, revs, KEY)


@P2_FEATURES_02
def test_checkpoint_schema_1_0_0_is_unsupported() -> None:
    records = (storage_record(1),)
    runs = (run_records(records).state.dispositions,)
    cfg = config()
    batch = admit(runs, bodies_for(records), as_of_utc=END, config=cfg)
    revs = ("calendar:cboe-us-options:r1",)
    sealed = seal_checkpoint(batch, cfg, revs, KEY)
    assert sealed.schema_version == "1.1.0"
    assert sealed.batch.logs[0].schema_version == "1.1.0"
    legacy = sealed.model_dump(mode="json")
    legacy["schema_version"] = "1.0.0"
    for log in legacy["batch"]["logs"]:
        log["schema_version"] = "1.0.0"
        log.pop("superseded_body_sha256", None)
        log.pop("highest_revisions", None)
    with pytest.raises(ValidationError, match="unsupported checkpoint version"):
        FeatureCheckpoint.model_validate(legacy)
    constructed = FeatureCheckpoint.model_construct(
        schema_version="1.0.0",
        batch=sealed.batch,
        config_sha256=sealed.config_sha256,
        registry_revisions=sealed.registry_revisions,
        checkpoint_sha256=sealed.checkpoint_sha256,
        authentication=sealed.authentication,
    )
    with pytest.raises(FeatureIntegrityError, match="unsupported checkpoint version"):
        open_checkpoint(constructed, cfg, revs, KEY)


# Touch MarketEvent so the import stays available for disposition payloads.
_EVENT_TYPE = MarketEvent.model_fields["event_type"]

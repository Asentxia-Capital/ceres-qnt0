"""Downstream bridge tests with already-GREEN SYNTHETIC committed fixtures.

These prove the bridge binding, not Moomoo quality or live readiness.
"""

import hashlib
import time
from decimal import Decimal
from threading import Event

import pytest
from p2_features_fixtures import (
    make_bar_body,
    make_index_level_body,
    make_storage_record,
)
from test_moomoo_history import _ny_ns, _synthetic_entitlements, _synthetic_policy
from test_spxw_publisher import _sentinel_factory, _timestamp_contract

from ceres_bridge import BridgeStore
from ceres_contracts import DuckDBHistoryReader, ParquetSegmentStorage, StorageLayout
from ceres_contracts.storage_contracts import value_body_digest
from ceres_features.config import FeatureEngineConfig
from ceres_features.watermark import admit
from ceres_registry import load_registry
from ceres_replay import ReplayCheckpointAuthenticator, ReplayEngine
from ceres_replay.models import canonical_payload_bytes

NOW = _ny_ns(2026, 12, 23, 10, 0)
END = _ny_ns(2026, 12, 23, 9, 35)


@pytest.fixture
def bridge(tmp_path):
    clock = [NOW + 10]
    source = "synthetic-live"
    ents = _synthetic_entitlements(NOW)
    policy = _synthetic_policy(NOW)
    root = tmp_path / "synthetic"
    reader = DuckDBHistoryReader(StorageLayout(root))
    registry = load_registry()
    store = BridgeStore(
        entitlements=ents,
        purpose_policy=policy,
        clock=lambda: clock[0],
        storage_probe_interval_ns=1000000,
        max_storage_probe_age_ns=5000000000,
    )
    store.set_registry(registry)
    engine = ReplayEngine(
        registry=registry,
        code_version="a" * 40,
        checkpoint_authenticator=ReplayCheckpointAuthenticator(
            hashlib.sha256(b"synthetic-bridge-only").digest()
        ),
    )

    def record(kind, event, seq):
        record_id = (
            f"bar:synthetic-{event}" if kind == "bar" else f"event:synthetic-{event}"
        )
        rec = make_storage_record(
            source=source,
            record_type=kind,
            record_id=record_id,
            event_time_utc=event,
            available_time_utc=event + 10,
            sequence_number=seq,
            entitlement_policy="entitlement:synthetic-live",
        )
        body = (
            make_bar_body(
                bar_id=record_id,
                start_time_utc=event - 300000000000,
                end_time_utc=event,
                available_time_utc=event + 10,
                source=source,
                sequence_number=seq,
            ).model_copy(update={"received_time_utc": rec.received_time_utc})
            if kind == "bar"
            else make_index_level_body(record_id=record_id, level=str(5000 + seq))
        )
        raw = canonical_payload_bytes(body.model_dump(mode="json")).decode()
        return rec.model_copy(
            update={"value_body_json": raw, "value_body_sha256": value_body_digest(raw)}
        )

    bar = record("bar", END, 1)
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment((bar,), ents, clock[0])

    def observation(rec):
        contract = _timestamp_contract(source, rec.record_type).model_copy(
            update={
                "reviewed_at_utc": NOW - 86400000000000,
                "expires_at_utc": NOW + 86400000000000,
            }
        )
        run = engine.run_storage(
            reader,
            layer="silver",
            source=source,
            record_type=rec.record_type,
            available_from_utc=rec.available_time_utc,
            available_to_utc=clock[0],
            entitlement=ents,
            as_of_utc=clock[0],
            timestamp_contract=contract,
            sentinel_request_factory=_sentinel_factory,
            replay_id=f"replay:synthetic-{rec.record_type}-{rec.sequence_number}",
            event_time_gap_limit_ns=86400000000000,
        )
        batch = admit(
            (run,),
            bodies=None,
            as_of_utc=clock[0],
            config=FeatureEngineConfig(
                max_retained_observations_per_stream=128, reseed_after_observations=2
            ),
        )
        values = tuple(obs for log in batch.logs for obs in log.observations)
        assert len(values) == 1
        return values[0]

    bar_obs = observation(bar)

    def arguments(event=NOW, seq=1):
        quote = record("index-level", event, seq)
        with ParquetSegmentStorage(root) as storage:
            storage.write_segment((quote,), ents, clock[0])
        return dict(
            spot=observation(quote),
            spot_record=quote,
            committed_bars=(bar_obs,),
            bar_records=(bar,),
            reader=reader,
            evidence_cutoff_utc=clock[0],
        )

    return store, clock, root, reader, arguments


def test_synthetic_verified_spot_drives_frame_clock_without_retimestamping_bars(bridge):
    store, clock, _, _, arguments = bridge
    args = arguments()
    store.publish_verified_spx_stream(**args)
    assert store.frame().source_time_utc == NOW and store.frame().spx_price == Decimal(
        "5001"
    )
    assert store.spx_bars_v2().bars[0].end_time_utc == str(END)
    clock[0] += 20000000000
    assert store.frame() is None
    store.publish_verified_spx_stream(**arguments(clock[0] - 10, 2))
    assert (
        store.frame().spx_price == Decimal("5002")
        and store.frame().source_time_utc == clock[0] - 10
    )


@pytest.mark.parametrize("mutation", ["price", "source", "future", "unverified", "red"])
def test_forged_or_inadmissible_spot_refuses(bridge, mutation):
    store, clock, _, _, arguments = bridge
    args = arguments()
    spot = args["spot"]
    if mutation == "price":
        args["spot"] = spot.model_copy(
            update={"body": spot.body.model_copy(update={"level": Decimal("9999")})}
        )
    elif mutation == "source":
        args["spot"] = spot.model_copy(
            update={"stream": spot.stream.model_copy(update={"source": "moomoo"})}
        )
    elif mutation == "future":
        args["evidence_cutoff_utc"] = clock[0] + 1
    elif mutation == "unverified":
        args["spot"] = spot.model_copy(
            update={"body_provenance": "caller-supplied-unverified"}
        )
    else:
        store.set_sentinel("RED")
    with pytest.raises((ValueError, PermissionError)):
        store.publish_verified_spx_stream(**args)
    assert store.frame() is None


def test_actual_storage_corruption_revokes_synthetic_spot_proof(bridge):
    store, clock, root, _, arguments = bridge
    store.publish_verified_spx_stream(**arguments())
    assert store.frame() is not None
    path = next((root / "silver").rglob("*.parquet"))
    path.write_bytes(b"synthetic corrupted data")
    clock[0] += 2000000
    until = time.monotonic() + 3
    while time.monotonic() < until and store.frame() is not None:
        time.sleep(0.01)
    assert store.frame() is None


def test_red_invalidation_preempts_storage_verification(bridge, monkeypatch):
    store, _, _, reader, arguments = bridge
    args = arguments()
    original = reader.verify_committed_records

    def invalidate(*a, **kw):
        store.set_sentinel("RED")
        return original(*a, **kw)

    monkeypatch.setattr(reader, "verify_committed_records", invalidate)
    with pytest.raises(ValueError):
        store.publish_verified_spx_stream(**args)
    assert store.frame() is None and store._snapshot.sentinel == "RED"


def test_slow_background_storage_cannot_block_sentinel_purge(bridge, monkeypatch):
    store, clock, _, reader, arguments = bridge
    store.publish_verified_spx_stream(**arguments())
    blocked = Event()
    release = Event()
    original = reader.verify_committed_records

    def stall(*a, **kw):
        blocked.set()
        release.wait(3)
        return original(*a, **kw)

    monkeypatch.setattr(reader, "verify_committed_records", stall)
    clock[0] += 2000000
    started = time.monotonic()
    store.probe_active_plan_storage(blocking=False)
    assert time.monotonic() - started < 0.2 and blocked.wait(1)
    store.set_sentinel("RED")
    assert store.frame() is None
    release.set()


def test_background_spot_proof_failure_notifies_connected_view_while_green(bridge):
    store, clock, root, _, arguments = bridge
    store.publish_verified_spx_stream(**arguments())
    revision = store.revision
    next((root / "silver").rglob("*.parquet")).write_bytes(b"synthetic corruption")
    clock[0] += 2000000
    until = time.monotonic() + 3
    while time.monotonic() < until and store.revision == revision:
        store.probe_active_plan_storage(blocking=False)
        time.sleep(0.01)
    assert store.revision > revision and store._snapshot.sentinel == "GREEN"
    assert store.frame() is None
    snapshot = store.view_snapshot_v2().snapshot
    assert snapshot.spx_state.status == "refused"
    assert snapshot.spx_state.reason == "provenance-unverified"
    assert snapshot.evidence.sources == ("synthetic-live",)

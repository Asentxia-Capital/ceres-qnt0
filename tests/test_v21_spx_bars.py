"""Tests for provider-independent committed historical SPX bars (GET /v2/spx/bars)."""

from __future__ import annotations

import importlib.util
import sys
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from threading import Event
from types import ModuleType

import pytest
from fastapi.testclient import TestClient

from ceres_bridge import SpxBarsResponseV2, create_app
from ceres_contracts import DuckDBHistoryReader, ParquetSegmentStorage, StorageLayout
from ceres_features.models import FeatureIntegrityError

_SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts" / "demo_v2_cockpit.py"


def _load_demo_module() -> ModuleType:
    if "demo_v2_cockpit" in sys.modules:
        return sys.modules["demo_v2_cockpit"]
    spec = importlib.util.spec_from_file_location("demo_v2_cockpit", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["demo_v2_cockpit"] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop("demo_v2_cockpit", None)
        raise
    return module


def _auth_client(demo: object) -> tuple[TestClient, dict[str, str]]:
    client = TestClient(demo.app, base_url=demo.origin)  # type: ignore[attr-defined]
    headers = {
        "X-Ceres-Session": demo.session.session_token,  # type: ignore[attr-defined]
        "Origin": demo.origin,  # type: ignore[attr-defined]
    }
    return client, headers


def test_v2_spx_bars_requires_auth_and_serves_committed_storage_bars() -> None:
    mod = _load_demo_module()
    demo = mod.OfflineCockpitDemo(port=8791)
    try:
        demo.publish_initial_batch()
        client, headers = _auth_client(demo)

        # Unauthenticated request fails closed with 403 no-store.
        unauth = client.get("/v2/spx/bars")
        assert unauth.status_code == 403
        assert unauth.headers.get("cache-control") == "no-store"

        # Authenticated request returns exact-string committed-storage OHLCV bars.
        resp = client.get("/v2/spx/bars", headers=headers)
        assert resp.status_code == 200
        assert resp.headers.get("cache-control") == "no-store"
        parsed = SpxBarsResponseV2.model_validate(resp.json())
        assert parsed.status == "ok"
        assert parsed.authorization.status == "authorized"
        assert parsed.provenance.status == "committed-storage"
        assert len(parsed.bars) >= 15
        assert parsed.bar_duration_ns == "300000000000"
        raw_bars = resp.json()["bars"]
        assert all(
            isinstance(b["open"], str)
            and isinstance(b["start_time_utc"], str)
            and isinstance(b["volume"], str)
            for b in raw_bars
        )
        assert parsed.epoch == demo.store.epoch
        assert parsed.market_generation == "1"
        assert [b.start_time_utc for b in parsed.bars] == sorted(
            b.start_time_utc for b in parsed.bars
        )
    finally:
        demo.close()


@pytest.mark.parametrize(
    "changes",
    [
        {"analysis_permitted": False},
        {"sentinel_status": "RED"},
        {"sentinel_status": "AMBER"},
        {"sentinel_status": "UNKNOWN"},
        {"ingest_gap": True},
        {"certainty_multiplier": Decimal("0")},
        {"revision": 77},
        {"sequence_number": 999},
        {"event_time_utc": 0},
        {"available_time_utc": 0},
        {"correlation_id": "corr:unbound"},
    ],
)
def test_generic_publication_refuses_inadmissible_committed_bars(changes) -> None:
    demo = _load_demo_module().OfflineCockpitDemo(port=8798)
    try:
        demo.publish_initial_batch()
        snap = demo.store._snapshot
        assert snap.frame is not None and snap.plan is not None
        assert snap.bars is not None
        observations = snap.plan.payload.bars
        rejected = (
            observations[0].model_copy(update=changes),
            *observations[1:],
        )
        with pytest.raises(
            FeatureIntegrityError, match="not admissible|does not match"
        ):
            demo.store.publish_frame(
                snap.frame.payload,
                sources=snap.frame.sources,
                committed_bars=rejected,
                bar_records=snap.bars.records,
                reader=snap.bars.reader,
                evidence_cutoff_utc=snap.bars.evidence_cutoff_utc,
            )
        assert demo.store._snapshot is snap
        assert demo.store.spx_bars_v2().status == "ok"
    finally:
        demo.close()


def test_v2_spx_bars_unconfigured_session_fails_closed() -> None:
    app = create_app(environment={})
    client = TestClient(app, base_url="http://127.0.0.1:8765")
    resp = client.get("/v2/spx/bars")
    assert resp.status_code == 403
    assert resp.headers.get("cache-control") == "no-store"


@pytest.mark.parametrize("identity", ["foreign", "registered", "normalized"])
def test_persisted_bar_requires_registered_identity_or_normalized_alias(
    tmp_path, identity
):
    mod = _load_demo_module()
    demo = mod.OfflineCockpitDemo(port=8799)
    try:
        demo.publish_initial_batch()
        snap = demo.store._snapshot
        original = snap.plan.payload.bars[0]
        registered = snap.registry.select_instrument("SPX", demo.clock.value).document
        instrument = {
            "foreign": "instrument:spy",
            "registered": registered.instrument_id,
            "normalized": f"instrument:{registered.canonical_symbol.lower()}",
        }[identity]
        body = original.body.model_copy(
            update={
                "bar_id": "bar:identity-test",
                "instrument_id": instrument,
                "sequence_number": 777,
            }
        )
        record = mod._make_record(
            body,
            "bar",
            "SPX",
            original.stream.source,
            original.entitlement_policy,
            body.event_time_utc,
            777,
            original.correlation_id,
            available_time_utc=body.available_time_utc,
        )
        observation = original.model_copy(
            update={"record_id": body.bar_id, "sequence_number": 777, "body": body}
        )
        root = tmp_path / "identity-record"
        with ParquetSegmentStorage(root) as storage:
            storage.write_segment((record,), demo.ents, demo.clock.value)
        reader = DuckDBHistoryReader(StorageLayout(root))
        assert (
            reader.verify_committed_records(
                (record,), as_of_utc=demo.clock.value, verify_record_payloads=True
            )
            is None
        )

        def publish():
            demo.store.publish_frame(
                snap.frame.payload,
                sources=snap.frame.sources,
                committed_bars=(observation,),
                bar_records=(record,),
                reader=reader,
                evidence_cutoff_utc=demo.clock.value,
            )

        if identity == "foreign":
            with pytest.raises(FeatureIntegrityError, match="instrument identity"):
                publish()
            assert demo.store._snapshot is snap
        else:
            publish()
            assert demo.store.spx_bars_v2().status == "ok"
    finally:
        demo.close()


def test_sentinel_preempts_bar_verification_and_fences_late_publication(monkeypatch):
    demo = _load_demo_module().OfflineCockpitDemo(port=8800)
    entered, release = Event(), Event()
    try:
        demo.publish_initial_batch()
        snap = demo.store._snapshot
        reader = snap.bars.reader
        original_verify = type(reader).verify_committed_records

        def stalled(*args, **kwargs):
            result = original_verify(*args, **kwargs)
            entered.set()
            assert release.wait(timeout=5)
            return result

        monkeypatch.setattr(type(reader), "verify_committed_records", stalled)

        def publish():
            demo.store.publish_frame(
                snap.frame.payload,
                sources=snap.frame.sources,
                committed_bars=snap.plan.payload.bars,
                bar_records=snap.bars.records,
                reader=reader,
                evidence_cutoff_utc=snap.bars.evidence_cutoff_utc,
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            future = pool.submit(publish)
            try:
                assert entered.wait(timeout=2)
                pool.submit(demo.store.set_sentinel, "RED").result(timeout=1)
                assert demo.store._snapshot.sentinel == "RED"
            finally:
                release.set()
            with pytest.raises(FeatureIntegrityError, match="superseded"):
                future.result(timeout=2)
        assert demo.store.spx_bars_v2().bars == ()
    finally:
        release.set()
        demo.close()


def test_v2_spx_bars_withholds_on_sentinel_red_and_storage_corruption() -> None:
    mod = _load_demo_module()
    demo = mod.OfflineCockpitDemo(port=8792)
    try:
        demo.publish_initial_batch()
        client, headers = _auth_client(demo)

        # Sentinel RED withholds bars cleanly.
        demo.trigger_invalidation("sentinel")
        red = SpxBarsResponseV2.model_validate(
            client.get("/v2/spx/bars", headers=headers).json()
        )
        assert red.status == "refused"
        assert red.reason == "sentinel-not-green"
        assert red.bars == ()

        # Restore GREEN and publish batch 2, then corrupt storage.
        demo.restore_and_publish_recovery("sentinel")
        ok = SpxBarsResponseV2.model_validate(
            client.get("/v2/spx/bars", headers=headers).json()
        )
        assert ok.status == "ok"
        assert len(ok.bars) >= 15

        demo.trigger_invalidation("storage")
        bad = SpxBarsResponseV2.model_validate(
            client.get("/v2/spx/bars", headers=headers).json()
        )
        assert bad.status == "refused"
        assert bad.reason in {"provenance-unverified", "generation-mismatch"}
        assert bad.bars == ()
    finally:
        demo.close()


def test_v2_spx_bars_withholds_on_generation_mismatch_and_revoked_rights() -> None:
    mod = _load_demo_module()
    demo = mod.OfflineCockpitDemo(port=8793)
    try:
        demo.publish_initial_batch()
        client, headers = _auth_client(demo)

        # Unbundled frame update advances market_generation without committed bars.
        snap = demo.store._snapshot
        assert snap.frame is not None
        demo.store.publish_frame(snap.frame.payload, sources=snap.frame.sources)
        unavail = SpxBarsResponseV2.model_validate(
            client.get("/v2/spx/bars", headers=headers).json()
        )
        assert unavail.status == "unavailable"
        assert unavail.reason == "feed-unavailable"
        assert unavail.bars == ()

        # Re-publish valid bundle, then revoke purpose policy.
        demo.publish_coherent_update()
        ok = SpxBarsResponseV2.model_validate(
            client.get("/v2/spx/bars", headers=headers).json()
        )
        assert ok.status == "ok"

        demo.store.set_purpose_policy(None)
        denied = SpxBarsResponseV2.model_validate(
            client.get("/v2/spx/bars", headers=headers).json()
        )
        assert denied.status == "refused"
        assert denied.reason == "purpose-unauthorized"
        assert denied.authorization.status == "unauthorized"
        assert denied.bars == ()
    finally:
        demo.close()


def test_publish_frame_rejects_unverified_caller_supplied_bars() -> None:
    mod = _load_demo_module()
    demo = mod.OfflineCockpitDemo(port=8794)
    try:
        demo.publish_initial_batch()
        snap = demo.store._snapshot
        assert snap.frame is not None and snap.plan is not None
        evidence = snap.plan.payload
        count = len(evidence.bars)
        unverified = tuple(
            obs.model_copy(update={"body_provenance": "caller-supplied-unverified"})
            for obs in evidence.bars
        )
        with pytest.raises(FeatureIntegrityError):
            demo.store.publish_frame(
                snap.frame.payload,
                sources=snap.frame.sources,
                committed_bars=unverified,
                bar_records=evidence.records[-count:],
            )
    finally:
        demo.close()


@pytest.mark.parametrize(
    "defect",
    [
        "no-reader",
        "conflicting-body",
        "invalid-storage",
        "wrong-symbol",
        "duplicate",
        "future-cutoff",
    ],
)
def test_publish_frame_requires_bound_verified_spx_records(
    defect: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    demo = _load_demo_module().OfflineCockpitDemo(port=8795)
    try:
        demo.publish_initial_batch()
        snap = demo.store._snapshot
        assert (
            snap.frame is not None and snap.plan is not None and snap.bars is not None
        )
        evidence = snap.plan.payload
        observations = evidence.bars
        records = evidence.records[-len(observations) :]
        reader = snap.bars.reader
        if defect == "future-cutoff":
            demo.clock.value -= 1
        elif defect == "duplicate":
            observations = (*observations, observations[-1])
            records = (*records, records[-1])
        elif defect == "no-reader":
            reader = None
        elif defect == "conflicting-body":
            body = observations[0].body.model_copy(update={"volume": "999999"})
            observations = (
                observations[0].model_copy(update={"body": body}),
                *observations[1:],
            )
        elif defect == "wrong-symbol":
            records = (
                records[0].model_copy(update={"canonical_symbol": "SPY"}),
                *records[1:],
            )
        else:
            assert reader is not None
            monkeypatch.setattr(
                type(reader),
                "verify_committed_records",
                lambda *args, **kwargs: "provenance-unverified",
            )
        with pytest.raises((ValueError, FeatureIntegrityError)):
            demo.store.publish_frame(
                snap.frame.payload,
                sources=snap.frame.sources,
                committed_bars=observations,
                bar_records=records,
                reader=reader,
                evidence_cutoff_utc=snap.bars.evidence_cutoff_utc,
            )
        assert demo.store._snapshot is snap
    finally:
        demo.close()


@pytest.mark.parametrize("change", ["clock", "rights", "sentinel"])
def test_bars_rechecks_release_gates_after_storage_verification(
    change: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    demo = _load_demo_module().OfflineCockpitDemo(port=8796)
    try:
        demo.publish_initial_batch()
        reader = demo.store._snapshot.bars.reader
        original = type(reader).verify_committed_records

        def verify(*args: object, **kwargs: object) -> str | None:
            result = original(*args, **kwargs)
            if change == "clock":
                demo.clock.value += 120_000_000_000
            elif change == "rights":
                demo.store.set_purpose_policy(None)
            else:
                demo.store.set_sentinel("RED")
            return result

        monkeypatch.setattr(type(reader), "verify_committed_records", verify)
        response = demo.store.spx_bars_v2()
        assert response.status != "ok"
        assert response.bars == ()
    finally:
        demo.close()


def test_bars_checks_corrections_at_read_time_not_original_admission_cutoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    demo = _load_demo_module().OfflineCockpitDemo(port=8797)
    try:
        demo.publish_initial_batch()
        reader = demo.store._snapshot.bars.reader
        cutoff = demo.clock.value
        demo.clock.value += 1

        def verify(*args: object, **kwargs: object) -> str | None:
            # A superseding revision became visible after original publication.
            return "evidence-superseded" if kwargs["as_of_utc"] > cutoff else None

        monkeypatch.setattr(type(reader), "verify_committed_records", verify)
        response = demo.store.spx_bars_v2()
        assert response.reason == "evidence-superseded"
        assert response.bars == ()
    finally:
        demo.close()

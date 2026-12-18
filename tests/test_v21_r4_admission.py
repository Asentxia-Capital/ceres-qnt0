"""V2.1 Task 1 (P1-R4): Committed StorageRecord value bodies and causal admission."""

from __future__ import annotations

import datetime as dt
import hashlib
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from p2_features_fixtures import (
    BASE_NS,
    checkpoint_test_engine,
    entitlement_registry,
    make_authenticator,
    make_bar_body,
    make_config,
    make_disposition,
    make_index_level_body,
    make_open_interest_body,
    make_option_quote_body,
    make_quote_body,
    make_rate_body,
    make_replay_result,
    make_storage_record,
    make_stream_key,
    sentinel_factory,
    synthetic_authorization,
    timestamp_contract,
)

from ceres_contracts import (
    DuckDBHistoryReader,
    ParquetSegmentStorage,
    StorageRecord,
)
from ceres_contracts.storage_contracts import value_body_digest
from ceres_features.models import (
    FeatureIntegrityError,
    ObservationBody,
)
from ceres_features.watermark import (
    FeatureCheckpoint,
    admit,
    admit_next,
    open_checkpoint,
    require_committed_provenance,
    resolve_committed_body,
    seal_checkpoint,
)
from ceres_registry.timeutil import local_to_utc_ns
from ceres_replay.engine import (
    canonical_model_bytes,
)
from ceres_replay.models import ReplayEventDisposition

P2_FEATURES_02 = pytest.mark.__getattr__("P2-FEATURES-02")
P2_FEATURES_05 = pytest.mark.__getattr__("P2-FEATURES-05")
FIXTURE_DIR = Path(__file__).parent / "fixtures"


def _committed_json(body: ObservationBody) -> tuple[str, str]:
    raw = canonical_model_bytes(body).decode("utf-8")
    return raw, value_body_digest(raw)


def _record_with_committed_body(
    body: ObservationBody,
    *,
    record_type: str,
    record_id: str = "event:1",
    revision: int = 0,
    canonical_symbol: str = "SPX",
    source: str = "synthetic-provider",
    event_time_utc: int = BASE_NS,
    available_time_utc: int = BASE_NS + 100,
    sequence_number: int = 1,
    entitlement_policy: str = "entitlement:synthetic-options",
) -> StorageRecord:
    base = make_storage_record(
        source=source,
        record_type=record_type,
        record_id=record_id,
        revision=revision,
        canonical_symbol=canonical_symbol,
        event_time_utc=event_time_utc,
        available_time_utc=available_time_utc,
        sequence_number=sequence_number,
        entitlement_policy=entitlement_policy,
    )
    raw, digest = _committed_json(body)
    return base.model_copy(
        update={
            "value_body_json": raw,
            "value_body_sha256": digest,
        }
    )


@P2_FEATURES_02
def test_resolve_committed_body_all_supported_record_types() -> None:
    cases: list[tuple[str, ObservationBody]] = [
        ("quote", make_quote_body(record_id="event:q1", canonical_symbol="SPX")),
        (
            "bar",
            make_bar_body(
                sequence_number=1,
                end_time_utc=BASE_NS,
                available_time_utc=BASE_NS + 100,
            ),
        ),
        (
            "index-level",
            make_index_level_body(record_id="event:i1", canonical_symbol="SPX"),
        ),
        (
            "option-quote",
            make_option_quote_body(record_id="event:o1", canonical_symbol="SPXW"),
        ),
        (
            "open-interest",
            make_open_interest_body(record_id="event:oi1", canonical_symbol="SPXW"),
        ),
        ("rate", make_rate_body(record_id="event:r1", canonical_symbol="USD")),
    ]
    for record_type, body in cases:
        symbol = getattr(body, "canonical_symbol", "SPX")
        record_id = getattr(body, "record_id", getattr(body, "bar_id", "bar:1"))
        record = _record_with_committed_body(
            body,
            record_type=record_type,
            record_id=record_id,
            canonical_symbol=symbol,
        )
        resolved = resolve_committed_body(record)
        assert resolved is not None
        assert resolved.body == body
        assert resolved.provenance == "committed-storage"


@P2_FEATURES_02
def test_admit_uses_committed_body_without_caller_map() -> None:
    cfg = make_config()
    body = make_quote_body(record_id="event:1", canonical_symbol="SPX", bid="5001.25")
    rec = _record_with_committed_body(body, record_type="quote", record_id="event:1")
    run = make_replay_result([make_disposition(rec)])

    batch_empty_map = admit([run], {}, as_of_utc=BASE_NS + 500, config=cfg)
    batch_omitted = admit([run], as_of_utc=BASE_NS + 500, config=cfg)

    assert canonical_model_bytes(batch_empty_map) == canonical_model_bytes(
        batch_omitted
    )
    obs = batch_empty_map.logs[0].observations[0]
    assert obs.body == body
    assert obs.body_provenance == "committed-storage"


@P2_FEATURES_02
def test_conflicting_caller_body_fails_closed() -> None:
    cfg = make_config()
    committed = make_quote_body(
        record_id="event:1", canonical_symbol="SPX", bid="5000.00", ask="5000.50"
    )
    conflicting = make_quote_body(
        record_id="event:1", canonical_symbol="SPX", bid="5009.00", ask="5009.50"
    )
    rec = _record_with_committed_body(
        committed, record_type="quote", record_id="event:1"
    )
    key = (rec.source, rec.record_type, rec.record_id, rec.revision)
    run = make_replay_result([make_disposition(rec)])

    with pytest.raises(FeatureIntegrityError, match="conflict"):
        resolve_committed_body(rec, conflicting)

    with pytest.raises(FeatureIntegrityError, match="conflict"):
        admit([run], {key: conflicting}, as_of_utc=BASE_NS + 500, config=cfg)

    # Identical caller body succeeds and retains committed-storage provenance
    batch = admit([run], {key: committed}, as_of_utc=BASE_NS + 500, config=cfg)
    assert batch.logs[0].observations[0].body_provenance == "committed-storage"


@P2_FEATURES_02
def test_corrupt_committed_body_never_falls_back_to_caller_body() -> None:
    cfg = make_config()
    valid_body = make_quote_body(record_id="event:1", canonical_symbol="SPX")
    rec = _record_with_committed_body(
        valid_body, record_type="quote", record_id="event:1"
    )
    key = (rec.source, rec.record_type, rec.record_id, rec.revision)

    # 1. Tampered digest (bypassing Pydantic constructor via model_construct)
    bad_digest_rec = StorageRecord.model_construct(
        **{**rec.model_dump(), "value_body_sha256": "0" * 64}
    )
    with pytest.raises(FeatureIntegrityError, match="checksum|digest"):
        resolve_committed_body(bad_digest_rec, valid_body)
    valid_disp = make_disposition(rec)
    tampered_disp = ReplayEventDisposition.model_construct(
        **{**valid_disp.__dict__, "storage_record": bad_digest_rec}
    )
    with pytest.raises(FeatureIntegrityError, match="checksum|digest"):
        admit(
            [[tampered_disp]],
            {key: valid_body},
            as_of_utc=BASE_NS + 500,
            config=cfg,
        )

    # 2. Corrupt UTF-8 JSON bytes (float on wire)
    float_json = '{"bid":5000.5}'
    bad_json_rec = StorageRecord.model_construct(
        **{
            **rec.model_dump(),
            "value_body_json": float_json,
            "value_body_sha256": hashlib.sha256(float_json.encode("utf-8")).hexdigest(),
        }
    )
    with pytest.raises(FeatureIntegrityError):
        resolve_committed_body(bad_json_rec, valid_body)

    # 3. Missing paired checksum
    orphan_body_rec = StorageRecord.model_construct(
        **{**rec.model_dump(), "value_body_sha256": None}
    )
    with pytest.raises(FeatureIntegrityError):
        resolve_committed_body(orphan_body_rec, valid_body)

    # 4. Valid JSON + valid digest, but invalid schema for ObservationBody
    wrong_schema_json = '{"unexpected":"payload"}'
    wrong_schema_rec = rec.model_copy(
        update={
            "value_body_json": wrong_schema_json,
            "value_body_sha256": value_body_digest(wrong_schema_json),
        }
    )
    with pytest.raises(FeatureIntegrityError):
        resolve_committed_body(wrong_schema_rec, valid_body)


@P2_FEATURES_02
def test_envelope_consistency_validation_for_committed_bodies() -> None:
    # Mismatched record_id
    bad_id = make_quote_body(record_id="event:other", canonical_symbol="SPX")
    rec_bad_id = _record_with_committed_body(
        bad_id, record_type="quote", record_id="event:1"
    )
    with pytest.raises(FeatureIntegrityError, match="record_id"):
        resolve_committed_body(rec_bad_id)

    # Mismatched revision
    bad_rev = make_quote_body(record_id="event:1", revision=2, canonical_symbol="SPX")
    rec_bad_rev = _record_with_committed_body(
        bad_rev, record_type="quote", record_id="event:1", revision=0
    )
    with pytest.raises(FeatureIntegrityError, match="revision"):
        resolve_committed_body(rec_bad_rev)

    # Mismatched canonical_symbol
    bad_sym = make_quote_body(record_id="event:1", canonical_symbol="QQQ")
    rec_bad_sym = _record_with_committed_body(
        bad_sym, record_type="quote", record_id="event:1", canonical_symbol="SPX"
    )
    with pytest.raises(FeatureIntegrityError, match="canonical_symbol"):
        resolve_committed_body(rec_bad_sym)

    # Mismatched Bar source / sequence / event_time / available_time
    for bad_bar in (
        make_bar_body(
            source="other-provider",
            sequence_number=1,
            end_time_utc=BASE_NS,
            available_time_utc=BASE_NS + 100,
        ),
        make_bar_body(
            sequence_number=99,
            end_time_utc=BASE_NS,
            available_time_utc=BASE_NS + 100,
        ),
        make_bar_body(
            sequence_number=1,
            end_time_utc=BASE_NS - 1,
            available_time_utc=BASE_NS + 100,
        ),
        make_bar_body(
            sequence_number=1,
            end_time_utc=BASE_NS,
            available_time_utc=BASE_NS + 101,
        ),
    ):
        rec_bar = _record_with_committed_body(
            bad_bar,
            record_type="bar",
            record_id="bar:1",
            event_time_utc=BASE_NS,
            available_time_utc=BASE_NS + 100,
            sequence_number=1,
        )
        with pytest.raises(FeatureIntegrityError):
            resolve_committed_body(rec_bar)

    # Committed body on unsupported trade record type fails closed
    trade_body_json = '{"price":"5000.00"}'
    trade_rec = make_storage_record(
        record_type="trade",
        record_id="event:t1",
        event_type="trade",
    ).model_copy(
        update={
            "value_body_json": trade_body_json,
            "value_body_sha256": value_body_digest(trade_body_json),
        }
    )
    with pytest.raises(FeatureIntegrityError):
        resolve_committed_body(trade_rec)


@P2_FEATURES_02
def test_legacy_bodyless_backward_compatibility_and_unverified_provenance() -> None:
    cfg = make_config()
    stream = make_stream_key(canonical_symbol="SPX", record_type="quote")
    rec = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:legacy_1",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    body = make_quote_body(record_id="event:legacy_1", canonical_symbol="SPX")
    key = (rec.source, rec.record_type, rec.record_id, rec.revision)
    run = make_replay_result([make_disposition(rec)])

    batch = admit([run], {key: body}, as_of_utc=BASE_NS + 500, config=cfg)
    obs = batch.logs[0].observations[0]
    assert obs.body == body
    assert obs.body_provenance == "caller-supplied-unverified"

    # Bodyless with no caller map still records BODY_MISSING
    missing_batch = admit([run], {}, as_of_utc=BASE_NS + 500, config=cfg)
    assert len(missing_batch.logs[0].observations) == 0
    assert "BODY_MISSING" in missing_batch.watermark.streams[0].degraded_reasons


@P2_FEATURES_05
def test_checkpoint_resume_parity_and_tamper_rejection_with_committed_bodies() -> None:
    cfg = make_config(max_retained_observations_per_stream=10)
    auth = make_authenticator()
    b1 = make_quote_body(record_id="event:1", canonical_symbol="SPX", bid="5000.00")
    b2 = make_quote_body(record_id="event:2", canonical_symbol="SPX", bid="5002.00")
    b1_corr = make_quote_body(
        record_id="event:1", revision=1, canonical_symbol="SPX", bid="5000.50"
    )
    r1 = _record_with_committed_body(
        b1,
        record_type="quote",
        record_id="event:1",
        revision=0,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    r2 = _record_with_committed_body(
        b2,
        record_type="quote",
        record_id="event:2",
        revision=0,
        available_time_utc=BASE_NS + 200,
        sequence_number=2,
    )
    r1_corr = _record_with_committed_body(
        b1_corr,
        record_type="quote",
        record_id="event:1",
        revision=1,
        available_time_utc=BASE_NS + 300,
        sequence_number=3,
    )
    disps = [
        make_disposition(r1),
        make_disposition(r2),
        make_disposition(r1_corr, classifications=("accepted", "correction")),
    ]
    run = make_replay_result(disps)

    cold = admit([run], {}, as_of_utc=BASE_NS + 500, config=cfg)

    part1 = admit([run], {}, as_of_utc=BASE_NS + 150, config=cfg)
    ckpt = seal_checkpoint(part1, cfg, ("registry:v1",), auth)
    restored = open_checkpoint(ckpt, cfg, ("registry:v1",), auth)
    resumed = admit_next(restored, [run], {}, as_of_utc=BASE_NS + 500, config=cfg)

    assert canonical_model_bytes(cold) == canonical_model_bytes(resumed)
    assert resumed.logs[0].observations[0].revision == 1
    assert resumed.logs[0].observations[0].body == b1_corr
    assert resumed.logs[0].observations[0].body_provenance == "committed-storage"
    assert resumed.logs[0].log_revision == 1

    # On resume, tampering with skipped r1's committed body fails closed
    b1_tampered = make_quote_body(
        record_id="event:1", canonical_symbol="SPX", bid="9999.00"
    )
    r1_tampered = _record_with_committed_body(
        b1_tampered,
        record_type="quote",
        record_id="event:1",
        revision=0,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    tampered_run = make_replay_result([make_disposition(r1_tampered), disps[1]])
    with pytest.raises(FeatureIntegrityError, match="body mismatch"):
        admit_next(restored, [tampered_run], {}, as_of_utc=BASE_NS + 500, config=cfg)


@P2_FEATURES_05
def test_causal_cutoff_excludes_future_committed_bodies() -> None:
    cfg = make_config()
    b1 = make_quote_body(record_id="event:1", canonical_symbol="SPX", bid="5000.00")
    b_future = make_quote_body(
        record_id="event:2", canonical_symbol="SPX", bid="5100.00"
    )
    r1 = _record_with_committed_body(
        b1,
        record_type="quote",
        record_id="event:1",
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    r_future = _record_with_committed_body(
        b_future,
        record_type="quote",
        record_id="event:2",
        available_time_utc=BASE_NS + 1_000,
        sequence_number=2,
    )
    without_future = admit(
        [make_replay_result([make_disposition(r1)])],
        {},
        as_of_utc=BASE_NS + 500,
        config=cfg,
    )
    with_future = admit(
        [make_replay_result([make_disposition(r1), make_disposition(r_future)])],
        {},
        as_of_utc=BASE_NS + 500,
        config=cfg,
    )
    assert canonical_model_bytes(without_future) == canonical_model_bytes(with_future)
    assert len(with_future.logs[0].observations) == 1
    assert with_future.watermark.source_watermarks["synthetic-provider"] == (
        BASE_NS + 100
    )


@P2_FEATURES_05
def test_end_to_end_committed_storage_replay_feature_admission_parity(
    tmp_path: Path,
) -> None:
    event_time = local_to_utc_ns(
        dt.date(2026, 6, 16),
        "10:00",
        ZoneInfo("America/New_York"),
    )
    entitlement = entitlement_registry()
    contract = timestamp_contract().model_copy(update={"record_type": "quote"})
    bodies = [
        make_quote_body(
            record_id=f"event:{idx}",
            canonical_symbol="SPX",
            bid=f"{5000 + idx}.00",
            ask=f"{5000 + idx}.50",
        )
        for idx in range(1, 5)
    ]
    records = tuple(
        _record_with_committed_body(
            body,
            record_type="quote",
            record_id=f"event:{idx}",
            canonical_symbol="SPX",
            event_time_utc=event_time + idx * 10,
            available_time_utc=event_time + idx * 10 + 3,
            sequence_number=idx,
            entitlement_policy="entitlement:synthetic-options",
        )
        for idx, body in enumerate(bodies, start=1)
    )
    as_of = records[-1].available_time_utc + 100

    with ParquetSegmentStorage(tmp_path / "storage") as storage:
        storage.write_segment(records, entitlement, as_of)

    engine = checkpoint_test_engine()
    reader = DuckDBHistoryReader(storage.layout)
    storage_replay = engine.run_storage(
        reader,
        layer="silver",
        source="synthetic-provider",
        record_type="quote",
        available_from_utc=records[0].available_time_utc,
        available_to_utc=records[-1].available_time_utc,
        entitlement=entitlement,
        as_of_utc=as_of,
        timestamp_contract=contract,
        sentinel_request_factory=sentinel_factory,
        event_time_gap_limit_ns=60_000_000_000,
        replay_id="replay:r4-storage",
    )
    direct_replay = engine.run(
        records,
        replay_id="replay:r4-storage",
        source="synthetic-provider",
        record_type="quote",
        as_of_utc=as_of,
        entitlement=entitlement,
        timestamp_contract=contract,
        sentinel_request_factory=sentinel_factory,
        authorization=synthetic_authorization().model_copy(
            update={"record_type": "quote"}
        ),
        event_time_gap_limit_ns=60_000_000_000,
        segment_manifest_sha256=reader.manifest_fingerprint(
            "silver",
            "synthetic-provider",
            available_from_utc=records[0].available_time_utc,
            available_to_utc=records[-1].available_time_utc,
        ),
    )

    cfg = make_config(max_retained_observations_per_stream=10)
    batch_from_storage = admit([storage_replay], {}, as_of_utc=as_of, config=cfg)
    batch_from_direct = admit([direct_replay], {}, as_of_utc=as_of, config=cfg)

    assert canonical_model_bytes(batch_from_storage) == canonical_model_bytes(
        batch_from_direct
    )
    admitted = batch_from_storage.logs[0].observations
    assert len(admitted) == 4
    assert [o.body for o in admitted] == bodies
    assert all(o.body_provenance == "committed-storage" for o in admitted)
    assert all(
        o.entitlement_policy == "entitlement:synthetic-options" for o in admitted
    )


@P2_FEATURES_05
def test_resume_rejects_corrupt_skipped_committed_body_and_late_committed_body() -> (
    None
):
    cfg = make_config(max_retained_observations_per_stream=10)
    b1 = make_quote_body(record_id="event:1", canonical_symbol="SPX", bid="5000.00")
    r1_committed = _record_with_committed_body(
        b1,
        record_type="quote",
        record_id="event:1",
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    valid_disp = make_disposition(r1_committed)
    part1 = admit([[valid_disp]], {}, as_of_utc=BASE_NS + 150, config=cfg)

    # Corrupt committed body on skipped record during resume fails closed
    # even when a valid caller body is provided.
    bad_digest_rec = StorageRecord.model_construct(
        **{**r1_committed.model_dump(), "value_body_sha256": "0" * 64}
    )
    tampered_disp = ReplayEventDisposition.model_construct(
        **{**valid_disp.__dict__, "storage_record": bad_digest_rec}
    )
    key = (
        r1_committed.source,
        r1_committed.record_type,
        r1_committed.record_id,
        r1_committed.revision,
    )
    with pytest.raises(FeatureIntegrityError, match="checksum|digest"):
        admit_next(
            part1,
            [[tampered_disp]],
            {key: b1},
            as_of_utc=BASE_NS + 300,
            config=cfg,
        )

    # Previously missing bodyless record reappearing with a committed body
    # on resume fails closed.
    r1_bodyless = make_storage_record(
        record_type="quote",
        record_id="event:1",
        canonical_symbol="SPX",
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    missing_part1 = admit(
        [[make_disposition(r1_bodyless)]],
        {},
        as_of_utc=BASE_NS + 150,
        config=cfg,
    )
    assert "BODY_MISSING" in missing_part1.watermark.streams[0].degraded_reasons
    with pytest.raises(FeatureIntegrityError, match="missing_body_keys"):
        admit_next(
            missing_part1,
            [[valid_disp]],
            {},
            as_of_utc=BASE_NS + 300,
            config=cfg,
        )


# Genuine FeatureCheckpoint JSON generated on unmodified main
# (ee487373e010f749b76ff2ad127748ae580f387d)
# using make_storage_record(record_id="event:ee48737_1"), make_quote_body(...),
# make_config(max_retained_observations_per_stream=10), and make_authenticator().
GENUINE_EE48737_CHECKPOINT_JSON = (
    '{"schema_version":"1.1.0","batch":{"schema_version":"1.0.0",'
    '"as_of_utc":1700000000000000150,"logs":[{"schema_version":"1.1.0",'
    '"stream":{"schema_version":"1.0.0","source":"synthetic-provider",'
    '"canonical_symbol":"SPX","record_type":"quote"},"observations":[{'
    '"schema_version":"1.0.0","stream":{"schema_version":"1.0.0",'
    '"source":"synthetic-provider","canonical_symbol":"SPX",'
    '"record_type":"quote"},"slot":0,"record_id":"event:ee48737_1",'
    '"revision":0,"sequence_number":1,"event_time_utc":1700000000000000000,'
    '"available_time_utc":1700000000000000100,"correlation_id":"corr:1",'
    '"entitlement_policy":"entitlement:public",'
    '"snapshot_id":"snapshot:event_ee48737_1","classifications":["accepted"],'
    '"certainty_multiplier":"1.0","analysis_permitted":true,'
    '"sentinel_status":"GREEN","ingest_gap":false,"body":{'
    '"schema_version":"1.0.0","record_id":"event:ee48737_1","revision":0,'
    '"canonical_symbol":"SPX","bid":"5000.00","ask":"5000.50",'
    '"bid_size":"10","ask_size":"15"}}],"superseded":[],"log_revision":0,'
    '"next_slot":1,"dropped_count":0,"dropped_correction_count":0,'
    '"dropped_unadmitted_correction_count":0,"missing_body_keys":[],'
    '"superseded_body_sha256":[],"highest_revisions":[],'
    '"correction_reasons":[],"last_available_time_utc":1700000000000000100,'
    '"last_sequence_number":1}],"watermark":{"schema_version":"1.0.0",'
    '"as_of_utc":1700000000000000150,"source_watermarks":{'
    '"synthetic-provider":1700000000000000100},"streams":[{'
    '"schema_version":"1.0.0","stream":{"schema_version":"1.0.0",'
    '"source":"synthetic-provider","canonical_symbol":"SPX",'
    '"record_type":"quote"},"last_available_time_utc":1700000000000000100,'
    '"last_sequence_number":1,"observation_count":1,"log_revision":0,'
    '"degraded_reasons":[],"missing_body_count":0,'
    '"dropped_correction_count":0,'
    '"dropped_unadmitted_correction_count":0}]},"ignored_counts":{}},'
    '"config_sha256":'
    '"43b5f6a572645ad5acc992107c4e0de0966a930e194b4adc46ccc022c5ebf17f",'
    '"registry_revisions":["registry:v1"],'
    '"checkpoint_sha256":'
    '"66381166019e1b062af4bea6bd1a105b3dd5d52d0ab8c76c4b8aa0e272a1741e",'
    '"authentication":'
    '"fbc0ca21239338235799c20f025a6ddb9dc3db205e949640446748c6da8c4369"}'
)


@P2_FEATURES_05
def test_genuine_ee48737_checkpoint_loads_verifies_and_resumes() -> None:
    cfg = make_config(max_retained_observations_per_stream=10)
    auth = make_authenticator()

    ckpt = FeatureCheckpoint.model_validate_json(GENUINE_EE48737_CHECKPOINT_JSON)
    restored = open_checkpoint(ckpt, cfg, ("registry:v1",), auth)

    assert len(restored.logs) == 1
    prior_obs = restored.logs[0].observations[0]
    assert prior_obs.record_id == "event:ee48737_1"
    assert prior_obs.body_provenance == "caller-supplied-unverified"

    # Resume with a new committed observation after the historical cutoff
    b2 = make_quote_body(record_id="event:committed_2", canonical_symbol="SPX")
    r2 = _record_with_committed_body(
        b2,
        record_type="quote",
        record_id="event:committed_2",
        available_time_utc=BASE_NS + 200,
        sequence_number=2,
    )
    resumed = admit_next(
        restored,
        [[make_disposition(r2)]],
        {},
        as_of_utc=BASE_NS + 300,
        config=cfg,
    )
    obs = resumed.logs[0].observations
    assert len(obs) == 2
    assert obs[0].body_provenance == "caller-supplied-unverified"
    assert obs[1].body_provenance == "committed-storage"


@P2_FEATURES_05
def test_committed_storage_checkpoint_survives_json_restart_and_resume() -> None:
    cfg = make_config(max_retained_observations_per_stream=10)
    auth = make_authenticator()
    b1 = make_quote_body(record_id="event:1", canonical_symbol="SPX", bid="5000.00")
    b2 = make_quote_body(record_id="event:2", canonical_symbol="SPX", bid="5001.00")
    r1 = _record_with_committed_body(
        b1,
        record_type="quote",
        record_id="event:1",
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    r2 = _record_with_committed_body(
        b2,
        record_type="quote",
        record_id="event:2",
        available_time_utc=BASE_NS + 200,
        sequence_number=2,
    )

    part1 = admit([[make_disposition(r1)]], {}, as_of_utc=BASE_NS + 150, config=cfg)
    raw_checkpoint = seal_checkpoint(
        part1, cfg, ("registry:v1",), auth
    ).model_dump_json()
    assert '"body_provenance":"committed-storage"' in raw_checkpoint

    # Simulate process restart from persisted JSON bytes
    reloaded_ckpt = FeatureCheckpoint.model_validate_json(raw_checkpoint)
    restored = open_checkpoint(reloaded_ckpt, cfg, ("registry:v1",), auth)
    assert restored.logs[0].observations[0].body_provenance == "committed-storage"

    resumed = admit_next(
        restored,
        [[make_disposition(r1), make_disposition(r2)]],
        {},
        as_of_utc=BASE_NS + 300,
        config=cfg,
    )
    assert [o.body_provenance for o in resumed.logs[0].observations] == [
        "committed-storage",
        "committed-storage",
    ]


@P2_FEATURES_02
def test_committed_bar_requires_bar_id_equal_record_id_while_legacy_preserved() -> None:
    cfg = make_config()
    bar = make_bar_body(
        bar_id="bar:1",
        sequence_number=1,
        end_time_utc=BASE_NS,
        available_time_utc=BASE_NS + 100,
    )

    # Committed bar with mismatched record_id (including suffix-like "event:bar_1")
    # must fail closed — no inferred suffix mapping.
    bad_committed_bar_rec = _record_with_committed_body(
        bar,
        record_type="bar",
        record_id="event:bar_1",
        event_time_utc=BASE_NS,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    with pytest.raises(FeatureIntegrityError, match="bar_id"):
        resolve_committed_body(bad_committed_bar_rec)
    with pytest.raises(FeatureIntegrityError, match="bar_id"):
        admit(
            [[make_disposition(bad_committed_bar_rec)]],
            {},
            as_of_utc=BASE_NS + 500,
            config=cfg,
        )

    # Committed bar with exact bar_id == record_id succeeds
    good_committed_bar_rec = _record_with_committed_body(
        bar,
        record_type="bar",
        record_id="bar:1",
        event_time_utc=BASE_NS,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    good_batch = admit(
        [[make_disposition(good_committed_bar_rec)]],
        {},
        as_of_utc=BASE_NS + 500,
        config=cfg,
    )
    assert good_batch.logs[0].observations[0].body == bar
    assert good_batch.logs[0].observations[0].body_provenance == "committed-storage"

    # Legacy bodyless caller-supplied bar preserves backward compatibility
    legacy_bar_rec = make_storage_record(
        record_type="bar",
        record_id="event:bar_1",
        canonical_symbol="SPX",
        event_time_utc=BASE_NS,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    key = (
        legacy_bar_rec.source,
        legacy_bar_rec.record_type,
        legacy_bar_rec.record_id,
        legacy_bar_rec.revision,
    )
    legacy_batch = admit(
        [[make_disposition(legacy_bar_rec)]],
        {key: bar},
        as_of_utc=BASE_NS + 500,
        config=cfg,
    )
    assert (
        legacy_batch.logs[0].observations[0].body_provenance
        == "caller-supplied-unverified"
    )


@P2_FEATURES_02
def test_provenance_enforcement_and_no_silent_elevation() -> None:
    cfg = make_config()
    b1 = make_quote_body(record_id="event:1", canonical_symbol="SPX", bid="5000.00")
    r1_committed = _record_with_committed_body(
        b1,
        record_type="quote",
        record_id="event:1",
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    r1_legacy = make_storage_record(
        record_type="quote",
        record_id="event:1",
        canonical_symbol="SPX",
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    key = (r1_legacy.source, r1_legacy.record_type, r1_legacy.record_id, 0)

    committed_batch = admit(
        [[make_disposition(r1_committed)]], {}, as_of_utc=BASE_NS + 150, config=cfg
    )
    legacy_batch = admit(
        [[make_disposition(r1_legacy)]],
        {key: b1},
        as_of_utc=BASE_NS + 150,
        config=cfg,
    )

    # Downstream guard allows committed-storage and rejects caller-supplied-unverified
    verified = require_committed_provenance(committed_batch.logs[0].observations)
    assert len(verified) == 1
    with pytest.raises(FeatureIntegrityError, match="unverified provenance"):
        require_committed_provenance(legacy_batch.logs[0].observations)

    # Resume rejects silent provenance mismatch on skipped live slot
    with pytest.raises(FeatureIntegrityError, match="provenance mismatch"):
        admit_next(
            legacy_batch,
            [[make_disposition(r1_committed)]],
            {},
            as_of_utc=BASE_NS + 300,
            config=cfg,
        )

    # Unverified caller-supplied correction cannot overwrite a
    # committed-storage observation.
    b1_corr = make_quote_body(
        record_id="event:1", revision=1, canonical_symbol="SPX", bid="5005.00"
    )
    r1_corr_legacy = make_storage_record(
        record_type="quote",
        record_id="event:1",
        revision=1,
        canonical_symbol="SPX",
        available_time_utc=BASE_NS + 200,
        sequence_number=2,
    )
    corr_key = (
        r1_corr_legacy.source,
        r1_corr_legacy.record_type,
        r1_corr_legacy.record_id,
        1,
    )
    with pytest.raises(FeatureIntegrityError, match="cannot replace committed-storage"):
        admit_next(
            committed_batch,
            [
                [
                    make_disposition(
                        r1_corr_legacy, classifications=("accepted", "correction")
                    )
                ]
            ],
            {corr_key: b1_corr},
            as_of_utc=BASE_NS + 300,
            config=cfg,
        )

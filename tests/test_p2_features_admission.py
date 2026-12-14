"""Admission, watermark, correction, and checkpoint tests for ceres_features."""

from __future__ import annotations

from decimal import Decimal

import pytest
from p2_features_fixtures import (
    BASE_NS,
    make_bar_body,
    make_config,
    make_disposition,
    make_quote_body,
    make_replay_result,
    make_storage_record,
    make_stream_key,
)

from ceres_features.models import (
    FeatureIntegrityError,
)
from ceres_features.watermark import (
    admit,
    admit_next,
    open_checkpoint,
    seal_checkpoint,
)
from ceres_replay.engine import ReplayCheckpointAuthenticator

P2_FEATURES_05 = pytest.mark.__getattr__("P2-FEATURES-05")
P2_FEATURES_06 = pytest.mark.__getattr__("P2-FEATURES-06")
P2_FEATURES_07 = pytest.mark.__getattr__("P2-FEATURES-07")
P2_FEATURES_08 = pytest.mark.__getattr__("P2-FEATURES-08")
P2_FEATURES_09 = pytest.mark.__getattr__("P2-FEATURES-09")
P2_FEATURES_10 = pytest.mark.__getattr__("P2-FEATURES-10")
P2_FEATURES_11 = pytest.mark.__getattr__("P2-FEATURES-11")
P2_FEATURES_12 = pytest.mark.__getattr__("P2-FEATURES-12")


@P2_FEATURES_05
def test_admission_merge_key_ordering_and_time_filtering() -> None:
    stream = make_stream_key(canonical_symbol="SPX", record_type="quote")
    cfg = make_config(max_retained_observations_per_stream=10)

    # Two records in reverse arrival order
    rec2 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:2",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 200,
        sequence_number=2,
    )
    rec1 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:1",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    # A future record exceeding as_of_utc
    rec_future = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:future",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 10_000,
        sequence_number=3,
    )

    disp2 = make_disposition(rec2)
    disp1 = make_disposition(rec1)
    disp_future = make_disposition(rec_future)

    run = make_replay_result([disp2, disp1, disp_future])
    body1 = make_quote_body(record_id="event:1", canonical_symbol="SPX")
    body2 = make_quote_body(record_id="event:2", canonical_symbol="SPX")
    body_future = make_quote_body(record_id="event:future", canonical_symbol="SPX")

    bodies = {
        (stream.source, stream.record_type, "event:1", 0): body1,
        (stream.source, stream.record_type, "event:2", 0): body2,
        (stream.source, stream.record_type, "event:future", 0): body_future,
    }

    batch = admit([run], bodies, as_of_utc=BASE_NS + 500, config=cfg)
    assert len(batch.logs) == 1
    log = batch.logs[0]
    assert len(log.observations) == 2
    # Admitted in merge key order: event:1 first, then event:2
    assert log.observations[0].record_id == "event:1"
    assert log.observations[0].slot == 0
    assert log.observations[1].record_id == "event:2"
    assert log.observations[1].slot == 1


@P2_FEATURES_05
def test_admission_classification_filtering() -> None:
    stream = make_stream_key(canonical_symbol="SPX", record_type="quote")
    cfg = make_config()

    rec_accepted = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:accepted",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    rec_rejected = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:rejected",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 200,
        sequence_number=2,
    )

    disp_accepted = make_disposition(rec_accepted, classifications=("accepted",))
    disp_rejected = make_disposition(
        rec_rejected, classifications=("duplicate", "out-of-order")
    )

    run = make_replay_result([disp_accepted, disp_rejected])
    body_acc = make_quote_body(record_id="event:accepted", canonical_symbol="SPX")
    bodies = {(stream.source, stream.record_type, "event:accepted", 0): body_acc}

    batch = admit([run], bodies, as_of_utc=BASE_NS + 500, config=cfg)
    assert len(batch.logs) == 1
    assert len(batch.logs[0].observations) == 1
    assert batch.logs[0].observations[0].record_id == "event:accepted"
    assert batch.ignored_counts["duplicate"] == 1
    assert batch.ignored_counts["out-of-order"] == 1


@P2_FEATURES_06
def test_missing_observation_body_and_degraded_reason() -> None:
    stream = make_stream_key(canonical_symbol="SPX", record_type="quote")
    cfg = make_config(max_retained_observations_per_stream=5)

    rec = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:missing_body",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    disp = make_disposition(rec)
    run = make_replay_result([disp])

    # No body provided in bodies mapping
    batch = admit([run], {}, as_of_utc=BASE_NS + 500, config=cfg)
    assert len(batch.logs) == 1
    log = batch.logs[0]
    # Log created at first accepted record, but 0 observations admitted
    assert len(log.observations) == 0
    assert len(log.missing_body_keys) == 1
    assert log.missing_body_keys[0][0] == (
        stream.source,
        stream.record_type,
        "event:missing_body",
        0,
    )
    assert log.missing_body_keys[0][1] == 0  # precedes_slot == 0

    # Watermark reflects degraded reason
    assert "BODY_MISSING" in batch.watermark.streams[0].degraded_reasons
    assert batch.watermark.streams[0].missing_body_count == 1
    assert batch.watermark.streams[0].last_available_time_utc is None


@P2_FEATURES_06
def test_body_integrity_mismatch_raises_error() -> None:
    stream = make_stream_key(canonical_symbol="SPX", record_type="quote")
    cfg = make_config()

    rec = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:1",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    disp = make_disposition(rec)
    run = make_replay_result([disp])

    # Body has mismatched symbol
    bad_body = make_quote_body(record_id="event:1", canonical_symbol="AAPL")
    bodies = {(stream.source, stream.record_type, "event:1", 0): bad_body}

    with pytest.raises(FeatureIntegrityError, match="canonical_symbol"):
        admit([run], bodies, as_of_utc=BASE_NS + 500, config=cfg)


@P2_FEATURES_06
def test_log_retention_evicts_oldest_slots_and_missing_keys() -> None:
    stream = make_stream_key(canonical_symbol="SPX", record_type="quote")
    cfg = make_config(max_retained_observations_per_stream=2)

    # 3 records: event:1, event:2, event:3
    disps = []
    bodies = {}
    for i in (1, 2, 3):
        r_id = f"event:{i}"
        rec = make_storage_record(
            source=stream.source,
            record_type=stream.record_type,
            record_id=r_id,
            canonical_symbol=stream.canonical_symbol,
            available_time_utc=BASE_NS + (i * 100),
            sequence_number=i,
        )
        disps.append(make_disposition(rec))
        bodies[(stream.source, stream.record_type, r_id, 0)] = make_quote_body(
            record_id=r_id, canonical_symbol="SPX"
        )

    run = make_replay_result(disps)
    batch = admit([run], bodies, as_of_utc=BASE_NS + 1000, config=cfg)

    log = batch.logs[0]
    # Retained slots must be at most 2
    assert len(log.observations) == 2
    assert log.dropped_count == 1
    # Slot 0 was dropped; slots 1 and 2 remain
    assert [o.slot for o in log.observations] == [1, 2]
    assert [o.record_id for o in log.observations] == ["event:2", "event:3"]


@P2_FEATURES_07
def test_in_slot_late_correction_and_superseding() -> None:
    stream = make_stream_key(canonical_symbol="SPX", record_type="quote")
    cfg = make_config(max_retained_observations_per_stream=5)

    rec_orig = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:quote_target",
        revision=0,
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    disp_orig = make_disposition(rec_orig)

    # Later correction with same record_id, revision 1
    rec_corr = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:quote_target",
        revision=1,
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 200,
        sequence_number=2,
    )
    disp_corr = make_disposition(rec_corr, classifications=("accepted", "correction"))

    body_orig = make_quote_body(
        record_id="event:quote_target", revision=0, bid="5000.00"
    )
    body_corr = make_quote_body(
        record_id="event:quote_target", revision=1, bid="5001.00"
    )

    bodies = {
        (stream.source, stream.record_type, "event:quote_target", 0): body_orig,
        (stream.source, stream.record_type, "event:quote_target", 1): body_corr,
    }

    run = make_replay_result([disp_orig, disp_corr])
    batch = admit([run], bodies, as_of_utc=BASE_NS + 500, config=cfg)

    log = batch.logs[0]
    # Retains 1 slot (slot 0)
    assert len(log.observations) == 1
    obs = log.observations[0]
    assert obs.slot == 0
    assert obs.revision == 1
    assert obs.body.bid == Decimal("5001.00")
    # Superseded tracked
    assert log.superseded == (
        (stream.source, stream.record_type, "event:quote_target", 0),
    )
    assert log.log_revision == 1


@P2_FEATURES_07
def test_bar_late_correction_interval_preservation() -> None:
    stream = make_stream_key(canonical_symbol="SPX", record_type="bar")
    cfg = make_config(max_retained_observations_per_stream=5)

    rec_orig = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:bar_1",
        revision=0,
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    disp_orig = make_disposition(rec_orig)

    rec_corr = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:bar_1",
        revision=1,
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 200,
        sequence_number=2,
    )
    disp_corr = make_disposition(rec_corr, classifications=("accepted", "correction"))

    bar_orig = make_bar_body(sequence_number=1, available_time_utc=BASE_NS + 100)
    # Corrected bar with same interval
    bar_corr = make_bar_body(
        sequence_number=2, available_time_utc=BASE_NS + 200, close="5010.00"
    )

    bodies = {
        (stream.source, stream.record_type, "event:bar_1", 0): bar_orig,
        (stream.source, stream.record_type, "event:bar_1", 1): bar_corr,
    }
    run = make_replay_result([disp_orig, disp_corr])
    batch = admit([run], bodies, as_of_utc=BASE_NS + 500, config=cfg)
    assert batch.logs[0].observations[0].body.close.value == Decimal("5010.00")

    # Mismatched interval on correction raises error
    bar_corr_bad = make_bar_body(
        sequence_number=2,
        available_time_utc=BASE_NS + 200,
        start_time_utc=BASE_NS - 2_000_000_000,
    )
    bodies_bad = {
        (stream.source, stream.record_type, "event:bar_1", 0): bar_orig,
        (stream.source, stream.record_type, "event:bar_1", 1): bar_corr_bad,
    }
    with pytest.raises(FeatureIntegrityError, match="interval"):
        admit([run], bodies_bad, as_of_utc=BASE_NS + 500, config=cfg)


@P2_FEATURES_08
def test_correction_reasons_and_reseed_recovery() -> None:
    stream = make_stream_key(canonical_symbol="SPX", record_type="quote")
    # max 2 retained slots, reseed after 2 observations
    cfg = make_config(
        max_retained_observations_per_stream=2, reseed_after_observations=2
    )

    # 1. Admit event:1, event:2 -> evicts event:1 from retention
    rec1 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:1",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    rec2 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:2",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 200,
        sequence_number=2,
    )
    rec3 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:3",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 300,
        sequence_number=3,
    )
    # Correction for evicted event:1
    rec_corr_evicted = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:1",
        revision=1,
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 400,
        sequence_number=4,
    )
    # Record for missing body target
    rec_miss = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:miss",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 500,
        sequence_number=5,
    )
    # Correction for unadmitted target
    rec_corr_miss = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:miss",
        revision=1,
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 600,
        sequence_number=6,
    )

    disps = [
        make_disposition(rec1),
        make_disposition(rec2),
        make_disposition(rec3),
        make_disposition(rec_corr_evicted, classifications=("accepted", "correction")),
        make_disposition(rec_miss),
        make_disposition(rec_corr_miss, classifications=("accepted", "correction")),
    ]
    bodies = {
        (stream.source, stream.record_type, "event:1", 0): make_quote_body(
            record_id="event:1"
        ),
        (stream.source, stream.record_type, "event:2", 0): make_quote_body(
            record_id="event:2"
        ),
        (stream.source, stream.record_type, "event:3", 0): make_quote_body(
            record_id="event:3"
        ),
        (stream.source, stream.record_type, "event:1", 1): make_quote_body(
            record_id="event:1", revision=1
        ),
        # event:miss body omitted!
        (stream.source, stream.record_type, "event:miss", 1): make_quote_body(
            record_id="event:miss", revision=1
        ),
    }

    run = make_replay_result(disps)
    batch = admit([run], bodies, as_of_utc=BASE_NS + 1000, config=cfg)
    log = batch.logs[0]

    assert log.dropped_correction_count == 1
    assert log.dropped_unadmitted_correction_count == 1
    reasons = dict(log.correction_reasons)
    assert reasons["CORRECTION_BEYOND_RETENTION"] == 2
    assert reasons["CORRECTION_TARGET_NEVER_ADMITTED"] == 2

    # Now admit 2 normal observations; counters decrement and clear
    rec7 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:7",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 1100,
        sequence_number=7,
    )
    rec8 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:8",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 1200,
        sequence_number=8,
    )
    disp7 = make_disposition(rec7)
    disp8 = make_disposition(rec8)
    run2 = make_replay_result([disp7, disp8])
    bodies2 = {
        **bodies,
        (stream.source, stream.record_type, "event:7", 0): make_quote_body(
            record_id="event:7"
        ),
        (stream.source, stream.record_type, "event:8", 0): make_quote_body(
            record_id="event:8"
        ),
    }

    batch_cleared = admit_next(
        batch, [run2], bodies2, as_of_utc=BASE_NS + 2000, config=cfg
    )
    log_cleared = batch_cleared.logs[0]
    # After 2 observations, reseed counters reached 0 and cleared
    assert log_cleared.correction_reasons == ()
    assert (
        "CORRECTION_BEYOND_RETENTION"
        not in batch_cleared.watermark.streams[0].degraded_reasons
    )
    assert (
        "CORRECTION_TARGET_NEVER_ADMITTED"
        not in batch_cleared.watermark.streams[0].degraded_reasons
    )


@P2_FEATURES_09
def test_incremental_admission_parity_admit_vs_admit_next() -> None:
    stream = make_stream_key(canonical_symbol="SPX", record_type="quote")
    cfg = make_config(max_retained_observations_per_stream=10)

    # 4 observations across 2 batches
    rec1 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:1",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    rec2 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:2",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 200,
        sequence_number=2,
    )
    rec3 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:3",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 300,
        sequence_number=3,
    )
    rec4 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:4",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 400,
        sequence_number=4,
    )

    disps_all = [
        make_disposition(rec1),
        make_disposition(rec2),
        make_disposition(rec3),
        make_disposition(rec4),
    ]
    bodies = {
        (stream.source, stream.record_type, f"event:{i}", 0): make_quote_body(
            record_id=f"event:{i}"
        )
        for i in range(1, 5)
    }

    run_all = make_replay_result(disps_all)

    # Single-pass admit up to BASE_NS + 400
    batch_direct = admit([run_all], bodies, as_of_utc=BASE_NS + 400, config=cfg)

    # Two-pass admit_next
    batch_part1 = admit([run_all], bodies, as_of_utc=BASE_NS + 250, config=cfg)
    batch_part2 = admit_next(
        batch_part1, [run_all], bodies, as_of_utc=BASE_NS + 400, config=cfg
    )

    # Parity check
    assert len(batch_direct.logs) == len(batch_part2.logs)
    direct_log = batch_direct.logs[0]
    next_log = batch_part2.logs[0]

    assert [o.record_id for o in direct_log.observations] == [
        o.record_id for o in next_log.observations
    ]
    assert [o.slot for o in direct_log.observations] == [
        o.slot for o in next_log.observations
    ]
    assert direct_log.log_revision == next_log.log_revision
    assert (
        batch_direct.watermark.source_watermarks
        == batch_part2.watermark.source_watermarks
    )
    assert (
        batch_direct.watermark.streams[0].last_available_time_utc
        == batch_part2.watermark.streams[0].last_available_time_utc
    )


@P2_FEATURES_10
def test_ingest_gap_propagation_and_correction_immutability() -> None:
    stream = make_stream_key(canonical_symbol="SPX", record_type="quote")
    cfg = make_config(max_retained_observations_per_stream=5)

    # Record 1 has sequence-gap
    rec1 = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:gap_target",
        revision=0,
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    disp1 = make_disposition(rec1, classifications=("accepted", "sequence-gap"))

    # Correction arrives without gap label
    rec_corr = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:gap_target",
        revision=1,
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 200,
        sequence_number=2,
    )
    disp_corr = make_disposition(rec_corr, classifications=("accepted", "correction"))

    body1 = make_quote_body(record_id="event:gap_target", revision=0)
    body_corr = make_quote_body(record_id="event:gap_target", revision=1)
    bodies = {
        (stream.source, stream.record_type, "event:gap_target", 0): body1,
        (stream.source, stream.record_type, "event:gap_target", 1): body_corr,
    }

    run = make_replay_result([disp1, disp_corr])
    batch = admit([run], bodies, as_of_utc=BASE_NS + 500, config=cfg)

    obs = batch.logs[0].observations[0]
    # Correction written in slot 0 preserves original ingest_gap=True!
    assert obs.ingest_gap is True
    assert "INGEST_GAP" in batch.watermark.streams[0].degraded_reasons


@P2_FEATURES_11
def test_feature_watermark_calculation_multistream() -> None:
    stream1 = make_stream_key(canonical_symbol="AAPL", record_type="quote")
    stream2 = make_stream_key(canonical_symbol="SPX", record_type="quote")
    cfg = make_config(max_retained_observations_per_stream=5)

    rec1 = make_storage_record(
        source=stream1.source,
        record_type=stream1.record_type,
        record_id="event:aapl_1",
        canonical_symbol=stream1.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    rec2 = make_storage_record(
        source=stream2.source,
        record_type=stream2.record_type,
        record_id="event:spx_1",
        canonical_symbol=stream2.canonical_symbol,
        available_time_utc=BASE_NS + 300,
        sequence_number=2,
    )
    disp1 = make_disposition(rec1)
    disp2 = make_disposition(rec2)
    run = make_replay_result([disp1, disp2])

    body1 = make_quote_body(record_id="event:aapl_1", canonical_symbol="AAPL")
    body2 = make_quote_body(record_id="event:spx_1", canonical_symbol="SPX")
    bodies = {
        (stream1.source, stream1.record_type, "event:aapl_1", 0): body1,
        (stream2.source, stream2.record_type, "event:spx_1", 0): body2,
    }

    batch = admit([run], bodies, as_of_utc=BASE_NS + 500, config=cfg)
    assert batch.watermark.source_watermarks["synthetic-provider"] == BASE_NS + 300
    assert len(batch.watermark.streams) == 2
    assert batch.watermark.streams[0].stream.canonical_symbol == "AAPL"
    assert batch.watermark.streams[1].stream.canonical_symbol == "SPX"


@P2_FEATURES_12
def test_authenticated_feature_checkpoint_roundtrip() -> None:
    stream = make_stream_key(canonical_symbol="SPX", record_type="quote")
    cfg = make_config(max_retained_observations_per_stream=5)

    rec = make_storage_record(
        source=stream.source,
        record_type=stream.record_type,
        record_id="event:1",
        canonical_symbol=stream.canonical_symbol,
        available_time_utc=BASE_NS + 100,
        sequence_number=1,
    )
    disp = make_disposition(rec)
    run = make_replay_result([disp])
    body = make_quote_body(record_id="event:1", canonical_symbol="SPX")
    bodies = {(stream.source, stream.record_type, "event:1", 0): body}

    batch = admit([run], bodies, as_of_utc=BASE_NS + 500, config=cfg)

    auth = ReplayCheckpointAuthenticator(b"k" * 32)
    registry_revs = ("registry:rev1",)

    checkpoint = seal_checkpoint(batch, cfg, registry_revs, auth)
    assert checkpoint.schema_version == "1.0.0"
    assert len(checkpoint.checkpoint_sha256) == 64

    # Verification passes
    opened = open_checkpoint(checkpoint, cfg, registry_revs, auth)
    assert opened.as_of_utc == batch.as_of_utc
    assert len(opened.logs) == len(batch.logs)

    # Tampered authentication raises error
    corrupt_auth = checkpoint.model_copy(update={"authentication": "bad_sig"})
    with pytest.raises(FeatureIntegrityError, match="authenticat"):
        open_checkpoint(corrupt_auth, cfg, registry_revs, auth)

    # Tampered checkpoint_sha256 raises error
    corrupt_hash = checkpoint.model_copy(update={"checkpoint_sha256": "0" * 64})
    with pytest.raises(FeatureIntegrityError, match="sha256"):
        open_checkpoint(corrupt_hash, cfg, registry_revs, auth)

    # Mismatched registry revision raises error
    with pytest.raises(FeatureIntegrityError, match="registry"):
        open_checkpoint(checkpoint, cfg, ("registry:other",), auth)

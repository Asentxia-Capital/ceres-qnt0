"""Offline source reconciliation uses synthetic values and test rights only."""

import datetime as dt
from dataclasses import replace

import pytest
from test_moomoo_history import _make_bar_row, _ny_ns
from test_spx_live_canonical import NOW, policy, tick
from test_spx_live_canonical import runtime as runtime

from ceres_feed_moomoo.history import decode_spx_kline_bar
from ceres_feed_moomoo.models import FeedError
from ceres_feed_moomoo.source_quality import SamplingReview, SpxSourceQuality
from ceres_feed_moomoo.streaming import StreamBatch


def review(now=NOW):
    return SamplingReview(
        schema_version="1.0.0",
        quote_scope="sampled-snapshot",
        watermark_scope="adapter",
        cache_bar_stamp="bar-end",
        verification_status="owner-confirmed",
        evidence_refs=("synthetic:reviewed-sampling-only",),
        reviewed_at_utc=now - 1,
        expires_at_utc=now + 86400000000000,
    )


def bars():
    result = []
    for minute in (35, 40, 45, 50, 55, 60):
        hour = 9 if minute < 60 else 10
        m = minute if minute < 60 else 0
        raw = _make_bar_row(f"2026-12-23 {hour:02}:{m:02}:00")
        raw["ts_publish"] = _ny_ns(2026, 12, 23, hour, m)
        result.append(decode_spx_kline_bar(raw, now_utc_ns=NOW, received_time_utc=NOW))
    return tuple(result)


def setup_quality():
    mono = [0]
    q = SpxSourceQuality(
        review(),
        dt.date(2026, 12, 23),
        dt.date(2026, 12, 23),
        5000000000,
        monotonic_clock=lambda: mono[0],
    )
    p = policy()
    history = bars()
    return q, p, mono, history


def reconcile(q, p, mono, history):
    assert q.prepare(cache_batch(history, (), None, NOW, 1), p, NOW) is None
    rows = tuple(b.source_fields for b in history)
    assert q.prepare(cache_batch((), (), tick(), NOW, 0, rows), p, NOW) is None
    mono[0] = 12000000000
    now = NOW + mono[0]
    result = q.prepare(cache_batch((), (), tick(now), now, 0, rows), p, now)
    assert result and len(result.completed) == 6
    return result, now


def test_two_samples_require_actual_twelve_seconds_without_writes(tmp_path):
    q, p, mono, history = setup_quality()
    q.prepare(cache_batch(history, (), None, NOW, 1), p, NOW)
    rows = tuple(b.source_fields for b in history)
    assert q.prepare(cache_batch((), (), tick(), NOW, 0, rows), p, NOW) is None
    mono[0] = 2000000000
    assert (
        q.prepare(
            cache_batch((), (), tick(NOW + mono[0]), NOW + mono[0], 0, rows),
            p,
            NOW + mono[0],
        )
        is None
    )
    with pytest.raises(FeedError, match="reconciliation-required"):
        q.receipt(p, NOW + mono[0])
    mono[0] = 12000000000
    q.prepare(
        cache_batch((), (), tick(NOW + mono[0]), NOW + mono[0], 0, rows),
        p,
        NOW + mono[0],
    )
    receipt = q.receipt(p, NOW + mono[0])
    assert receipt.elapsed_ns == 12000000000 and receipt.completed_at == NOW + mono[0]
    assert not list(tmp_path.iterdir())
    assert "baseline_verified" not in repr(receipt)


@pytest.mark.parametrize(
    "fault",
    [
        "missing-history",
        "cache-conflict",
        "no-overlap",
        "unchanged-quote",
        "delayed",
        "zero-size",
        "crossed",
        "wall-clock",
        "expired-profile",
        "changed-policy",
    ],
)
def test_startup_faults_refuse_and_cannot_rebaseline(fault):
    q, p, mono, history = setup_quality()
    if fault == "missing-history":
        history = history[1:]
    q.prepare(cache_batch(history, (), None, NOW, 1), p, NOW)
    rows = tuple(b.source_fields for b in history)
    if fault == "cache-conflict":
        row = dict(rows[0])
        row["volume"] = "999"
        rows = (row, *rows[1:])
    if fault == "no-overlap":
        rows = ()
    bad_tick = tick()
    if fault == "delayed":
        bad_tick = tick(is_delay=True)
    if fault == "zero-size":
        bad_tick = tick(bid_size="0")
    if fault == "crossed":
        bad_tick = tick(bid_price="5904")
    if fault in {
        "missing-history",
        "cache-conflict",
        "no-overlap",
        "delayed",
        "zero-size",
        "crossed",
    }:
        with pytest.raises(FeedError):
            q.prepare(cache_batch((), (), bad_tick, NOW, 0, rows), p, NOW)
    else:
        q.prepare(cache_batch((), (), tick(), NOW, 0, rows), p, NOW)
        mono[0] = 12000000000
        now = NOW + mono[0]
        next_tick = tick(now)
        if fault == "unchanged-quote":
            next_tick = tick(NOW)
            next_tick = replace(next_tick, received_time_utc=now)
        if fault == "wall-clock":
            now = NOW + 30000000000
        if fault == "expired-profile":
            q.review = q.review.model_copy(update={"expires_at_utc": now})
        if fault == "changed-policy":
            p = replace(
                p,
                permission=p.permission.model_copy(
                    update={"evidence_refs": ("synthetic:replacement",)}
                ),
            )
        with pytest.raises(FeedError):
            q.prepare(cache_batch((), (), next_tick, now, 0, rows), p, now)
    with pytest.raises(FeedError, match="restart-required"):
        q.prepare(cache_batch((), (), tick(), NOW, 0, rows), p, NOW)


def test_receipt_is_not_quality_override_and_decision_binds_exact_body(runtime):
    q, p, mono, history = setup_quality()
    _, now = reconcile(q, p, mono, history)
    sink, store, holder, clock = runtime
    # Reconcile against the sink's exact authority/registry instance.
    p = holder[0]
    q, _, mono, history = setup_quality()
    reconcile(q, p, mono, history)
    clock[0] = now
    rec = sink._bar_record(p, history[0])
    decision = q.validate_record(rec, history[0].source_fields, p, now)
    q.require_decision(rec, decision, p, now)
    assert '"quality_state":"unknown"' in rec.payload_json
    forged = rec.model_copy(update={"sequence_number": 99})
    with pytest.raises(FeedError, match="decision-mismatch"):
        q.require_decision(forged, decision, p, now)
    assert not sink.root.exists() and store.frame() is None


def test_source_mismatch_and_causal_availability_refuse(runtime):
    sink, _, holder, clock = runtime
    q, _, mono, history = setup_quality()
    p = holder[0]
    _, now = reconcile(q, p, mono, history)
    rec = sink._bar_record(p, history[0])
    with pytest.raises(FeedError, match="binding-mismatch"):
        q.validate_record(rec, history[0].source_fields, p, now)
    assert not sink.root.exists()


@pytest.mark.parametrize(
    "fault",
    [
        "envelope-id",
        "envelope-sequence",
        "body-id",
        "body-instrument",
        "body-clock",
        "body-source",
        "body-hash",
    ],
)
def test_semantically_mismatched_records_cannot_gain_storage_decision(runtime, fault):
    from ceres_contracts.contracts import Bar, MarketEvent
    from ceres_contracts.storage_contracts import value_body_digest

    sink, _, holder, clock = runtime
    p = holder[0]
    q, _, mono, history = setup_quality()
    _, now = reconcile(q, p, mono, history)
    clock[0] = now
    rec = sink._bar_record(p, history[0])
    if fault.startswith("envelope"):
        event = MarketEvent.model_validate_json(rec.payload_json)
        changes = (
            {"event_id": "bar:other"}
            if fault == "envelope-id"
            else {"sequence_number": 99}
        )
        rec = rec.model_copy(
            update={"payload_json": event.model_copy(update=changes).model_dump_json()}
        )
    elif fault == "body-hash":
        rec = rec.model_copy(update={"value_body_sha256": "0" * 64})
    else:
        body = Bar.model_validate_json(rec.value_body_json)
        changes = {
            "body-id": {"bar_id": "bar:other"},
            "body-instrument": {"instrument_id": "instrument:other"},
            "body-clock": {"received_time_utc": body.received_time_utc + 1},
            "body-source": {"source": "other"},
        }[fault]
        text = body.model_copy(update=changes).model_dump_json()
        rec = rec.model_copy(
            update={
                "value_body_json": text,
                "value_body_sha256": value_body_digest(text),
            }
        )
    with pytest.raises(FeedError):
        q.validate_record(rec, history[0].source_fields, p, now)
    assert not sink.root.exists()


@pytest.mark.parametrize(
    "unit,value", [("multiplier", "2"), ("tick_size", "0.05"), ("currency", "EUR")]
)
def test_price_unit_substitution_refuses_even_with_matching_ohlc(runtime, unit, value):
    from ceres_contracts.contracts import Bar
    from ceres_contracts.storage_contracts import value_body_digest

    sink, _, holder, clock = runtime
    p = holder[0]
    q, _, mono, history = setup_quality()
    _, now = reconcile(q, p, mono, history)
    clock[0] = now
    rec = sink._bar_record(p, history[0])
    body = Bar.model_validate_json(rec.value_body_json)
    from decimal import Decimal

    updated = value if unit == "currency" else Decimal(value)
    changes = {
        key: price.model_copy(update={unit: updated})
        for key, price in (
            ("open", body.open),
            ("high", body.high),
            ("low", body.low),
            ("close", body.close),
        )
    }
    text = body.model_copy(update=changes).model_dump_json()
    rec = rec.model_copy(
        update={"value_body_json": text, "value_body_sha256": value_body_digest(text)}
    )
    with pytest.raises(FeedError, match="price-units-mismatch|input-invalid"):
        q.validate_record(rec, history[0].source_fields, p, now)
    assert not sink.root.exists()


def test_quote_fingerprint_is_exact_and_independent_of_decimal_context():
    from decimal import localcontext

    from test_spx_live_canonical import tick

    from ceres_feed_moomoo.source_quality import tick_digest

    first = tick(bid_size="1.1234567890123456789012345678901")
    second = tick(bid_size="1.1234567890123456789012345678902")
    with localcontext() as context:
        context.prec = 6
        assert tick_digest(first) != tick_digest(second)
        assert tick_digest(tick(bid_size="1.00")) == tick_digest(tick(bid_size="1.0"))
        assert tick_digest(tick(bid_size="1E1000000")) != tick_digest(
            tick(bid_size="1E1000001")
        )


def cache_batch(
    completed, forming, sample, received, pages, raw_bars=(), latest_cache_bar=None
):
    if raw_bars and latest_cache_bar is None:
        latest_cache_bar = max(
            (
                decode_spx_kline_bar(
                    row, now_utc_ns=received, received_time_utc=received
                )
                for row in raw_bars
            ),
            key=lambda bar: bar.end_time_utc,
        )
    return StreamBatch(
        completed, forming, sample, received, pages, raw_bars, latest_cache_bar
    )


def test_startup_cache_reconciliation_does_not_reclassify_a_forming_bar_later():
    q, p, mono, history = setup_quality()
    first_time = NOW + 288000000000
    q.prepare(cache_batch(history, (), None, first_time, 1), p, first_time)
    forming_raw = _make_bar_row("2026-12-23 10:05:00")
    rows = tuple(b.source_fields for b in history) + (forming_raw,)
    first = replace(tick(first_time), received_time_utc=first_time)
    assert (
        q.prepare(cache_batch((), (), first, first_time, 0, rows), p, first_time)
        is None
    )
    cache_receipt = NOW + 299900000000
    quote_receipt = NOW + 300100000000
    mono[0] = 12100000000
    forming = decode_spx_kline_bar(
        forming_raw, now_utc_ns=cache_receipt, received_time_utc=cache_receipt
    )
    second = replace(tick(NOW + 300000000000), received_time_utc=quote_receipt)
    batch = StreamBatch((), (forming,), second, quote_receipt, 0, rows, forming)
    ready = q.prepare(batch, p, quote_receipt)
    assert len(ready.completed) == 6 and all(
        b.end_time_utc <= NOW for b in ready.completed
    )
    assert ready.forming[0].is_forming

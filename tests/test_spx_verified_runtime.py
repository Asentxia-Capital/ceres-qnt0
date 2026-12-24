"""Real pipeline runtime with synthetic SDK rows; never a provider call."""

from dataclasses import replace

import pytest
from test_spx_live_canonical import NOW, tick
from test_spx_live_canonical import runtime as runtime
from test_spx_source_quality import cache_batch, setup_quality

from ceres_feed_moomoo.canonical_admission import SpxCanonicalAdmission
from ceres_feed_moomoo.commit_guard import CanonicalCommitGuard
from ceres_feed_moomoo.models import FeedError


def configure(runtime):
    sink, store, holder, clock = runtime
    quality, _, mono, history = setup_quality()
    factory = sink.sentinel_factory
    factory.quote_configuration = factory.quote_configuration.model_copy(
        update={
            "required_dependencies": tuple(
                req.model_copy(
                    update={
                        "expected_watermark_source": "adapter",
                        "expected_watermark": 1,
                    }
                )
                if req.kind == "provider-feed"
                else req
                for req in factory.quote_configuration.required_dependencies
            )
        }
    )
    guard = CanonicalCommitGuard()
    sink.commit_guard = guard
    sink.admission = SpxCanonicalAdmission(
        quality,
        guard,
        factory,
        sink.replay.code_version,
        sink.authority,
        lambda: clock[0],
    )
    return sink, store, holder, clock, mono, history


def quote_batch(now, history):
    sample = tick(now)
    sample = replace(sample, received_time_utc=now + 1)
    return cache_batch(
        (), (), sample, now + 1, 0, tuple(b.source_fields for b in history)
    )


def start(runtime):
    sink, store, holder, clock, mono, history = configure(runtime)
    sink.consume(cache_batch(history, (), None, NOW, 1))
    assert not sink.root.exists()
    clock[0] = NOW + 1
    sink.consume(quote_batch(NOW, history))
    assert not sink.root.exists()
    mono[0] = 12000000000
    clock[0] = NOW + 12000000001
    sink.consume(quote_batch(NOW + 12000000000, history))
    return sink, store, holder, clock, mono, history


def test_runtime_reconciles_then_commits_recovers_and_updates(runtime):
    sink, store, holder, clock, mono, history = start(runtime)
    assert (
        store.frame() is not None
        and len(sink._bars) == 6
        and len(sink._spot_records) == 1
    )
    first = sink._last_spot.record_id
    mono[0] += 2000000000
    clock[0] += 2000000000
    sink.consume(quote_batch(NOW + 14000000000, history))
    assert len(sink._spot_records) == 2 and sink._last_spot.record_id != first
    assert not sink.admission._requests[sink._last_spot.record_id][1].recovery_evidence
    assert store.frame() is not None


def test_warmup_does_not_write_on_early_second_sample(runtime):
    sink, store, _, clock, mono, history = configure(runtime)
    sink.consume(cache_batch(history, (), None, NOW, 1))
    clock[0] = NOW + 1
    sink.consume(quote_batch(NOW, history))
    mono[0] = 2000000000
    clock[0] = NOW + 2000000001
    sink.consume(quote_batch(NOW + 2000000000, history))
    assert not sink.root.exists() and store.frame() is None and not sink._poisoned


@pytest.mark.parametrize(
    "failure",
    ["operator-red", "stale-continuity", "changed-policy", "capture-corruption"],
)
def test_runtime_failure_purges_and_cannot_rebaseline(runtime, failure):
    sink, store, holder, clock, mono, history = start(runtime)
    if failure == "operator-red":
        store.set_sentinel("RED")
    if failure == "changed-policy":
        holder[0] = replace(
            holder[0],
            permission=holder[0].permission.model_copy(
                update={"evidence_refs": ("synthetic:new-permission",)}
            ),
        )
    if failure == "capture-corruption":
        next(
            sink.commit_guard._evidence.reader.layout.root.rglob("*.parquet")
        ).write_bytes(b"synthetic corrupt source proof")
    step = 10000000000 if failure == "stale-continuity" else 2000000000
    mono[0] += step
    clock[0] += step
    with pytest.raises((FeedError, ValueError, PermissionError)):
        sink.consume(quote_batch(NOW + 12000000000 + step, history))
    assert (
        sink._poisoned
        and sink.commit_guard._failed
        and sink.admission._failed
        and store.frame() is None
    )
    store.set_sentinel("GREEN")
    with pytest.raises(FeedError, match="restart-required"):
        sink.consume(quote_batch(NOW + 12000000000 + step, history))
    assert store.frame() is None


def test_private_live_optin_without_sampling_review_refuses_before_key(
    runtime, tmp_path, monkeypatch, capsys
):
    from types import SimpleNamespace

    import ceres_feed_moomoo.live as live

    sink, _, holder, _ = runtime
    policy = holder[0]
    factory = sink.sentinel_factory
    review = SimpleNamespace(
        bar_sentinel=factory.bar_configuration,
        quote_sentinel=factory.quote_configuration,
        recovery_evidence=(),
        sampling_review=None,
    )

    class Files:
        def __init__(self, *args):
            self.review_model = review

        def load(self):
            return policy

    monkeypatch.setattr(live, "PolicyFiles", Files)
    monkeypatch.setattr(live, "server_now_ns", lambda: NOW)
    monkeypatch.setattr(live.sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(
        live.getpass, "getpass", lambda *_: pytest.fail("must not request a key")
    )
    monkeypatch.setattr(
        live,
        "MoomooSpxStreamGateway",
        lambda *a, **kw: pytest.fail("must not open provider"),
    )
    assert (
        live.main(
            [
                "--live-opt-in",
                "--purpose-policy",
                str(tmp_path / "purpose"),
                "--runtime-review",
                str(tmp_path / "review"),
                "--storage-root",
                str(tmp_path / "never-created"),
            ]
        )
        == 2
    )
    assert "stream-sampling-review-required" in capsys.readouterr().out
    assert not (tmp_path / "never-created").exists()


def test_quick_red_then_green_cannot_hide_the_invalidation(runtime):
    sink, store, _, clock, mono, history = start(runtime)
    store.set_sentinel("RED")
    store.set_sentinel("GREEN")
    mono[0] += 2000000000
    clock[0] += 2000000000
    with pytest.raises(FeedError, match="sentinel-generation-changed"):
        sink.consume(quote_batch(NOW + 14000000000, history))
    assert sink._poisoned and store.frame() is None

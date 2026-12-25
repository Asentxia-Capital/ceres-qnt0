"""Synthetic-only checks for the separately gated preview."""

import datetime as dt
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient
from test_spx_live_canonical import NOW, bar, policy, tick
from test_spx_runtime_candidate import CANDIDATE

from ceres_bridge import LoopbackSessionConfig, create_app
from ceres_feed_moomoo import preview_runner
from ceres_feed_moomoo.live import PolicyFiles
from ceres_feed_moomoo.models import FeedError
from ceres_feed_moomoo.preview import (
    PreviewAuthority,
    PreviewBuffer,
    check_source_labels,
)
from ceres_feed_moomoo.streaming import StreamBatch

ORIGIN = "http://127.0.0.1:5173"
PREVIEW = "/v2/preview/spx"
SECOND = 1_000_000_000


def _synthetic_authority():
    candidate = PolicyFiles(
        CANDIDATE,
        CANDIDATE / "purposes.yaml",
        CANDIDATE / "runtime-review.yaml",
        CANDIDATE / "registry",
    ).load()
    test = policy()
    normalized = test.entitlement().model_copy(
        update={
            "storage_right": "denied",
            "retention_right": "denied",
            "retention_days": None,
        }
    )
    purposes = test.purposes.model_copy(
        update={
            "grants": (
                test.purposes.grants[0].model_copy(
                    update={"purpose": "display", "artifact_classes": ("normalized",)}
                ),
            )
        }
    )
    contracts = {
        name: contract.model_copy(
            update={
                "verification_status": "verified",
                "reviewed_at_utc": NOW - 1,
                "expires_at_utc": NOW + 60 * SECOND,
            }
        )
        for name, contract in candidate.contracts.items()
    }
    return PreviewAuthority(
        replace(
            test,
            entitlements=test.entitlements.model_copy(
                update={"records": (normalized,)}
            ),
            purposes=purposes,
            contracts=contracts,
            registry=candidate.registry,
        )
    )


def test_preview_has_display_rights_while_canonical_authority_refuses():
    preview = _synthetic_authority()
    assert preview.display_deadline(NOW) > NOW
    with pytest.raises(PermissionError):
        preview.base.require(NOW)
    conflicting = preview.base.entitlement().model_copy(
        update={"storage_right": "allowed"}
    )
    with pytest.raises(FeedError, match="display-only"):
        PreviewAuthority(
            replace(
                preview.base,
                entitlements=preview.entitlements.model_copy(
                    update={"records": (conflicting,)}
                ),
            )
        ).require(NOW)


def test_preview_refuses_out_of_contract_source_precision():
    sample = StreamBatch((bar(),), (), tick(), NOW, 0)
    check_source_labels(sample)
    six_digits = tick(update_time="2026-12-23 10:00:00.123456")
    with pytest.raises(FeedError, match="quote-clock"):
        check_source_labels(replace(sample, tick=six_digits))


@pytest.fixture
def view():
    clock = [NOW]
    mono = [0]
    authority = _synthetic_authority()
    memory = PreviewBuffer(
        authority.display_deadline,
        lifetime_ns=60 * SECOND,
        synthetic=True,
        clock=lambda: clock[0],
        monotonic_clock=lambda: mono[0],
    )
    return memory, clock, mono


def _sample(now=NOW, **quote_fields):
    return StreamBatch((bar(),), (), tick(now, **quote_fields), now, 0)


def test_preview_dto_validates_lease_and_never_emits_raw_fields(view):
    memory, clock, mono = view
    memory.consume(_sample(secret="synthetic hidden field"), reconciled=False)
    assert memory.snapshot() == (200, {"status": "warming"})
    memory.consume(_sample(secret="synthetic hidden field"), reconciled=True)
    status, payload = memory.snapshot()
    assert status == 200
    assert set(payload) == {
        "status",
        "source",
        "sequence",
        "session",
        "price",
        "quote_ms",
        "received_ms",
        "expires_ms",
        "candles",
        "forming",
    }
    assert payload["source"] == "synthetic"
    assert payload["price"] > 0 and len(payload["candles"]) == 1
    assert set(payload["candles"][0]) == {"start_ms", "open", "high", "low", "close"}

    mono[0] += 4 * SECOND
    clock[0] += 1
    repeated = replace(tick(), received_time_utc=clock[0])
    memory.consume(StreamBatch((), (), repeated, clock[0], 0), reconciled=True)
    mono[0] += 11 * SECOND
    # Neither a nearly stationary wall clock nor re-polling the same quote extends it.
    assert memory.snapshot() == (503, {"status": "unavailable"})
    clock[0] += SECOND
    with pytest.raises(FeedError, match="stopped"):
        memory.consume(_sample(clock[0]), reconciled=True)


def test_preview_cannot_resume_after_an_unobserved_quote_gap(view):
    memory, clock, mono = view
    memory.consume(_sample(), reconciled=True)
    mono[0] += 16 * SECOND
    clock[0] += 16 * SECOND
    with pytest.raises(FeedError, match="stale"):
        memory.consume(_sample(clock[0]), reconciled=True)
    assert memory.snapshot() == (503, {"status": "unavailable"})


def test_preview_stop_and_revocation_clear_state_and_fence_late_data():
    approved = [True]

    def authorize(now):
        if not approved[0]:
            raise PermissionError("synthetic private detail")
        return now + SECOND

    memory = PreviewBuffer(authorize, lifetime_ns=SECOND, clock=lambda: NOW)
    memory.consume(_sample(), reconciled=True)
    assert memory.snapshot()[0] == 200
    approved[0] = False
    assert memory.snapshot() == (503, {"status": "unavailable"})
    approved[0] = True
    with pytest.raises(FeedError, match="stopped"):
        memory.consume(_sample(), reconciled=True)
    memory.close()
    assert memory.snapshot() == (503, {"status": "unavailable"})


def test_preview_endpoint_has_own_authenticated_no_store_boundary(view):
    memory, _, _ = view
    memory.consume(_sample(secret="only in provider wire"), reconciled=True)
    session = LoopbackSessionConfig(
        allowed_origin=ORIGIN,
        session_token="x" * 40,
        bootstrap_code="z" * 40,
        bootstrap_ttl_s=60,
        launch_redirect_path="/spx-preview",
    )
    disabled = TestClient(create_app({}), base_url=ORIGIN)
    assert disabled.get(PREVIEW).status_code == 404
    client = TestClient(
        create_app({}, v2_session=session, spx_preview=memory.snapshot),
        base_url=ORIGIN,
    )
    assert client.get(PREVIEW).status_code == 403
    launch = client.get("/v2/session/launch?code=" + "z" * 40, follow_redirects=False)
    assert launch.status_code == 303
    assert launch.headers["location"] == "/spx-preview"
    assert (
        client.get(PREVIEW, headers={"Origin": "http://localhost:5173"}).status_code
        == 403
    )
    assert (
        client.get(PREVIEW, headers={"Sec-Fetch-Site": "cross-site"}).status_code == 403
    )
    assert client.get(PREVIEW + "?session=anything").status_code == 403
    assert client.post(PREVIEW).status_code == 405
    result = client.get(PREVIEW)
    assert result.status_code == 200 and result.headers["cache-control"] == "no-store"
    assert "only in provider wire" not in result.text
    assert client.get("/v1/spx/state").json() is None
    assert "5902.5" not in client.get("/v2/spx/bars").text
    assert "5902.5" not in client.get("/v2/view").text
    memory.close()
    stopped = client.get(PREVIEW)
    assert stopped.status_code == 503
    assert stopped.json() == {"status": "unavailable"}


def test_preview_draft_refuses_before_sdk_or_credentials(monkeypatch, capsys):
    def unexpected(*_args, **_kwargs):
        pytest.fail("preview opened SDK or credential prompt")

    monkeypatch.setattr(preview_runner, "initialize_preview_sdk", unexpected)
    monkeypatch.setattr(preview_runner.getpass, "getpass", unexpected)
    assert preview_runner.main(["--config-root", str(CANDIDATE), "--check-only"]) == 2
    assert "spx-sdk-permission-binding-unverified" in capsys.readouterr().out


def test_production_preview_feed_reconciles_in_memory_and_clears_on_close(
    monkeypatch, tmp_path
):
    from test_moomoo_history import _make_bar_row
    from test_spx_streaming import Gateway

    from ceres_feed_moomoo import streaming
    from ceres_feed_moomoo.history import fetch_completed_spx_5m_bars
    from ceres_feed_moomoo.source_quality import SamplingReview, SpxSourceQuality

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        streaming,
        "fetch_completed_spx_5m_bars",
        lambda *args, **kwargs: fetch_completed_spx_5m_bars(
            *args, **kwargs, limiter=None
        ),
    )
    initial = NOW + SECOND
    clock = [initial]
    monotonic = [0]
    authority = _synthetic_authority()
    day = dt.date(2026, 12, 23)
    session = authority.session(day, NOW)
    assert session is not None
    review = SamplingReview(
        schema_version="1.0.0",
        quote_scope="sampled-snapshot",
        watermark_scope="adapter",
        cache_bar_stamp="bar-end",
        verification_status="verified",
        evidence_refs=("synthetic:preview",),
        reviewed_at_utc=NOW - 1,
        expires_at_utc=NOW + 60 * SECOND,
    )
    quality = SpxSourceQuality(
        review, day, day, 15 * SECOND, monotonic_clock=lambda: monotonic[0]
    )
    observed = []

    class Observe(PreviewBuffer):
        def consume(self, batch, *, reconciled):
            super().consume(batch, reconciled=reconciled)
            observed.append(self.snapshot())

    view = Observe(
        authority.display_deadline,
        lifetime_ns=60 * SECOND,
        synthetic=True,
        clock=lambda: clock[0],
        monotonic_clock=lambda: monotonic[0],
    )
    history = [
        _make_bar_row(f"2026-12-23 09:{minute}:00") for minute in range(35, 60, 5)
    ]
    history.append(_make_bar_row("2026-12-23 10:00:00"))
    cache = history + [_make_bar_row("2026-12-23 10:05:00")]
    gateway = Gateway(
        [(history, None)],
        [
            (cache, [tick(initial).raw]),
            (cache, [tick(initial + 12 * SECOND).raw]),
        ],
    )
    gateway.receipt_clock = lambda: clock[0]

    def advance(_):
        assert view.snapshot() == (200, {"status": "warming"})
        clock[0] += 12 * SECOND
        monotonic[0] += 12 * SECOND

    result = preview_runner.run_preview_feed(
        gateway,
        authority,
        session,
        quality,
        view,
        clock=lambda: clock[0],
        sleep=advance,
        max_polls=2,
    )
    assert result["context_closed"] is True and gateway.closed
    assert len(observed) == 1 and observed[0][0] == 200
    assert len(observed[0][1]["candles"]) == 6 and observed[0][1]["forming"] is not None
    assert view.snapshot() == (503, {"status": "unavailable"})
    assert not list(tmp_path.iterdir())

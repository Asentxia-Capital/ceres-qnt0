"""Tests for the offline V2 cockpit demo script and browser/Python receiver parity."""

from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from ceres_bridge import V2StreamReceiver, ViewEnvelope
from ceres_bridge.protocol_v2 import (
    EvidenceSummaryV2,
    HealthV2,
    SpxStateSectionV2,
    SpxwLadderSectionV2,
    SpxwPlanSectionV2,
    ViewAuthState,
    ViewDeltaV2,
    ViewProvenanceState,
    ViewSnapshotV2,
    WatchdogAlertV2,
)

_SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts" / "demo_v2_cockpit.py"
_NOW = "1797350410000000000"
_CODE_VERSION = "a" * 40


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


def _make_health(sentinel: str = "GREEN") -> HealthV2:
    return HealthV2(
        sentinel=sentinel,  # type: ignore[arg-type]
        watchdog=WatchdogAlertV2(
            alert_id="watchdog:parity",
            as_of_ts=_NOW,
            code_version=_CODE_VERSION,
            state="LIVE",
            process_state="live",
            feed_state="live",
            automated_monitoring_available=True,
            owner_must_check_broker_directly=False,
            detail="Synthetic parity watchdog.",
        ),
    )


def _snap_env(epoch: str, rev: str, *, gen: str = "1") -> ViewEnvelope:
    health = _make_health("GREEN")
    auth = ViewAuthState(status="authorized")
    prov = ViewProvenanceState(status="committed-storage", record_count=1)
    # Use minimal non-ok sections? No: use status="refused" cleanly for pure
    # receiver state-machine parity (receiver checks presence/clearing, not payload).
    snap = ViewSnapshotV2(
        epoch=epoch,
        revision=rev,
        market_generation=gen,
        as_of_utc=_NOW,
        health=health,
        spx_state=SpxStateSectionV2(
            status="unavailable",
            reason="parity-fixture",
            generation=gen,
            as_of_utc=_NOW,
            authorization=auth,
            provenance=prov,
        ),
        spxw_ladder=SpxwLadderSectionV2(
            status="unavailable",
            reason="parity-fixture",
            generation=gen,
            as_of_utc=_NOW,
            authorization=auth,
            provenance=prov,
        ),
        spxw_plan=SpxwPlanSectionV2(
            status="unavailable",
            reason="parity-fixture",
            generation=gen,
            as_of_utc=_NOW,
            authorization=auth,
            provenance=prov,
        ),
        evidence=EvidenceSummaryV2(evidence_cutoff_utc=_NOW, record_count=1),
    )
    return ViewEnvelope(
        kind="snapshot",
        epoch=epoch,
        revision=rev,
        as_of_utc=_NOW,
        snapshot=snap,
    )


def _inv_env(
    epoch: str,
    rev: str,
    reason: str,
    *,
    base_rev: str = "10",
    invalidate_all: bool = True,
    changed_sections: tuple[str, ...] = ("spx_state", "spxw_ladder", "spxw_plan"),
    sentinel: str = "RED",
) -> ViewEnvelope:
    health = _make_health(sentinel)
    return ViewEnvelope(
        kind="invalidation",
        epoch=epoch,
        revision=rev,
        base_revision=base_rev,
        as_of_utc=_NOW,
        reason=reason,
        delta=ViewDeltaV2(
            epoch=epoch,
            base_revision=base_rev,
            revision=rev,
            as_of_utc=_NOW,
            changed_sections=changed_sections,  # type: ignore[arg-type]
            health=health,
            invalidate_all=invalidate_all,
            reason=reason,
        ),
    )


def _resnap_env(epoch: str, rev: str, reason: str) -> ViewEnvelope:
    return ViewEnvelope(
        kind="resnapshot_required",
        epoch=epoch,
        revision=rev,
        as_of_utc=_NOW,
        reason=reason,
    )


def _receiver_state_snapshot(rx: V2StreamReceiver) -> dict[str, Any]:
    return {
        "epoch": rx.epoch,
        "lastRevision": str(rx.last_revision),
        "invalidatedRevision": (
            None if rx.invalidated_revision is None else str(rx.invalidated_revision)
        ),
        "hasSnapshot": rx.snapshot is not None,
        "hasSpxState": rx.spx_state is not None,
        "hasSpxwLadder": rx.spxw_ladder is not None,
        "hasSpxwPlan": rx.spxw_plan is not None,
        "invalidationReason": rx.invalidation_reason,
        "invalidationReasons": list(rx.invalidation_reasons),
        "expiredReason": rx.expired_reason,
        "resnapshotRequiredReason": rx.resnapshot_required_reason,
        "resnapshotMinRevision": (
            None
            if rx.resnapshot_min_revision is None
            else str(rx.resnapshot_min_revision)
        ),
        "needsResnapshot": rx.needs_resnapshot,
    }


def _parity_traces() -> list[tuple[str, list[ViewEnvelope]]]:
    ep1 = "epoch:parity-1"
    ep2 = "epoch:parity-2"
    hi_a = "9007199254740993"
    hi_b = "9007199254740994"
    return [
        (
            "fallback_then_explicit_same_rev_and_stale_snapshots",
            [
                _snap_env(ep1, "10"),
                _inv_env(ep1, "11", "purpose-unauthorized"),
                _inv_env(ep1, "11", "provenance-unverified"),
                _snap_env(ep1, "11"),
                _snap_env(ep1, "10"),
                _inv_env(ep1, "10", "sentinel-not-green"),
                _snap_env(ep1, "12", gen="2"),
            ],
        ),
        (
            "explicit_then_fallback_same_rev_sticky_storage_reason",
            [
                _snap_env(ep1, "10"),
                _inv_env(ep1, "11", "provenance-unverified"),
                _inv_env(ep1, "11", "purpose-unauthorized"),
                _snap_env(ep1, "11"),
                _snap_env(ep1, "12", gen="2"),
            ],
        ),
        (
            "resnapshot_min_revision_and_pending_invalidations",
            [
                _snap_env(ep1, "10"),
                _resnap_env(ep1, "12", "revision-gap"),
                _snap_env(ep1, "11"),
                _inv_env(ep1, "11", "provenance-unverified"),
                _snap_env(ep1, "11"),
                _snap_env(ep1, "12", gen="2"),
                _resnap_env(ep1, "14", "slow-subscriber-overflow"),
                _inv_env(ep1, "14", "evidence-superseded", base_rev="12"),
                _snap_env(ep1, "14", gen="3"),
                _snap_env(ep1, "15", gen="3"),
            ],
        ),
        (
            "epoch_change_and_bigint_precision",
            [
                _snap_env(ep1, hi_a),
                _inv_env(ep1, hi_b, "provenance-unverified", base_rev=hi_a),
                _snap_env(ep1, hi_a),
                _resnap_env(ep2, "1", "epoch-changed"),
                _snap_env(ep2, "1", gen="1"),
            ],
        ),
    ]


def test_headless_demo_sentinel_default_coherent_invalidation_and_reconnect_recovery(
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Default Sentinel RED demo runs synchronized end-to-end with no secret leaks."""
    demo_mod = _load_demo_module()
    result = demo_mod.run_headless_demo(invalidation="sentinel", emit_summary=True)
    assert int(result.update_generation) > int(result.initial_generation)
    assert result.update_revision > result.initial_revision
    assert result.update_records_sha256 != result.initial_records_sha256
    assert result.invalidation_mode == "sentinel"
    assert result.invalidation_reason == "sentinel-not-green"
    assert result.resnapshot_reason == "revision-gap"
    assert int(result.recovery_generation) > int(result.update_generation)
    assert result.recovery_sentinel == "GREEN"

    captured = capsys.readouterr()
    combined = f"{captured.out}\n{captured.err}\n{caplog.text}"
    assert "initial snapshot" in captured.out
    assert "coherent update" in captured.out
    assert "sentinel-not-green" in captured.out
    assert "reconnect recovery" in captured.out
    assert "?code=" not in combined
    assert "launch?code" not in combined
    assert "ceres_v2_session=" not in combined


def test_headless_demo_cli_hides_launch_url_and_secrets(
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """CLI --headless exits 0 without printing the one-time launch URL."""
    demo_mod = _load_demo_module()
    rc = demo_mod.main(["--headless"])
    assert rc == 0
    captured = capsys.readouterr()
    combined = f"{captured.out}\n{captured.err}\n{caplog.text}"
    assert "?code=" not in combined
    assert "launch?code" not in combined
    assert "ceres_v2_session=" not in combined
    assert "http://" not in combined


def test_headless_demo_storage_invalidation_mode() -> None:
    """Optional --invalidation storage triggers provenance-unverified then recovers."""
    demo_mod = _load_demo_module()
    result = demo_mod.run_headless_demo(invalidation="storage", emit_summary=False)
    assert result.invalidation_mode == "storage"
    assert result.invalidation_reason == "provenance-unverified"
    assert result.resnapshot_reason == "revision-gap"
    assert result.recovery_sentinel == "GREEN"
    assert int(result.recovery_generation) > int(result.update_generation)


def test_browser_receiver_matches_python_reference_receiver(tmp_path: Path) -> None:
    """Browser JS receiver matches Python V2StreamReceiver on all key sequences."""
    demo_mod = _load_demo_module()
    js_src = demo_mod.extract_browser_receiver_js()

    # Always verify the embedded JS implements every required guard.
    for token in (
        "BigInt(envelope.revision)",
        "STORAGE_FAILURE_REASONS",
        "provenance-unverified",
        "evidence-superseded",
        "evidence-not-admissible",
        "state.invalidatedRevision",
        "state.resnapshotMinRevision",
        "state.invalidationReasons",
        "resnapshot_required",
    ):
        assert token in js_src

    expected_traces: list[dict[str, Any]] = []
    for name, envelopes in _parity_traces():
        rx = V2StreamReceiver()
        steps = []
        for env in envelopes:
            accepted = rx.apply(env)
            steps.append(
                {
                    "accepted": accepted,
                    "state": _receiver_state_snapshot(rx),
                }
            )
        expected_traces.append(
            {
                "name": name,
                "envelopes": [env.model_dump(mode="json") for env in envelopes],
                "expectedSteps": steps,
            }
        )

    # Assert key Python reference outcomes directly too.
    t_fb = expected_traces[0]["expectedSteps"]
    assert t_fb[1]["accepted"] is True
    assert t_fb[1]["state"]["invalidationReason"] == "purpose-unauthorized"
    assert t_fb[2]["accepted"] is True
    assert t_fb[2]["state"]["invalidationReason"] == "provenance-unverified"
    assert t_fb[2]["state"]["invalidationReasons"] == [
        "purpose-unauthorized",
        "provenance-unverified",
    ]
    assert t_fb[3]["accepted"] is False
    assert t_fb[4]["accepted"] is False
    assert t_fb[5]["accepted"] is False
    assert t_fb[6]["accepted"] is True

    t_sticky = expected_traces[1]["expectedSteps"]
    assert t_sticky[2]["accepted"] is True
    assert t_sticky[2]["state"]["invalidationReason"] == "provenance-unverified"

    t_resnap = expected_traces[2]["expectedSteps"]
    assert t_resnap[2]["accepted"] is False
    assert t_resnap[3]["accepted"] is True
    assert t_resnap[3]["state"]["invalidationReason"] == "provenance-unverified"
    assert t_resnap[5]["accepted"] is True
    assert t_resnap[7]["accepted"] is True
    assert t_resnap[8]["accepted"] is False
    assert t_resnap[9]["accepted"] is True

    node_bin = shutil.which("node")
    if node_bin is not None:
        harness = (
            js_src
            + "\nconst payload = JSON.parse(\n"
            + "require('node:fs').readFileSync(0, 'utf8'));\n"
            + "const results = payload.map((trace) => {\n"
            + "  const rx = createV2Receiver();\n"
            + "  return trace.envelopes.map((env) => {\n"
            + "    const accepted = rx.apply(env);\n"
            + "    const s = rx.state;\n"
            + "    return {\n"
            + "      accepted,\n"
            + "      state: {\n"
            + "        epoch: s.epoch,\n"
            + "        lastRevision: s.lastRevision.toString(),\n"
            + "        invalidatedRevision: s.invalidatedRevision === null\n"
            + "          ? null\n"
            + "          : s.invalidatedRevision.toString(),\n"
            + "        hasSnapshot: s.snapshot !== null,\n"
            + "        hasSpxState: s.spxState !== null,\n"
            + "        hasSpxwLadder: s.spxwLadder !== null,\n"
            + "        hasSpxwPlan: s.spxwPlan !== null,\n"
            + "        invalidationReason: s.invalidationReason,\n"
            + "        invalidationReasons: s.invalidationReasons,\n"
            + "        expiredReason: s.expiredReason,\n"
            + "        resnapshotRequiredReason: s.resnapshotRequiredReason,\n"
            + "        resnapshotMinRevision: s.resnapshotMinRevision === null\n"
            + "          ? null\n"
            + "          : s.resnapshotMinRevision.toString(),\n"
            + "        needsResnapshot: s.needsResnapshot,\n"
            + "      },\n"
            + "    };\n"
            + "  });\n"
            + "});\n"
            + "process.stdout.write(JSON.stringify(results));\n"
        )
        runner = tmp_path / "receiver-parity.cjs"
        runner.write_text(harness, encoding="utf-8")
        proc = subprocess.run(
            [node_bin, str(runner)],
            input=json.dumps(expected_traces),
            check=True,
            capture_output=True,
            text=True,
        )
        actual = json.loads(proc.stdout)
        for trace, js_steps in zip(expected_traces, actual, strict=True):
            assert js_steps == trace["expectedSteps"], f"mismatch in {trace['name']}"


def test_demo_allowed_origin_accepts_proxied_host_and_rejects_mismatched_host() -> None:
    """Vite changeOrigin:false headers succeed; mismatched Host (403) fails closed."""
    import socket
    import threading
    import time

    import httpx
    import uvicorn

    demo_mod = _load_demo_module()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = int(sock.getsockname()[1])
    vite_host = "127.0.0.1:5173"
    vite_origin = f"http://{vite_host}"
    demo = demo_mod.OfflineCockpitDemo(port=port, allowed_origin=vite_origin)
    demo.publish_initial_batch()
    server = uvicorn.Server(
        uvicorn.Config(demo.app, host="127.0.0.1", port=port, log_level="error")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.02)
        assert server.started

        with httpx.Client(
            base_url=f"http://127.0.0.1:{port}", follow_redirects=False, timeout=5.0
        ) as client:
            launch = client.get(
                "/v2/session/launch",
                params={"code": demo.session.bootstrap_code},
                headers={"Host": vite_host, "Sec-Fetch-Site": "none"},
            )
            assert launch.status_code == 303
            cookie_val = demo_mod._extract_cookie_value(
                launch.headers["set-cookie"], "ceres_v2_session"
            )
            cookie_header = f"ceres_v2_session={cookie_val}"

            # Proxied Host matching allowed_origin succeeds.
            ok_view = client.get(
                "/v2/view",
                headers={
                    "Host": vite_host,
                    "Origin": vite_origin,
                    "Sec-Fetch-Site": "same-origin",
                    "Cookie": cookie_header,
                },
            )
            assert ok_view.status_code == 200

            # Simulated changeOrigin:true (Host rewritten to backend port) fails 403.
            bad_view = client.get(
                "/v2/view",
                headers={
                    "Host": f"127.0.0.1:{port}",
                    "Origin": vite_origin,
                    "Sec-Fetch-Site": "same-origin",
                    "Cookie": cookie_header,
                },
            )
            assert bad_view.status_code == 403

        import base64

        ws_key = base64.b64encode(b"ceres-proxy-test").decode("ascii")

        def _raw_ws_status(host_header: str) -> str:
            req = (
                "GET /v2/stream HTTP/1.1\r\n"
                f"Host: {host_header}\r\n"
                f"Origin: {vite_origin}\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                "Sec-WebSocket-Version: 13\r\n"
                f"Sec-WebSocket-Key: {ws_key}\r\n"
                "Sec-Fetch-Site: same-origin\r\n"
                f"Cookie: {cookie_header}\r\n\r\n"
            ).encode("ascii")
            with socket.create_connection(("127.0.0.1", port), timeout=5.0) as conn:
                conn.sendall(req)
                head = conn.recv(4096).decode("latin-1")
                return head.split("\r\n", 1)[0]

        assert "101" in _raw_ws_status(vite_host)
        assert "403" in _raw_ws_status(f"127.0.0.1:{port}")
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)
        demo.close()

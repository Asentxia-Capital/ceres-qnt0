"""Offline read-only V2 cockpit demo using synthetic 4-stream Silver data.

Runs strictly on loopback with synthetic test entitlements and a pinned RTH
clock. Never connects to live providers and exposes zero write endpoints.

Browser mode (default):
    uv run --locked python scripts/demo_v2_cockpit.py

Headless synchronized verification mode:
    uv run --locked python scripts/demo_v2_cockpit.py --headless
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import hashlib
import math
import secrets
import shutil
import socket
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Literal

import httpx
import uvicorn
import websockets
from fastapi.responses import HTMLResponse

from ceres_bridge import (
    BridgeStore,
    LoopbackSessionConfig,
    PlanStreamSpec,
    SpxwPlanStreams,
    V2StreamReceiver,
    ViewEnvelope,
    create_app,
    publish_spxw_view_bundle,
)
from ceres_bridge.plan_evidence import RATE_CONVENTION
from ceres_contracts import (
    DuckDBHistoryReader,
    EntitlementRegistry,
    ParquetSegmentStorage,
    ProviderEntitlement,
    ProviderTimestampContract,
    StorageLayout,
)
from ceres_contracts.contracts import Bar, MarketEvent, PriceValue
from ceres_contracts.provider_governance import PurposeGrant, PurposePolicyExtension
from ceres_contracts.storage_contracts import StorageRecord, value_body_digest
from ceres_features.models import (
    IndexLevelObservation,
    OptionQuoteObservation,
    RateObservation,
)
from ceres_guardian.models import WatchdogConfig, WatchdogObservation
from ceres_quant import exact_from_float, price_european, years_between_utc_ns
from ceres_ranking import resolve_spxw_zero_dte
from ceres_registry import load_registry
from ceres_replay import ReplayCheckpointAuthenticator, ReplayEngine
from ceres_replay.engine import ReplayEvaluationContext
from ceres_sentinel.integrations import session_signal
from ceres_sentinel.models import (
    DependencyRequirement,
    FeedDependencySignal,
    FeedObservation,
    RecoveryEvidence,
    SentinelConfiguration,
    SentinelEvaluationRequest,
    SentinelThresholds,
)
from ceres_sentinel.service import compute_recovery_fingerprint

InvalidationMode = Literal["sentinel", "storage"]

_SECOND = 1_000_000_000
_BAR_NS = 300 * _SECOND
_RATE = Decimal("0.05")
_SPOT = Decimal("5000")
_STRIKE = Decimal("5000")
_LIVE_SOURCE = "synthetic-live"
_RATE_SOURCE = "synthetic-rates"
_LIVE_POLICY = "entitlement:synthetic-live"
_RATE_POLICY = "entitlement:synthetic-rates"
_CODE_VERSION = "a" * 40
_RECEIVER_START = "/* CERES_V2_RECEIVER_START */"
_RECEIVER_END = "/* CERES_V2_RECEIVER_END */"


def _ns(text: str) -> int:
    instant = dt.datetime.fromisoformat(text)
    delta = instant.astimezone(dt.UTC) - dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    return (delta.days * 86400 + delta.seconds) * _SECOND + delta.microseconds * 1000


DEMO_START_NS = _ns("2026-12-15T16:00:10+00:00")
DEMO_OPEN_NS = _ns("2026-12-15T14:30:00+00:00")
DEMO_CLOSE_NS = _ns("2026-12-15T21:00:00+00:00")

_RECEIVER_JS = """/* CERES_V2_RECEIVER_START */
const STORAGE_FAILURE_REASONS = new Set([
  "provenance-unverified",
  "evidence-superseded",
  "evidence-not-admissible",
]);

function createV2Receiver() {
  const state = {
    epoch: null,
    lastRevision: -1n,
    invalidatedRevision: null,
    snapshot: null,
    health: null,
    spxState: null,
    spxwLadder: null,
    spxwPlan: null,
    invalidationReason: null,
    invalidationReasons: [],
    expiredReason: null,
    resnapshotRequiredReason: null,
    resnapshotMinRevision: null,
    needsResnapshot: false,
  };

  function clearMarketView() {
    state.snapshot = null;
    state.spxState = null;
    state.spxwLadder = null;
    state.spxwPlan = null;
  }

  function resetEpoch(epoch) {
    state.epoch = epoch;
    state.lastRevision = -1n;
    state.invalidatedRevision = null;
    clearMarketView();
    state.health = null;
    state.invalidationReason = null;
    state.invalidationReasons = [];
    state.expiredReason = null;
    state.resnapshotRequiredReason = null;
    state.resnapshotMinRevision = null;
    state.needsResnapshot = false;
  }

  function apply(envelope) {
    const rev = BigInt(envelope.revision);
    if (envelope.kind === "snapshot") {
      if (envelope.epoch !== state.epoch) {
        resetEpoch(envelope.epoch);
      } else {
        if (
          state.invalidatedRevision !== null &&
          rev <= state.invalidatedRevision
        ) {
          return false;
        }
        if (
          state.resnapshotMinRevision !== null &&
          rev < state.resnapshotMinRevision
        ) {
          return false;
        }
        if (!state.needsResnapshot && rev <= state.lastRevision) {
          return false;
        }
        if (state.needsResnapshot && rev < state.lastRevision) {
          return false;
        }
      }
      const snap = envelope.snapshot;
      state.snapshot = snap;
      state.health = snap.health;
      state.spxState = snap.spx_state;
      state.spxwLadder = snap.spxw_ladder;
      state.spxwPlan = snap.spxw_plan;
      state.lastRevision = rev;
      state.invalidatedRevision = null;
      state.invalidationReason = null;
      state.invalidationReasons = [];
      state.expiredReason = null;
      state.resnapshotRequiredReason = null;
      state.resnapshotMinRevision = null;
      state.needsResnapshot = false;
      return true;
    }

    if (envelope.kind === "invalidation") {
      if (state.epoch !== null && envelope.epoch !== state.epoch) {
        resetEpoch(envelope.epoch);
      } else if (state.epoch === null) {
        resetEpoch(envelope.epoch);
      } else if (rev < state.lastRevision) {
        return false;
      }
      const delta = envelope.delta;
      state.snapshot = null;
      if (delta.invalidate_all) {
        clearMarketView();
      } else {
        const changed = delta.changed_sections || [];
        if (changed.includes("spx_state")) {
          state.spxState = null;
        }
        if (changed.includes("spxw_ladder")) {
          state.spxwLadder = null;
        }
        if (changed.includes("spxw_plan")) {
          state.spxwPlan = null;
        }
      }
      if (delta.health !== null && delta.health !== undefined) {
        state.health = delta.health;
      }
      const reason = envelope.reason;
      if (rev > state.lastRevision || state.invalidationReason === null) {
        state.invalidationReason = reason;
        state.invalidationReasons = [reason];
        state.expiredReason = null;
      } else {
        if (!state.invalidationReasons.includes(reason)) {
          state.invalidationReasons = [...state.invalidationReasons, reason];
        }
        if (
          !(
            STORAGE_FAILURE_REASONS.has(state.invalidationReason) &&
            !STORAGE_FAILURE_REASONS.has(reason)
          )
        ) {
          state.invalidationReason = reason;
        }
      }
      state.lastRevision = rev;
      state.invalidatedRevision =
        state.invalidatedRevision === null
          ? rev
          : rev > state.invalidatedRevision
            ? rev
            : state.invalidatedRevision;
      return true;
    }

    if (envelope.kind === "expired") {
      if (state.epoch !== null && envelope.epoch !== state.epoch) {
        resetEpoch(envelope.epoch);
      } else if (state.epoch === null) {
        resetEpoch(envelope.epoch);
      } else if (rev < state.lastRevision) {
        return false;
      }
      clearMarketView();
      state.lastRevision = rev;
      state.invalidatedRevision =
        state.invalidatedRevision === null
          ? rev
          : rev > state.invalidatedRevision
            ? rev
            : state.invalidatedRevision;
      state.expiredReason = envelope.reason;
      return true;
    }

    // resnapshot_required
    if (envelope.epoch !== state.epoch) {
      resetEpoch(envelope.epoch);
      state.needsResnapshot = true;
      state.resnapshotMinRevision = rev;
      state.resnapshotRequiredReason = envelope.reason;
      return true;
    }
    if (rev < state.lastRevision) {
      return false;
    }
    if (
      state.resnapshotMinRevision !== null &&
      rev < state.resnapshotMinRevision
    ) {
      return false;
    }
    clearMarketView();
    state.needsResnapshot = true;
    state.resnapshotMinRevision =
      state.resnapshotMinRevision === null
        ? rev
        : rev > state.resnapshotMinRevision
          ? rev
          : state.resnapshotMinRevision;
    state.resnapshotRequiredReason = envelope.reason;
    return true;
  }

  return { state, apply };
}
/* CERES_V2_RECEIVER_END */"""

COCKPIT_HTML = (
    """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>CERES Offline V2 Cockpit Demo (Read-Only)</title>
<style>
  :root { color-scheme: dark; font-family: ui-monospace, SFMono-Regular, monospace; }
  body { margin: 1.5rem; background: #0d1117; color: #e6edf3; }
  h1 { font-size: 1.25rem; margin: 0 0 0.5rem; }
  .banner { padding: 0.5rem 0.75rem; border: 1px solid #30363d; margin-bottom: 1rem; }
  .grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
    gap: 0.75rem;
  }
  .card { border: 1px solid #30363d; padding: 0.75rem; background: #161b22; }
  .ok { border-color: #2ea043; }
  .cleared { border-color: #f85149; }
  button {
    padding: 0.45rem 0.8rem;
    background: #21262d;
    color: #e6edf3;
    border: 1px solid #30363d;
    cursor: pointer;
  }
  pre {
    max-height: 240px;
    overflow: auto;
    background: #010409;
    padding: 0.75rem;
    border: 1px solid #30363d;
  }
</style>
</head>
<body>
<h1>CERES Offline V2 Cockpit Demo — Advisory Only / Read-Only</h1>
<div class="banner" id="meta">Connecting...</div>
<div style="margin-bottom: 1rem;">
  <button id="reconnect-stale" type="button">Reconnect (stale revision)</button>
  <button id="self-check" type="button">Run Receiver Self-Check</button>
</div>
<div class="grid">
  <div class="card" id="card-health">
    <strong>Health / Sentinel</strong>
    <div id="val-health">—</div>
  </div>
  <div class="card" id="card-state">
    <strong>SPX State</strong>
    <div id="val-state">—</div>
  </div>
  <div class="card" id="card-ladder">
    <strong>SPXW Ladder</strong>
    <div id="val-ladder">—</div>
  </div>
  <div class="card" id="card-plan">
    <strong>SPXW Plan</strong>
    <div id="val-plan">—</div>
  </div>
</div>
<h2 style="font-size: 1rem; margin-top: 1rem;">Envelope Log</h2>
<pre id="log"></pre>
<h2 style="font-size: 1rem; margin-top: 1rem;">Receiver Self-Check</h2>
<pre id="parity-result">Not run</pre>
<script>
"""
    + _RECEIVER_JS
    + """
const receiver = createV2Receiver();
window.__ceresCreateV2Receiver = createV2Receiver;
window.__ceresReceiver = receiver;

let socket = null;
let lastStaleRevision = 0n;
const logLines = [];

function appendLog(text) {
  logLines.push(text);
  while (logLines.length > 40) logLines.shift();
  document.getElementById("log").textContent = logLines.join("\\n");
}

function renderSection(cardId, valId, sec) {
  const card = document.getElementById(cardId);
  const el = document.getElementById(valId);
  if (!sec) {
    card.className = "card cleared";
    const reason =
      receiver.state.invalidationReason ||
      receiver.state.resnapshotRequiredReason ||
      "cleared";
    el.textContent = "CLEARED (" + reason + ")";
    return;
  }
  card.className = sec.status === "ok" ? "card ok" : "card cleared";
  el.textContent =
    sec.status +
    (sec.generation ? " gen=" + sec.generation : "") +
    (sec.reason ? " (" + sec.reason + ")" : "");
}

function render() {
  const s = receiver.state;
  const minRev =
    s.resnapshotMinRevision === null ? "none" : s.resnapshotMinRevision.toString();
  document.getElementById("meta").textContent =
    "epoch=" + (s.epoch || "—") +
    " | last_revision=" + s.lastRevision.toString() +
    " | market_generation=" + (s.snapshot ? s.snapshot.market_generation : "—") +
    " | invalidation_reason=" + (s.invalidationReason || "none") +
    " | resnapshot_min_revision=" + minRev;
  document.getElementById("val-health").textContent =
    s.health ? s.health.sentinel : "—";
  renderSection("card-state", "val-state", s.spxState);
  renderSection("card-ladder", "val-ladder", s.spxwLadder);
  renderSection("card-plan", "val-plan", s.spxwPlan);
}

function connectWs(query) {
  if (socket) {
    socket.close();
    socket = null;
  }
  const scheme = window.location.protocol === "https:" ? "wss:" : "ws:";
  const url = scheme + "//" + window.location.host + "/v2/stream" + (query || "");
  socket = new WebSocket(url);
  socket.onmessage = (ev) => {
    const env = JSON.parse(ev.data);
    const accepted = receiver.apply(env);
    if (env.kind === "snapshot" && accepted && lastStaleRevision === 0n) {
      lastStaleRevision = BigInt(env.revision);
    }
    appendLog(
      (accepted ? "ACCEPT " : "REJECT ") +
      env.kind +
      " rev=" + env.revision +
      (env.reason ? " reason=" + env.reason : "") +
      (env.snapshot ? " gen=" + env.snapshot.market_generation : "")
    );
    render();
  };
  socket.onclose = () => {
    appendLog("WS closed");
  };
}

document.getElementById("reconnect-stale").addEventListener("click", () => {
  if (!receiver.state.epoch) return;
  const staleRev =
    lastStaleRevision < receiver.state.lastRevision
      ? lastStaleRevision
      : receiver.state.lastRevision > 0n
        ? receiver.state.lastRevision - 1n
        : 0n;
  const q =
    "?epoch=" + encodeURIComponent(receiver.state.epoch) +
    "&last_revision=" + encodeURIComponent(staleRev.toString());
  appendLog("Reconnecting with stale last_revision=" + staleRev.toString());
  connectWs(q);
});

function runReceiverSelfCheck() {
  const mkSnap = (epoch, rev, gen) => ({
    kind: "snapshot",
    epoch,
    revision: rev,
    snapshot: {
      epoch,
      revision: rev,
      market_generation: gen || "1",
      health: { sentinel: "GREEN" },
      spx_state: { status: "ok", generation: gen || "1" },
      spxw_ladder: { status: "ok", generation: gen || "1" },
      spxw_plan: { status: "ok", generation: gen || "1" },
    },
  });
  const mkInv = (epoch, rev, reason) => ({
    kind: "invalidation",
    epoch,
    revision: rev,
    reason,
    delta: {
      invalidate_all: true,
      changed_sections: ["spx_state", "spxw_ladder", "spxw_plan"],
      health: { sentinel: "RED" },
    },
  });
  const mkResnap = (epoch, rev, reason) => ({
    kind: "resnapshot_required",
    epoch,
    revision: rev,
    reason,
  });
  const eq = (cond, msg) => {
    if (!cond) throw new Error(msg);
  };

  // Trace 1: fallback then explicit storage invalidation + stale snapshots
  let rx = createV2Receiver();
  eq(rx.apply(mkSnap("e1", "10")) === true, "t1 snap10");
  eq(rx.apply(mkInv("e1", "11", "purpose-unauthorized")) === true, "t1 fb11");
  eq(rx.state.snapshot === null && rx.state.spxwPlan === null, "t1 cleared");
  eq(rx.state.invalidationReason === "purpose-unauthorized", "t1 reason fb");
  eq(rx.apply(mkInv("e1", "11", "provenance-unverified")) === true, "t1 exp11");
  eq(rx.state.invalidationReason === "provenance-unverified", "t1 reason exp");
  eq(rx.state.invalidationReasons.length === 2, "t1 reasons len");
  eq(rx.apply(mkSnap("e1", "11")) === false, "t1 reject snap11");
  eq(rx.apply(mkSnap("e1", "10")) === false, "t1 reject snap10");
  eq(rx.apply(mkInv("e1", "10", "sentinel-not-green")) === false, "t1 old inv");
  eq(rx.apply(mkSnap("e1", "12", "2")) === true, "t1 recover snap12");

  // Trace 2: explicit storage invalidation then fallback (sticky reason)
  rx = createV2Receiver();
  eq(rx.apply(mkSnap("e1", "10")) === true, "t2 snap10");
  eq(rx.apply(mkInv("e1", "11", "provenance-unverified")) === true, "t2 exp11");
  eq(rx.apply(mkInv("e1", "11", "purpose-unauthorized")) === true, "t2 fb11");
  eq(rx.state.invalidationReason === "provenance-unverified", "t2 sticky");
  eq(rx.apply(mkSnap("e1", "11")) === false, "t2 reject snap11");
  eq(rx.apply(mkSnap("e1", "12", "2")) === true, "t2 recover snap12");

  // Trace 3: resnapshot minimum revision + pending invalidations
  rx = createV2Receiver();
  eq(rx.apply(mkSnap("e1", "10")) === true, "t3 snap10");
  eq(rx.apply(mkResnap("e1", "12", "revision-gap")) === true, "t3 resnap12");
  eq(rx.apply(mkSnap("e1", "11")) === false, "t3 reject snap11");
  eq(rx.apply(mkInv("e1", "11", "provenance-unverified")) === true, "t3 inv11");
  eq(rx.apply(mkSnap("e1", "11")) === false, "t3 reject snap11b");
  eq(rx.apply(mkSnap("e1", "12", "2")) === true, "t3 accept snap12");
  eq(rx.apply(mkResnap("e1", "14", "slow-subscriber-overflow")) === true, "t3 r14");
  eq(rx.apply(mkInv("e1", "14", "evidence-superseded")) === true, "t3 inv14");
  eq(rx.apply(mkSnap("e1", "14", "3")) === false, "t3 reject snap14");
  eq(rx.apply(mkSnap("e1", "15", "3")) === true, "t3 accept snap15");

  // Trace 4: BigInt precision (> 2^53 - 1) and epoch change
  rx = createV2Receiver();
  const hiA = "9007199254740993";
  const hiB = "9007199254740994";
  eq(rx.apply(mkSnap("e1", hiA)) === true, "t4 hiA");
  eq(rx.apply(mkInv("e1", hiB, "provenance-unverified")) === true, "t4 hiB");
  eq(rx.apply(mkSnap("e1", hiA)) === false, "t4 reject hiA");
  eq(rx.apply(mkResnap("e2", "1", "epoch-changed")) === true, "t4 epoch");
  eq(rx.apply(mkSnap("e2", "1", "1")) === true, "t4 e2 snap1");
  return "PASS (4/4 traces)";
}

document.getElementById("self-check").addEventListener("click", () => {
  const out = document.getElementById("parity-result");
  try {
    out.textContent = runReceiverSelfCheck();
  } catch (err) {
    out.textContent = "FAIL: " + String(err);
  }
});

(async () => {
  try {
    const resp = await fetch("/v2/view", { credentials: "same-origin" });
    if (!resp.ok) {
      appendLog("GET /v2/view returned HTTP " + resp.status);
      return;
    }
    const env = await resp.json();
    receiver.apply(env);
    if (env.kind === "snapshot") {
      lastStaleRevision = BigInt(env.revision);
    }
    appendLog("HTTP GET /v2/view rev=" + env.revision + " kind=" + env.kind);
    render();
  } catch (err) {
    appendLog("HTTP error: " + String(err));
  }
  connectWs("");
})();
</script>
</body>
</html>
"""
)


def extract_browser_receiver_js() -> str:
    """Return the exact JavaScript receiver embedded inside ``COCKPIT_HTML``."""
    start = COCKPIT_HTML.index(_RECEIVER_START)
    end = COCKPIT_HTML.index(_RECEIVER_END) + len(_RECEIVER_END)
    return COCKPIT_HTML[start:end]


class _DemoClock:
    def __init__(self, start_ns: int = DEMO_START_NS) -> None:
        self.value = start_ns

    def __call__(self) -> int:
        return self.value


def _synthetic_entitlements() -> EntitlementRegistry:
    live = ProviderEntitlement.model_validate(
        {
            "schema_version": "1.0.0",
            "source": _LIVE_SOURCE,
            "entitlement_policy": _LIVE_POLICY,
            "data_classification": "normalized",
            "delivery_mode": "live",
            "delay_seconds": 0,
            "storage_right": "allowed",
            "display_right": "allowed",
            "retention_right": "allowed",
            "retention_days": 30,
            "redistribution_right": "denied",
            "provider_payload_right": "denied",
            "rate_limits": ("synthetic-only",),
            "live_history_schema_consistent": "yes",
            "verification_status": "verified",
            "evidence_refs": ("synthetic:v2-demo-live",),
            "reviewed_at_utc": DEMO_OPEN_NS - 86400 * _SECOND,
            "expires_at_utc": DEMO_CLOSE_NS + 7 * 86400 * _SECOND,
        }
    )
    rate = ProviderEntitlement.model_validate(
        {
            "schema_version": "1.0.0",
            "source": _RATE_SOURCE,
            "entitlement_policy": _RATE_POLICY,
            "data_classification": "normalized",
            "delivery_mode": "historical",
            "delay_seconds": 0,
            "storage_right": "allowed",
            "display_right": "allowed",
            "retention_right": "allowed",
            "retention_days": 30,
            "redistribution_right": "denied",
            "provider_payload_right": "denied",
            "rate_limits": ("synthetic-only",),
            "live_history_schema_consistent": "yes",
            "verification_status": "verified",
            "evidence_refs": ("synthetic:v2-demo-rate",),
            "reviewed_at_utc": DEMO_OPEN_NS - 7 * 86400 * _SECOND,
            "expires_at_utc": DEMO_CLOSE_NS + 7 * 86400 * _SECOND,
        }
    )
    return EntitlementRegistry(schema_version="1.0.0", records=(live, rate))


def _synthetic_purpose_policy(ents: EntitlementRegistry) -> PurposePolicyExtension:
    grants: list[PurposeGrant] = []
    for row in ents.records:
        for purpose, artifact in (
            ("derived_use", "derived"),
            ("local_compute", "normalized"),
        ):
            grants.append(
                PurposeGrant(
                    schema_version="2.1.0",
                    source=row.source,
                    entitlement_policy=row.entitlement_policy,
                    purpose=purpose,
                    artifact_classes=(artifact,),
                    decision="allowed",
                    verification_status="verified",
                    evidence_refs=row.evidence_refs,
                    reviewed_at_utc=row.reviewed_at_utc,
                    expires_at_utc=row.expires_at_utc,
                )
            )
    return PurposePolicyExtension(
        schema_version="2.1.0",
        grants=tuple(grants),
    )


def _timestamp_contract(source: str, record_type: str) -> ProviderTimestampContract:
    return ProviderTimestampContract.model_validate(
        {
            "schema_version": "1.0.0",
            "contract_id": f"timestamp:{source}-{record_type}",
            "source": source,
            "record_type": record_type,
            "mappings": (
                {
                    "schema_version": "1.0.0",
                    "canonical_field": "event_time_utc",
                    "mapping_kind": "source-field",
                    "source_field": "ts_event",
                    "meaning": "Synthetic event timestamp.",
                    "precision": "nanosecond",
                    "timezone": "UTC",
                },
                {
                    "schema_version": "1.0.0",
                    "canonical_field": "provider_time_utc",
                    "mapping_kind": "source-field",
                    "source_field": "ts_publish",
                    "meaning": "Synthetic provider timestamp.",
                    "precision": "nanosecond",
                    "timezone": "UTC",
                },
                {
                    "schema_version": "1.0.0",
                    "canonical_field": "received_time_utc",
                    "mapping_kind": "system-receipt",
                    "source_field": None,
                    "meaning": "Synthetic receipt timestamp.",
                    "precision": "nanosecond",
                    "timezone": "UTC",
                },
                {
                    "schema_version": "1.0.0",
                    "canonical_field": "available_time_utc",
                    "mapping_kind": "source-field",
                    "source_field": "ts_publish",
                    "meaning": "Synthetic availability timestamp.",
                    "precision": "nanosecond",
                    "timezone": "UTC",
                },
            ),
            "strict_replay_eligible": True,
            "unknown_intraday_availability": "exclude-from-strict-replay",
            "verification_status": "owner-confirmed",
            "evidence_refs": ("synthetic:v2-demo-timestamp",),
            "reviewed_at_utc": DEMO_OPEN_NS - 7 * 86400 * _SECOND,
            "expires_at_utc": DEMO_CLOSE_NS + 7 * 86400 * _SECOND,
        }
    )


def _streams() -> SpxwPlanStreams:
    return SpxwPlanStreams(
        option_quotes=PlanStreamSpec(
            source=_LIVE_SOURCE,
            record_type="option-quote",
            timestamp_contract=_timestamp_contract(_LIVE_SOURCE, "option-quote"),
        ),
        spot=PlanStreamSpec(
            source=_LIVE_SOURCE,
            record_type="index-level",
            timestamp_contract=_timestamp_contract(_LIVE_SOURCE, "index-level"),
        ),
        rate=PlanStreamSpec(
            source=_RATE_SOURCE,
            record_type="rate",
            timestamp_contract=_timestamp_contract(_RATE_SOURCE, "rate"),
        ),
        bars=PlanStreamSpec(
            source=_LIVE_SOURCE,
            record_type="bar",
            timestamp_contract=_timestamp_contract(_LIVE_SOURCE, "bar"),
        ),
    )


def _recovery(dep_id: str, ts: int, wm: int, fp: str) -> RecoveryEvidence:
    return RecoveryEvidence(
        schema_version="1.0.0",
        dependency_id=dep_id,
        reconnect_time_utc=ts - 1,
        reconnect_evidence_refs=("synthetic:reconnect",),
        baseline_kind="verified-backfill",
        baseline_verified=True,
        baseline_evidence_refs=("synthetic:backfill",),
        reconciliation_complete=True,
        reconciliation_evidence_refs=("synthetic:reconciliation",),
        reconciliation_fingerprint=compute_recovery_fingerprint(
            dep_id, "reconciliation", wm, fp
        ),
        observed_watermark=wm,
        expected_watermark=wm,
        watermark_evidence_refs=("synthetic:watermark",),
        watermark_fingerprint=compute_recovery_fingerprint(dep_id, "watermark", wm, fp),
    )


def _sentinel_factory(context: ReplayEvaluationContext) -> SentinelEvaluationRequest:
    event = context.event
    available = event.available_time_utc
    obs = FeedObservation(
        schema_version="1.0.0",
        event_id=event.event_id,
        correlation_id=event.correlation_id,
        source_symbol=event.source_symbol,
        mapped_canonical_symbol=event.canonical_symbol,
        event_time_utc=event.event_time_utc,
        provider_time_utc=event.provider_time_utc,
        received_time_utc=event.received_time_utc,
        available_time_utc=available,
        sequence_number=event.sequence_number,
        source_watermark=event.sequence_number,
        revision=context.storage_record.revision,
        correction=False,
        supersedes_event_id=None,
        bid="10.00",
        ask="10.10",
        bid_size="2",
        ask_size="3",
        evidence_refs=("synthetic:quote",),
    )
    feed_dep_id = f"dependency:feed-{event.canonical_symbol}-{event.source_symbol}"
    session_dep_id = f"dependency:session-{event.canonical_symbol}"
    feed = FeedDependencySignal(
        schema_version="1.0.0",
        dependency_id=feed_dep_id,
        source=event.source,
        canonical_symbol=event.canonical_symbol,
        source_time_utc=available - 1,
        evaluation_time_utc=available,
        connection_state="connected",
        last_heartbeat_time_utc=available - 1,
        source_watermark=event.sequence_number,
        observations=(obs,),
        reference_quotes=(),
        symbol_map_failure=None,
        evidence_refs=("synthetic:feed",),
    )
    required = [
        DependencyRequirement(
            schema_version="1.0.0",
            dependency_id=feed_dep_id,
            kind="provider-feed",
            source=event.source,
            canonical_symbol=event.canonical_symbol,
            expected_source_symbols=(event.source_symbol,),
            expected_watermark_source="provider",
            expected_watermark=event.sequence_number,
            evidence_refs=("synthetic:feed-req",),
        )
    ]
    prev_ids = {h.dependency_id for h in context.previous_dependency_health}
    recovery: list[RecoveryEvidence] = []
    if feed_dep_id not in prev_ids:
        recovery.append(
            _recovery(
                feed_dep_id,
                available,
                event.sequence_number,
                hashlib.sha256(feed.model_dump_json().encode("utf-8")).hexdigest(),
            )
        )
    sessions = ()
    if context.storage_record.record_type != "rate":
        session = session_signal(
            dependency_id=session_dep_id,
            source="registry",
            canonical_symbol=event.canonical_symbol,
            registry=context.registry,
            evaluation_time_utc=available,
        )
        assert session.source_watermark is not None
        required.append(
            DependencyRequirement(
                schema_version="1.0.0",
                dependency_id=session_dep_id,
                kind="session",
                source="registry",
                canonical_symbol=event.canonical_symbol,
                allowed_open_sessions=("rth", "gth", "curb"),
                evidence_refs=("synthetic:session-req",),
            )
        )
        sessions = (session,)
        if session_dep_id not in prev_ids:
            recovery.append(
                _recovery(
                    session_dep_id,
                    available,
                    session.source_watermark,
                    hashlib.sha256(
                        session.model_dump_json().encode("utf-8")
                    ).hexdigest(),
                )
            )
    return SentinelEvaluationRequest(
        schema_version="1.0.0",
        evaluation_id=f"evaluation:{context.order_index}",
        correlation_id=event.correlation_id,
        code_version=context.code_version,
        evaluation_time_utc=available,
        configuration=SentinelConfiguration(
            schema_version="1.0.0",
            configuration_id="configuration:v2-demo",
            required_dependencies=tuple(required),
            thresholds=SentinelThresholds(
                schema_version="1.0.0",
                heartbeat_timeout_ns=300 * _SECOND,
                quote_staleness_ns=300 * _SECOND,
                clock_drift_limit_ns=60 * _SECOND,
                feed_delay_limit_ns=60 * _SECOND,
                event_time_gap_limit_ns=86400 * _SECOND,
                sequence_gap_limit=100,
                cross_source_disagreement_limit="0.10",
                queue_depth_limit=100,
                minimum_disk_free_bytes=0,
            ),
            amber_certainty_multiplier="0.5",
        ),
        feed_signals=(feed,),
        session_signals=sessions,
        previous_health=(),
        recovery_evidence=tuple(recovery),
    )


def _make_record(
    body: Bar | OptionQuoteObservation | IndexLevelObservation | RateObservation,
    record_type: str,
    canonical_symbol: str,
    source: str,
    policy: str,
    event_time_utc: int,
    sequence_number: int,
    corr: str,
    available_time_utc: int | None = None,
) -> StorageRecord:
    raw = body.model_dump_json()
    record_id = body.bar_id if isinstance(body, Bar) else body.record_id
    eff_event_type: Literal["quote", "bar", "macro"] = "quote"
    if record_type == "bar":
        eff_event_type = "bar"
    elif record_type == "rate":
        eff_event_type = "macro"
    avail = event_time_utc + 2 if available_time_utc is None else available_time_utc
    event = MarketEvent(
        schema_version="1.0.0",
        event_id=record_id,
        correlation_id=corr,
        event_type=eff_event_type,
        source=source,
        source_symbol=canonical_symbol,
        canonical_symbol=canonical_symbol,
        event_time_utc=event_time_utc,
        provider_time_utc=event_time_utc + 1,
        received_time_utc=event_time_utc + 2,
        available_time_utc=avail,
        sequence_number=sequence_number,
        quality_state="green",
        entitlement_policy=policy,
    )
    return StorageRecord(
        schema_version="1.0.0",
        storage_layer="silver",
        data_classification="normalized",
        source=source,
        record_type=record_type,
        record_id=record_id,
        correlation_id=corr,
        source_symbol=canonical_symbol,
        canonical_symbol=canonical_symbol,
        sequence_number=sequence_number,
        revision=0,
        event_time_utc=event_time_utc,
        provider_time_utc=event_time_utc + 1,
        received_time_utc=event_time_utc + 2,
        available_time_utc=avail,
        entitlement_policy=policy,
        payload_json=event.model_dump_json(),
        value_body_json=raw,
        value_body_sha256=value_body_digest(raw),
    )


def _quote_pair(valuation_ns: int) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    registry = load_registry()
    found = resolve_spxw_zero_dte(registry, valuation_ns)
    assert isinstance(found, tuple)
    _, expiry = found
    tte = years_between_utc_ns(valuation_ns, expiry)
    discount = math.exp(-float(_RATE) * tte)
    forward = float(_SPOT) * math.exp(float(_RATE) * tte)
    call_solved = price_european(
        "call",
        forward=forward,
        strike=float(_STRIKE),
        discount_factor=discount,
        volatility=0.20,
        tte_years=tte,
    )
    put_solved = price_european(
        "put",
        forward=forward,
        strike=float(_STRIKE),
        discount_factor=discount,
        volatility=0.20,
        tte_years=tte,
    )
    assert call_solved.price is not None and put_solved.price is not None
    c_mid = exact_from_float(call_solved.price)
    p_mid = exact_from_float(put_solved.price)
    c_half = min(Decimal("0.20"), c_mid / Decimal("4"))
    p_half = min(Decimal("0.20"), p_mid / Decimal("4"))
    return c_mid - c_half, c_mid + c_half, p_mid - p_half, p_mid + p_half


def _price(val: Decimal) -> PriceValue:
    return PriceValue(
        schema_version="1.0.0",
        value=val,
        tick_size=Decimal("1"),
        multiplier=Decimal("1"),
        currency="USD",
    )


def _write_synthetic_silver(
    root: Path,
    ents: EntitlementRegistry,
    *,
    quote_time_utc: int,
    seq_offset: int,
    bid_shift: Decimal,
    corr_suffix: str,
    include_bars: bool,
    bar_count: int = 18,
) -> None:
    registry = load_registry()
    found = resolve_spxw_zero_dte(registry, quote_time_utc)
    assert isinstance(found, tuple)
    day_iso = found[0].isoformat()
    c_bid, c_ask, p_bid, p_ask = _quote_pair(quote_time_utc)
    c_bid += bid_shift
    c_ask += bid_shift
    p_bid += bid_shift
    p_ask += bid_shift
    corr = f"corr:v2-demo-{corr_suffix}"

    call_body = OptionQuoteObservation(
        schema_version="1.0.0",
        record_id=f"event:call-{corr_suffix}",
        revision=0,
        canonical_symbol="SPXW",
        option_right="call",
        strike=_STRIKE,
        expiration_date=day_iso,
        bid=c_bid,
        ask=c_ask,
        bid_size=Decimal("5"),
        ask_size=Decimal("10"),
        session_volume=Decimal("100"),
    )
    put_body = OptionQuoteObservation(
        schema_version="1.0.0",
        record_id=f"event:put-{corr_suffix}",
        revision=0,
        canonical_symbol="SPXW",
        option_right="put",
        strike=_STRIKE,
        expiration_date=day_iso,
        bid=p_bid,
        ask=p_ask,
        bid_size=Decimal("5"),
        ask_size=Decimal("10"),
        session_volume=Decimal("100"),
    )
    spot_body = IndexLevelObservation(
        schema_version="1.0.0",
        record_id=f"event:spot-{corr_suffix}",
        revision=0,
        canonical_symbol="SPX",
        level=_SPOT,
    )
    rate_body = RateObservation(
        schema_version="1.0.0",
        record_id=f"event:rate-{corr_suffix}",
        revision=0,
        canonical_symbol="USD",
        rate_id="rate:usd",
        value=_RATE,
        convention=RATE_CONVENTION,
    )

    opt_recs = (
        _make_record(
            call_body,
            "option-quote",
            "SPXW",
            _LIVE_SOURCE,
            _LIVE_POLICY,
            quote_time_utc,
            seq_offset + 1,
            corr,
            quote_time_utc + 2,
        ),
        _make_record(
            put_body,
            "option-quote",
            "SPXW",
            _LIVE_SOURCE,
            _LIVE_POLICY,
            quote_time_utc,
            seq_offset + 2,
            corr,
            quote_time_utc + 3,
        ),
    )
    spot_recs = (
        _make_record(
            spot_body,
            "index-level",
            "SPX",
            _LIVE_SOURCE,
            _LIVE_POLICY,
            quote_time_utc,
            bar_count + 10 + (seq_offset // 2),
            corr,
        ),
    )
    rate_ts = DEMO_OPEN_NS - 86400 * _SECOND
    rate_recs = (
        _make_record(
            rate_body,
            "rate",
            "USD",
            _RATE_SOURCE,
            _RATE_POLICY,
            rate_ts,
            seq_offset + 1,
            corr,
        ),
    )
    bar_recs: list[StorageRecord] = []
    if include_bars:
        for index in range(bar_count):
            start = DEMO_OPEN_NS + index * _BAR_NS
            end = start + _BAR_NS
            low = Decimal("4992") + Decimal(index % 4)
            bar = Bar(
                schema_version="1.0.0",
                bar_id=f"bar:{index}",
                instrument_id="instrument:spx",
                start_time_utc=start,
                end_time_utc=end,
                event_time_utc=end,
                received_time_utc=end,
                available_time_utc=end + 2,
                open=_price(low + Decimal("2")),
                high=_price(low + Decimal("14")),
                low=_price(low),
                close=_price(low + Decimal("6")),
                volume=Decimal("1000"),
                source=_LIVE_SOURCE,
                sequence_number=index + 1,
            )
            bar_recs.append(
                _make_record(
                    bar,
                    "bar",
                    "SPX",
                    _LIVE_SOURCE,
                    _LIVE_POLICY,
                    end,
                    index + 1,
                    corr,
                )
            )
    with ParquetSegmentStorage(root) as storage:
        if bar_recs:
            storage.write_segment(
                tuple(bar_recs), ents, max(r.available_time_utc for r in bar_recs)
            )
            storage.write_segment(rate_recs, ents, rate_ts + 2)
        storage.write_segment(spot_recs, ents, quote_time_utc + 2)
        storage.write_segment(opt_recs, ents, quote_time_utc + 3)


def _make_replay_engine() -> ReplayEngine:
    auth = ReplayCheckpointAuthenticator(
        hashlib.sha256(b"ceres-v2-demo-checkpoint-key").digest()
    )
    return ReplayEngine(
        registry=load_registry(),
        code_version=_CODE_VERSION,
        checkpoint_authenticator=auth,
    )


def _pick_ephemeral_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _extract_cookie_value(set_cookie: str, name: str) -> str:
    for part in set_cookie.split(";"):
        key, sep, value = part.partition("=")
        if sep and key.strip() == name:
            return value.strip()
    raise AssertionError(f"cookie {name!r} missing from Set-Cookie header")


@dataclass(frozen=True)
class HeadlessDemoResult:
    invalidation_mode: InvalidationMode
    epoch: str
    initial_revision: int
    initial_generation: str
    initial_records_sha256: str | None
    update_revision: int
    update_generation: str
    update_records_sha256: str | None
    invalidation_revision: int
    invalidation_reason: str
    reconnect_stale_revision: int
    resnapshot_revision: int
    resnapshot_reason: str
    recovery_revision: int
    recovery_generation: str
    recovery_sentinel: str


class OfflineCockpitDemo:
    """In-process synthetic v2 cockpit server and timeline controller."""

    def __init__(self, *, port: int, allowed_origin: str | None = None) -> None:
        self.port = port
        self.origin = allowed_origin or f"http://127.0.0.1:{port}"
        self._tmpdir = tempfile.TemporaryDirectory(prefix="ceres_v2_demo_")
        self._root_counter = 1
        self.silver_root = Path(self._tmpdir.name) / f"silver_{self._root_counter}"
        self.clock = _DemoClock(DEMO_START_NS)
        self.ents = _synthetic_entitlements()
        self.policy = _synthetic_purpose_policy(self.ents)
        self.store = BridgeStore(
            entitlements=self.ents,
            purpose_policy=self.policy,
            clock=self.clock,
            epoch=f"epoch:v2-demo-{secrets.token_hex(4)}",
            storage_probe_interval_ns=0,
        )
        self.store.set_registry(load_registry())
        self.store.set_sentinel("GREEN")
        self.store.set_watchdog(
            WatchdogObservation(
                as_of_ts=self.clock.value,
                monitoring_available=True,
                code_version=_CODE_VERSION,
                alert_id="watchdog:v2-demo",
            ),
            WatchdogConfig(
                heartbeat_stale_after_ns=60 * _SECOND,
                heartbeat_dead_after_ns=120 * _SECOND,
                feed_stale_after_ns=60 * _SECOND,
            ),
        )
        self.session = LoopbackSessionConfig(
            allowed_origin=self.origin,
            session_token=secrets.token_urlsafe(32),
            bootstrap_code=secrets.token_urlsafe(32),
            bootstrap_ttl_s=300.0,
            launch_redirect_path="/",
        )
        self.app = create_app(
            {},
            store=self.store,
            v2_session=self.session,
            v2_recheck_interval_s=0.05,
        )

        @self.app.get("/")
        def cockpit_index() -> HTMLResponse:
            return HTMLResponse(
                COCKPIT_HTML,
                headers={"Cache-Control": "no-store"},
            )

    def close(self) -> None:
        self._tmpdir.cleanup()

    def _publish_current_root(self) -> None:
        reader = DuckDBHistoryReader(StorageLayout(self.silver_root))
        publish_spxw_view_bundle(
            self.store,
            reader=reader,
            replay_engine=_make_replay_engine(),
            streams=_streams(),
            sentinel_request_factory=_sentinel_factory,
            as_of_utc=self.clock.value,
            right="call",
        )

    def publish_initial_batch(self) -> None:
        _write_synthetic_silver(
            self.silver_root,
            self.ents,
            quote_time_utc=self.clock.value - 10,
            seq_offset=0,
            bid_shift=Decimal("0"),
            corr_suffix="1",
            include_bars=True,
        )
        self._publish_current_root()

    def publish_coherent_update(self) -> None:
        self.clock.value += 10 * _SECOND
        self._root_counter += 1
        self.silver_root = Path(self._tmpdir.name) / f"silver_{self._root_counter}"
        _write_synthetic_silver(
            self.silver_root,
            self.ents,
            quote_time_utc=self.clock.value - 10,
            seq_offset=2,
            bid_shift=Decimal("0.50"),
            corr_suffix="2",
            include_bars=True,
        )
        self._publish_current_root()

    def trigger_invalidation(self, mode: InvalidationMode = "sentinel") -> str:
        if mode == "sentinel":
            self.store.set_sentinel("RED")
            return "sentinel-not-green"
        # Drain any in-flight non-blocking probe on the clean batch before corrupting.
        self.store.probe_active_plan_storage(blocking=True)
        parquet_files = sorted(self.silver_root.rglob("*.parquet"))
        assert parquet_files, "expected synthetic parquet segments"
        parquet_files[0].write_bytes(b"corrupt-demo-segment")
        issue = self.store.probe_active_plan_storage(blocking=True)
        assert issue == "provenance-unverified"
        return issue

    def restore_and_publish_recovery(self, mode: InvalidationMode = "sentinel") -> None:
        # Always restore Sentinel GREEN before publishing the recovery batch.
        self.store.set_sentinel("GREEN")
        self.clock.value += 10 * _SECOND
        self._root_counter += 1
        self.silver_root = Path(self._tmpdir.name) / f"silver_{self._root_counter}"
        _write_synthetic_silver(
            self.silver_root,
            self.ents,
            quote_time_utc=self.clock.value - 10,
            seq_offset=4,
            bid_shift=Decimal("1.00"),
            corr_suffix="3",
            include_bars=True,
        )
        self._publish_current_root()


def run_headless_demo(
    *,
    invalidation: InvalidationMode = "sentinel",
    emit_summary: bool = True,
) -> HeadlessDemoResult:
    """Run the full offline demo against a live loopback server without sleeps."""
    port = _pick_ephemeral_port()
    demo = OfflineCockpitDemo(port=port)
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
        assert server.started, "demo uvicorn server failed to start"

        async def _drive() -> HeadlessDemoResult:
            # 1. Verify /v2/view fails closed without cookie, then launch cookie flow.
            with httpx.Client(
                base_url=demo.origin, follow_redirects=False, timeout=5.0
            ) as client:
                assert client.get("/v2/view").status_code == 403
                html_resp = client.get("/")
                assert html_resp.status_code == 200
                assert _RECEIVER_START in html_resp.text
                launch_resp = client.get(
                    "/v2/session/launch",
                    params={"code": demo.session.bootstrap_code},
                )
                assert launch_resp.status_code == 303
                assert launch_resp.headers["location"] == "/"
                assert "HttpOnly" in launch_resp.headers["set-cookie"]
                cookie_val = _extract_cookie_value(
                    launch_resp.headers["set-cookie"], "ceres_v2_session"
                )
                # Bootstrap code is single-use.
                reuse_resp = client.get(
                    "/v2/session/launch",
                    params={"code": demo.session.bootstrap_code},
                )
                assert reuse_resp.status_code == 403
                cookie_header = f"ceres_v2_session={cookie_val}"
                view_resp = client.get("/v2/view", headers={"Cookie": cookie_header})
                assert view_resp.status_code == 200

            ws_headers = {"Cookie": cookie_header}
            receiver = V2StreamReceiver()

            # 2. Initial snapshot -> coherent update -> invalidation (synchronized).
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v2/stream",
                origin=demo.origin,
                additional_headers=ws_headers,
            ) as ws:
                initial_env = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=5.0)
                )
                assert receiver.apply(initial_env) is True
                assert initial_env.kind == "snapshot"
                assert initial_env.snapshot is not None
                assert receiver.spx_state is not None
                assert receiver.spx_state.status == "ok"
                assert receiver.spxw_ladder is not None
                assert receiver.spxw_ladder.status == "ok"
                assert receiver.spxw_plan is not None
                assert receiver.spxw_plan.status == "ok"
                init_sha = initial_env.snapshot.evidence.records_sha256
                init_gen = initial_env.snapshot.market_generation
                init_rev = int(initial_env.revision)

                # Trigger coherent update only AFTER client received initial snapshot.
                demo.publish_coherent_update()
                update_env = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=5.0)
                )
                assert receiver.apply(update_env) is True
                assert update_env.kind == "snapshot"
                assert update_env.snapshot is not None
                assert receiver.spx_state is not None
                assert receiver.spx_state.status == "ok"
                assert receiver.spxw_ladder is not None
                assert receiver.spxw_ladder.status == "ok"
                assert receiver.spxw_plan is not None
                assert receiver.spxw_plan.status == "ok"
                upd_sha = update_env.snapshot.evidence.records_sha256
                upd_gen = update_env.snapshot.market_generation
                upd_rev = int(update_env.revision)
                assert int(upd_gen) > int(init_gen)
                assert upd_rev > init_rev
                assert upd_sha != init_sha

                # Trigger invalidation only AFTER client received coherent update.
                expected_reason = demo.trigger_invalidation(invalidation)
                inv_env = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=5.0)
                )
                assert receiver.apply(inv_env) is True
                assert inv_env.kind == "invalidation"
                assert inv_env.reason == expected_reason
                assert receiver.snapshot is None
                assert receiver.spx_state is None
                assert receiver.spxw_ladder is None
                assert receiver.spxw_plan is None
                assert receiver.invalidation_reason == expected_reason
                inv_rev = int(inv_env.revision)
                stale_rev = receiver.last_revision

            # 3. Restore GREEN, publish recovery batch, reconnect with stale revision.
            demo.restore_and_publish_recovery(invalidation)
            reconnect_url = (
                f"ws://127.0.0.1:{port}/v2/stream"
                f"?epoch={demo.store.epoch}&last_revision={stale_rev}"
            )
            async with websockets.connect(
                reconnect_url,
                origin=demo.origin,
                additional_headers=ws_headers,
            ) as ws:
                resnap_env = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=5.0)
                )
                assert resnap_env.kind == "resnapshot_required"
                assert resnap_env.reason == "revision-gap"
                assert receiver.apply(resnap_env) is True
                assert receiver.needs_resnapshot is True
                assert receiver.resnapshot_min_revision == int(resnap_env.revision)

                recovery_env = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=5.0)
                )
                assert recovery_env.kind == "snapshot"
                assert recovery_env.snapshot is not None
                assert receiver.apply(recovery_env) is True
                assert receiver.needs_resnapshot is False
                assert receiver.resnapshot_min_revision is None
                assert receiver.invalidation_reason is None
                assert receiver.spx_state is not None
                assert receiver.spx_state.status == "ok"
                assert receiver.spxw_ladder is not None
                assert receiver.spxw_ladder.status == "ok"
                assert receiver.spxw_plan is not None
                assert receiver.spxw_plan.status == "ok"
                assert recovery_env.snapshot.health.sentinel == "GREEN"
                assert int(recovery_env.snapshot.market_generation) > int(upd_gen)

            return HeadlessDemoResult(
                invalidation_mode=invalidation,
                epoch=demo.store.epoch,
                initial_revision=init_rev,
                initial_generation=init_gen,
                initial_records_sha256=init_sha,
                update_revision=upd_rev,
                update_generation=upd_gen,
                update_records_sha256=upd_sha,
                invalidation_revision=inv_rev,
                invalidation_reason=expected_reason,
                reconnect_stale_revision=stale_rev,
                resnapshot_revision=int(resnap_env.revision),
                resnapshot_reason=str(resnap_env.reason),
                recovery_revision=int(recovery_env.revision),
                recovery_generation=recovery_env.snapshot.market_generation,
                recovery_sentinel=recovery_env.snapshot.health.sentinel,
            )

        result = asyncio.run(_drive())
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)
        demo.close()

    if emit_summary:
        print(
            f"[1/4] initial snapshot: rev={result.initial_revision} "
            f"gen={result.initial_generation} ok"
        )
        print(
            f"[2/4] coherent update: rev={result.update_revision} "
            f"gen={result.update_generation} sha_changed=True"
        )
        print(
            f"[3/4] invalidation ({result.invalidation_mode}): "
            f"rev={result.invalidation_revision} reason={result.invalidation_reason} "
            "view_cleared=True"
        )
        print(
            f"[4/4] reconnect recovery: stale_rev={result.reconnect_stale_revision} "
            f"resnapshot_rev={result.resnapshot_revision} "
            f"reason={result.resnapshot_reason} -> "
            f"recovery_rev={result.recovery_revision} "
            f"gen={result.recovery_generation} sentinel={result.recovery_sentinel}"
        )
    return result


def _run_interactive_demo(
    *,
    port: int,
    invalidation: InvalidationMode,
    step_delay_s: float | None,
    allowed_origin: str | None = None,
) -> int:
    demo = OfflineCockpitDemo(port=port, allowed_origin=allowed_origin)
    demo.publish_initial_batch()
    server = uvicorn.Server(
        uvicorn.Config(demo.app, host="127.0.0.1", port=port, log_level="warning")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.02)
        assert server.started, "demo uvicorn server failed to start"

        launch_url = (
            f"{demo.origin}/v2/session/launch?code={demo.session.bootstrap_code}"
        )
        print("CERES Offline V2 Cockpit Demo (advisory-only, synthetic data)")
        print(f"Open this one-time URL in your browser:\n  {launch_url}\n")

        def _wait_for_first_ws_client() -> None:
            print("Waiting for browser WebSocket connection before advancing steps...")
            while True:
                with demo.store._lock:
                    connected = len(demo.store._v2_subscribers) > 0
                if connected:
                    break
                time.sleep(0.1)

        def _wait_step(label: str) -> None:
            if step_delay_s is None:
                input(f"Press Enter to {label}...")
            else:
                print(f"Waiting {step_delay_s:.1f}s before: {label}")
                time.sleep(step_delay_s)

        if step_delay_s is not None:
            _wait_for_first_ws_client()

        _wait_step("publish coherent update (batch 2)")
        demo.publish_coherent_update()
        print("Published coherent update (market_generation advanced).")

        _wait_step(f"trigger {invalidation} invalidation")
        reason = demo.trigger_invalidation(invalidation)
        print(f"Triggered invalidation: {reason}.")

        _wait_step("restore Sentinel GREEN and publish recovery batch (batch 3)")
        demo.restore_and_publish_recovery(invalidation)
        print("Restored Sentinel GREEN and published recovery batch.")
        print(
            "Server remains running; click 'Reconnect (stale revision)' in the "
            "browser or press Ctrl-C to stop."
        )
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nStopping offline demo server.")
        return 0
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)
        demo.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the offline CERES V2 cockpit demo with synthetic data."
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8765,
        help="Loopback port for interactive browser mode (default: 8765).",
    )
    parser.add_argument(
        "--invalidation",
        choices=("sentinel", "storage"),
        default="sentinel",
        help="Invalidation mode for step 3 (default: sentinel).",
    )
    parser.add_argument(
        "--step-delay",
        type=float,
        default=None,
        help="Seconds between interactive steps (default: wait for Enter).",
    )
    parser.add_argument(
        "--allowed-origin",
        default=None,
        help=(
            "Exact allowed browser origin (e.g. http://127.0.0.1:5173 when "
            "proxied through Vite with changeOrigin: false)."
        ),
    )
    parser.add_argument(
        "--headless",
        action="store_true",
        help="Run synchronized terminal verification and exit (no launch URL printed).",
    )
    args = parser.parse_args(argv)
    if args.headless:
        run_headless_demo(invalidation=args.invalidation, emit_summary=True)
        return 0
    return _run_interactive_demo(
        port=args.port,
        invalidation=args.invalidation,
        step_delay_s=args.step_delay,
        allowed_origin=args.allowed_origin,
    )


if __name__ == "__main__":
    if shutil.which("python3") is None and sys.executable is None:
        raise RuntimeError("Python interpreter unavailable")
    raise SystemExit(main())

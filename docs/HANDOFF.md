# CERES QNT0 Handoff

## V2.1 Task 2 — Purpose-Based Data Authorization and Source Audit (merged to `main` as PR #41, `7f16a02`)

- **Branch:** `main` (`b2028298a3e3658ef0e8479ce81db40a87a7e51a` after PR #43 merge)
- **Base SHA:** `a40c7bc9737108b20a3079143513351047b40fd6` (`main` after PR #40, V2.1 Task 1)
- **Status:** PR #41 merged to `main` (`7f16a02`); PR #42 merged to `main` (`1a23af1`); PR #43 (V2.1 Task 3, exact and coherent read protocol) merged to `main` (`b202829`) and verified with post-merge CI green (Ubuntu, Windows, Markdown lint, CodeQL, OpenSSF Scorecard). Live providers remain paused.
- **Changed files:**
  - `src/ceres_contracts/provider_governance.py`: additive purpose-governance extension (version `2.1.0`): `PURPOSES` (`local_compute`, `display`, `store_retain`, `research`, `derived_use`, `model_export_training`, `redistribution`), `ARTIFACT_CLASSES`, `PurposeGrant`, `PurposePolicyExtension` (with `revoked_entitlement_policies`), `UseDecision`, `authorize_use(...)`, `authorize_join(...)`, and `require_authorized_use(...)`. No v1 type, function, or model in `PROVIDER_GOVERNANCE_MODELS` changed, so the generated schema is unchanged.
  - `src/ceres_contracts/__init__.py`: exports the new names.
  - `tests/test_v21_purpose_governance.py`: new tests covering taxonomy, v1 unknown/denied rights, explicit grants and grant defects, revocation, expiry, not-yet-effective, unverified sources, invalid/naive timestamps, unknown purposes/artifact classes/freshness, delayed-as-live (including IBKR mixed per-instrument feeds), every real `config/entitlements.yaml` source x purpose x freshness, cross-source joins, and `require_authorized_use`.
  - `docs/provider-acceptance-checklist.md`: new purpose matrix, fail-closed order, join rules, real-config source audit, and owner acceptance checklist.
- **Fail-closed behavior:** display, store/retain, and redistribution follow the v1 rights. Local compute, research, derived use, and model export/training require `storage_right == allowed` plus an explicit evidenced grant. No purpose is implied by display or receipt. Grants never lift v1 `unknown`/`denied` rights. Live requests from delayed, EOD, mixed (without a live instrument feed), historical, offline, or unknown delivery are refused as `delayed-as-live`. Joins use most-restrictive-wins.
- **Real config audit:** all 7 configured sources refuse all 7 purposes at the current time. Every entitlement row expires at `1828742400000000000` ns = 2027-12-14 00:00 UTC.
- **Protected files:** untouched (`config/entitlements.yaml`, `schemas/ceres-contracts.schema.json`, `pyproject.toml`, `uv.lock`, `src/ceres_contracts/authority.py`, `tests/test_p1_auth.py`).
- **Open limitations:** purpose grants exist only in memory (no config file); see runtime wiring status below; capability rows for `mixed` live requests are resolved from the trusted `config/source-capabilities.yaml` snapshot for the exact source and instrument (enabled, policy-matched, `evaluated_at_utc <= as_of_utc < expires_at_utc`); a caller-supplied matrix can only narrow that result and can never override it.
- **Rollback:** additive only; revert the Task 2 commit or delete the local branch.

### OPEN ACCEPTANCE GATE — Runtime wiring for Task 2 purpose governance

The cockpit bridge now checks purpose authorization before computing or
serving provider-derived state, ladder and plan data. HTTP and WebSocket reads
reevaluate input rights against the server clock. A trusted in-process
publisher must attach the source and instrument of every contributing input.
No source rights were changed.

The overall gate remains open. This branch has no research-worker or
assistant-tool runtime to wire. The assistant code is on the separate
`feat/ceres-adk-quant-assistant` branch. The Task 1 downstream provenance gate
also remains open.

### OPEN MANDATORY ACCEPTANCE GATE — Downstream provenance enforcement (Task 1)

State assembly now requires committed-storage provenance on every observation
visible at the replay cutoff before it resolves corrections or computes
features. Legacy caller-map replay requires explicit offline diagnostic mode.
Use the default path for any result intended for publication.

The SPXW advisory route now derives plans from admitted observations and
their original committed records. It verifies the binding before computing
and refuses legacy scalar submissions. An offline SPXW publisher
(`ceres_bridge.publisher`) now traces committed synthetic Silver segments
through `DuckDBHistoryReader` (with optional `record_type` filtering),
`ReplayEngine.run_storage` (including macro `USD` rate records), and
`ceres_features.watermark.admit(..., bodies=None)` into
`BridgeStore.set_plan_evidence`, with cross-stream manifest fingerprint checks,
pre-replay purpose authorization, deterministic quote selection without silent
fallback, active-session bounded revision tracking, and refresh-tied publish/
suppression guards. Synthetic route and publisher tests cover success,
cross-stream drift, concurrent refresh ordering, modified, future, superseded,
and unauthorized evidence.

### Offline SPXW publication gate (`ceres_bridge.verifier`)

`verify_spxw_plan_evidence` (`src/ceres_bridge/verifier.py`, exported from
`ceres_bridge` and called by `BridgeStore.plan()` behind `GET /v1/spxw/plan`)
implements the deterministic Stage 2 offline SPXW publication gate by reusing
the existing checks without duplicating them:

- Keeps `evidence_cutoff_utc` separate from the injected verification `clock`
  and refuses any selected observation or `StorageRecord` that became available
  after `evidence_cutoff_utc` (`evidence-not-yet-available`).
- Reuses `require_display_inputs`, `build_verified_plan_inputs`,
  `DuckDBHistoryReader.verify_committed_records`, and `build_spxw_intraday_plan`
  in fail-closed order (`AMBER`/`RED`/`UNKNOWN` sentinel blocked as
  `sentinel-not-green`; invalid or unverified provenance blocked as
  `provenance-unverified`).
- Rechecks live freshness (`stale-feed` / `clock-skew`), rate age, plan expiry
  (`session-closed`, never reviving expired plans), advisory-only and
  `ceres-quant` invariants, rights (`purpose-unauthorized`), and committed
  storage revisions/segments (`evidence-superseded` / `provenance-unverified`)
  at a fresh verification clock tick immediately before release in both offline
  and HTTP paths, and rechecks the time-sensitive gates (cutoff monotonicity,
  expiry, live freshness, rate age, and rights) again after the final storage
  check.
- `BridgeStore.plan()` preserves the final lock check verifying `_sentinel` is
  still `GREEN` and `_plan` / `_registry` have not changed during computation,
  then rechecks the time-sensitive gates once more after acquiring the final
  store lock.
- Stage 1 owner-policy sizing (`PolicyDecision` with positive
  `bounded_maximum_loss`), research-worker and assistant publication paths, live
  provider wiring, and approvals remain open/paused.

**Known limitations (offline SPXW publisher):**

- **Wide-chain retention limit:** When `feature_config=None`, `build_spxw_plan_evidence` sets `max_retained_observations_per_stream` to `max(128, expected_bars + 32)` (sized for 5-minute SPX bars). All SPXW strikes and both sides share one `StreamKey(source, "SPXW", "option-quote")`, so sessions with more than 128 committed option quotes evict older quotes in admission order (which can cause `evidence-contract-mismatch` or shift ATM strike selection) unless callers pass a larger `feature_config`.
- **Historical replay clock behavior:** Standalone `build_spxw_plan_evidence` calls `build_verified_plan_inputs` when `as_of_utc <= server_now_ns()`, which runs `source_clock_status(item.event_time_utc)` against wall-clock `server_now_ns()` (so unmocked historical calls refuse as `stale-feed`). When `as_of_utc > server_now_ns()`, it runs `_validate_evidence_at_as_of`, which skips `source_clock_status` and the put-call parity arithmetic check. `publish_spxw_plan_evidence` is unaffected because `BridgeStore.set_plan_evidence` always enforces `build_verified_plan_inputs(..., server_now_ns())`.

### V2.1 Task 3 — Exact and coherent read protocol (merged to `main` as PR #43, `b202829`)

Squash-merged into `main` as `b2028298a3e3658ef0e8479ce81db40a87a7e51a` from `e9ab40f88b8078b72692aad3c1029146eadc3090` (base `1a23af16da46c74203307a9093665a7a24c77956`, PR #42 merged). All post-merge CI checks passed (`ubuntu-latest`, `windows-latest`, Markdown lint, CodeQL, and OpenSSF Scorecard). All `/v1/*` routes, protected files, and live providers remain untouched/paused.

- **Exact-string v2 models (`src/ceres_bridge/protocol_v2.py`):** `ViewSnapshotV2`, `ViewDeltaV2`, `ViewEnvelope`, `SpxStateSectionV2`, `SpxwLadderSectionV2`, `SpxwPlanSectionV2`, `HealthV2`, `ViewAuthState`, `ViewProvenanceState`, and `EvidenceSummaryV2` with `ExactNanosecondStr`, `ExactRevisionStr`, and `ExactDecimal` across all nested fields (no bare high-range JSON integers).
- **Single-batch atomic bundle producer (`src/ceres_bridge/publisher.py`, `src/ceres_bridge/plan_evidence.py`, `BridgeStore.publish_view_bundle`):** `build_spxw_view_bundle` / `publish_spxw_view_bundle` derive `SpxStateFrame`, the verified call/put `LadderRequest` pair (no unbound extra strikes), and `PlanEvidence` from one 4-stream committed batch. `publish_view_bundle` mandates complete 4-stream `stream_windows` verification evidence, re-derives canonical frame/ladder and refuses swapped bars/quotes or unbound strikes (`provenance-unverified`), and rechecks `market_generation`, refresh order, registry/entitlements/policy identity, 4-stream storage snapshot, and time-sensitive gates under `self._lock` while preserving concurrent sentinel/watchdog state.
- **Coherent reads (`GET /v2/view`):** Reads one frozen `_StoreSnapshot` (`epoch`, `revision`, `market_generation`). Unbundled market updates advance `market_generation` and withhold older-generation sections (`generation-mismatch`). Concurrent writes during read return HTTP `503` with `Cache-Control: no-store` and typed `ViewEnvelope(kind="resnapshot_required", reason="snapshot-inconsistent")`.
- **Stream recovery, non-restoration & reference receiver (`WS /v2/stream`, `V2StreamReceiver`):** Subscribe-first bounded per-client queue (`maxsize=16`), fresh coherent snapshots and explicit invalidations (no replayable delta log), queue preemption on `RED`/revocation/storage invalidation plus pre-send monotonic fence (`check_v2_envelope` / `admit_v2_envelope`), same-batch withholding on storage failure (`provenance-unverified`, `evidence-superseded`, including when a refresh reports `evidence-not-admissible` over a confirmed supersession), generation guards so older `plan@gen1` failures preserve newer `frame@gen2`/`ladder@gen2`, atomic `v2_fallback_invalidation(...)` without advancing `last_sent_revision` on fallbacks so explicit invalidations survive watchdog updates and policy swaps, reconnect resnapshot (`epoch-changed`, `revision-gap`), slow-subscriber overflow recovery (closing `1008` after 3 consecutive overflows), and stalled `send_json` timeout cleanup (`v2_send_timeout_s`). `V2StreamReceiver` enforces `rev > invalidated_revision` and `resnapshot_min_revision` for replacement snapshots while keeping `last_revision` unchanged on `resnapshot_required` and retaining explicit storage failure reasons across same-revision invalidations.
- **Silent-feed checks, polling targets, and stall behavior:** Shared single-flight `probe_active_plan_storage(blocking=False)` runs off the WS loop in a daemon thread checking SQLite index + full-file Parquet SHA-256 + higher revisions (`verify_record_payloads=False`) at most once per `storage_probe_interval_ns` (target `1.0 s`) with a per-plan stale-probe replacement guard and overdue ceiling (`max_storage_probe_age_ns`, default `5.0 s` → `storage-probe-delayed`). `250 ms` (`v2_recheck_interval_s`) and `1.25 s` are nominal polling targets, not hard real-time guarantees; detection latency (server state) is separate from delivery latency (`+` event-loop scheduling, `T_hash`, and `T_send`).
- **Browser authentication & exact origin (`LoopbackSessionConfig`, `GET /v2/session/launch`):** Fails closed (`403`) when `v2_session=None`. Launcher opens single-use `GET /v2/session/launch?code=...` (burns code atomically, returns `303` with `Referrer-Policy: no-referrer` and sets `HttpOnly; SameSite=Strict; Path=/v2` cookie `ceres_v2_session` with `; Secure` on `https`). `GET /v2/view` and `WS /v2/stream` accept `ceres_v2_session` or `X-Ceres-Session` (never query-string credentials), enforce exact `Host`, scheme (`http`/`https`, `ws`/`wss`), `Origin` (mandatory on WS), and `Sec-Fetch-Site` (`same-origin`/`none`). Reconnect hints use `WS /v2/stream?epoch=<epoch>&last_revision=<rev>`.

## V2.1 Task 1 — P1-R4 Committed Bodies and Causal Admission (merged to `main` as PR #40, `a40c7bc`)

- **Branch:** `feat/v21-p1-r4-committed-body-admission` (local only; not pushed, no PR)
- **Base SHA:** `ee487373e010f749b76ff2ad127748ae580f387d` (`main` after PR #38 `ceres_bridge`)
- **Status:** Local implementation and Option A review remediations complete; awaiting fresh independent review and owner approval.
- **Changed files:**
  - `src/ceres_features/models.py`: added `BodyProvenance = Literal["committed-storage", "caller-supplied-unverified"]` and backward-compatible `AdmittedObservation.body_provenance` (default `"caller-supplied-unverified"`). Added wrap `model_serializer` on `AdmittedObservation` omitting default `"caller-supplied-unverified"` on the wire so historical `ee48737` checkpoints keep bit-identical `checkpoint_sha256` and HMAC verification without weakening checksum checks, while `"committed-storage"` provenance persists across save/restart/resume.
  - `src/ceres_features/watermark.py`: added `ResolvedBody`, `_validate_body_envelope`, `resolve_committed_body(record, caller_body=None)` (using `ceres_contracts.storage_contracts.value_body_digest` over exact committed UTF-8 bytes), and `require_committed_provenance(observations)`. Enforces `Bar.bar_id == StorageRecord.record_id` for committed `Bar` bodies (confirmed compatible with canonical consumers `price_structure.py:295`, `cross_market.py:198`, `microstructure.py:427`) while preserving legacy caller-supplied bodyless bar compatibility. Integrated into fresh `admit` and checkpoint/resume `admit_next` (making `bodies` optional). Fails closed on conflicting caller bodies, corrupt/invalid committed bodies (no fallback), skipped-slot provenance mismatches, and unverified corrections targeting `committed-storage` observations.
  - `src/ceres_features/__init__.py`: exported `BodyProvenance`, `ResolvedBody`, `resolve_committed_body`, and `require_committed_provenance`.
  - `tests/test_v21_r4_admission.py`: added 14 tests covering all supported record types, exact UTF-8 digest verification, conflicting caller refusal, corrupt committed-body no-fallback, envelope consistency, committed `bar_id == record_id` enforcement + legacy preservation, genuine unmodified `ee48737` checkpoint load/resume, committed-storage checkpoint JSON restart/resume, `require_committed_provenance` enforcement & non-elevation, causal cutoff exclusion, and end-to-end `ParquetSegmentStorage` -> `DuckDBHistoryReader` -> `ReplayEngine.run_storage` -> `admit` parity.
- **Downstream provenance enforcement requirement:** Legacy bodyless records admitted via caller maps carry `body_provenance == "caller-supplied-unverified"`. Downstream authoritative consumers (Final Verifier, advisory publication, research datasets) **must** call `require_committed_provenance(...)` (or enforce `obs.body_provenance == "committed-storage"`) and refuse authoritative use when verified provenance cannot be established.
- **Protected files:** Untouched (`schemas/`, `pyproject.toml`, `uv.lock`, `authority.py`, `test_p1_auth.py`, `config/entitlements.yaml`).
- **Rollback:** Additive branch with zero SQLite `user_version` or Parquet schema changes (remains `user_version 3` from R4). Roll back cleanly via `git revert <commits>` or deleting the local branch.
- **Next proposed work package (PROPOSED, not started):** V2.1 Task 2 — Purpose-based data authorization (`authorize_use(...)` in `ceres_contracts.provider_governance`) and provider acceptance checklist.

## Prior Baseline Summary (`main` @ `ee487373e010f749b76ff2ad127748ae580f387d`)

- **Phase 1:** Signed off (Owner-confirmed Dec 11, 2026) for offline deterministic Phase 2 engineering scope only (`docs/phase-1-acceptance.md`). Live market-data connection remains unapproved.
- **Merged through Dec 17, 2026:** R4 value-body storage (`7fc1eff`, SQLite `user_version 3`), T1 ThetaData FREE EOD (`0ed3863`), U1 Unusual Whales fail-closed client (`9f1aebd`), R1 registry calendar history back to 2023-06-01 (`3427370`), M1–M3 daily movers / flow join / advisory plans (`ec11aaf`, `10878bb`, `c24fa47`), L1 Moomoo live feed with App Key (`7e9c52f`, RTH live diagnostic still pending), and `ceres_bridge` loopback read-only SPXW 0DTE cockpit API (`ee48737`).
- **Open / Unmerged items:** PR #39 (Dependabot Python bumps, separate review); unmerged remote branch `origin/feat/ceres-adk-quant-assistant` (`ad743da`, preserved for separate review before Task 9); R1 holiday TODOs in `docs/r1-registry-calendar.md`; Moomoo RTH live diagnostic and live entitlement resolution remain pending.
- **Pre-R4 rollback note:** R4 added a nullable body-checksum column in SQLite `user_version 3`; rolling back code prior to R4 (`7fc1eff`) requires restoring a pre-upgrade SQLite v2 backup.

- SQLite-only milestone: a 20 ms read-only busy timeout precedes schema validation; persistent contention still raises BusyError.
- Scope: storage_sqlite.py, two contention regressions in test_p1_storage.py, and this five-line handoff; unrelated cockpit/provider changes are excluded.
- Independent review: no blocking integrity defect; transient-test timeout is enlarged only for scheduling slack. Actual WAL contention, Windows and end-to-end latency remain unverified.
- Isolated current-main verification: 93 storage tests, Ruff lint/format, SQLite guard and schema checks passed; the production-wait regression fails on unchanged main.
- Isolated full suite: 2,824 passed, four warnings. Next gate: owner approval before publishing the scoped PR; require green CI and merge verification before any next milestone. No push or live activation.

- Desk milestone: registry-bound 15-minute ORB and causal breakout now flow through both producer and verifier; quote/provenance/Sentinel checks remain authoritative.
- Desk UI: resizable persisted rails, keyboard tabs, focus, exact nearest-level distances and coincident-label grouping; no inferred retest, trend, numeric ATR or missing prior-session history.
- Browser: synthetic pan/scale/crosshair, resizing/reload/focus, 16 concurrent reads, delayed/failed loads, RED recovery and four widths passed with no page errors.
- Independent review: no blocking findings; real cash-index session mapping and unresolved early closes remain live-admission gates. No rights or provider activation changes.
- Publication scope includes the existing historical-bars/demo checkpoint dependency; frontend repository destination and owner approval remain required before any push.

- Market-data candidate: shared SDK credential lease, unmanaged-token refusal, async connect and cleanup quarantine; real Moomoo writing/publishing remain hard-gated.
- Scope: ceres_feed_moomoo SDK/history/permissions/readiness, sanitized desktop diagnostic, paused runner, focused regressions and MOOMOO-ADMISSION-MILESTONE.md; original checkout and active rights untouched.
- Verification: 2,939 full backend tests passed with four deprecation warnings; Ruff lint/format, SQLite guard, schema drift, whitespace and Markdown checks passed.
- Independent review: PASS_WITH_WARNINGS, no blocker, 163 focused tests passed; native ports share OpenAPIHost, HTTP refuses without key, authenticated native diagnostic pending.
- Next gate: owner approval before a scoped PR push; real account rights, legal usage, cash session, canonical clocks, purpose/Sentinel and recovery evidence still block live activation.

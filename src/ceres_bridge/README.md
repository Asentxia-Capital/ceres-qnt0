# Local read-only cockpit bridge

**PROPOSAL** — `ceres_bridge` serves a loopback read API for one process.
Startup calls `ceres_contracts.authority.assert_authority_boundary` on the
process environment. Bind hosts other than `127.0.0.1`, `localhost`, and
`::1` are refused. The same allowlist is applied to the ASGI server address
and to the `Host` and `Origin` headers before a route runs.

**PROPOSAL** — Routes are `GET /v1/health`, `GET /v1/spx/state`,
`GET /v1/spxw/ladder`, `GET /v1/spxw/plan`, and `WS /v1/stream`. There is
no write route. SPX frames copy swings, opening range, prior-session OHLC,
breakout codes, flow, novelty, and `MarketState` from the feature packages.
SPXW prices, implied volatility, and greeks come from `ceres_quant`.
Sentinel is its own state: a non-green value stays in force when a later
payload is stored, and every plan, ladder, state, and stream read checks it.
Quote time is compared with `datetime.now(UTC)` on each read. A same-day
SPXW plan uses session lag 0 and the registry last-trade clock. Plans stay
unsized.

**PROPOSAL** — The bridge does not open a ThetaData client and does not
read vendor IV or greeks. Callers publish completed inputs into
`BridgeStore`.

## Provider data authorization

At startup, pass the trusted `EntitlementRegistry` and approved in-memory
`PurposePolicyExtension` to `BridgeStore`. Publishers supply an immutable tuple
of `SourceInput(source, instrument)` entries covering every contributor,
including upstream inputs to precomputed frames. The bridge trusts its
in-process publisher to report complete and accurate lineage. A store without
configured rights or a publication without lineage refuses provider data.

Frame reads and stream delivery require derived-use and display rights.
Ladder and plan builds also require local-compute rights for the inputs, as
does composing a frame inside the store. Every contributor must be eligible
for live use. This includes any reference inputs supplied to these live views.
The bridge checks rights at the server's current time. Apply policy changes
at runtime via `BridgeStore.set_purpose_policy` / `set_entitlements` (which
preemptively invalidate active v2 streams) or by recreating the store.

### Verified SPXW plan inputs

The trusted in-process publisher stores `PlanEvidence` with
`BridgeStore.set_plan_evidence`. Pass original committed records from the
storage reader and the admitted observations derived from those records.
The records use the same order as `PlanEvidence.observations()`: call, put,
SPX spot, USD rate, then the ordered SPX bars. The bridge checks identity,
revision, clocks, entitlement policy and value-body digest at read time.
A legacy `set_plan` submission produces a provenance refusal.

The plan uses same-source, same-strike 0DTE option mids to infer the forward
by put-call parity. The quote pair and spot must be fresh and within one
second of each other. The rate must be an annualized continuous ACT/365F
decimal marked `annual-continuous-act-365f`, at most seven days old.
Levels and Wilder ATR(14) use consecutive completed five-minute SPX bars
from the verified regular-session open. The first ATR needs 15 bars.
Provider rights are checked for every input, including the historical rate.
The publisher must supply the current admitted revisions from trusted
storage. The bridge exposes no write route for this snapshot.

### Offline SPXW publisher

`build_spxw_plan_evidence` and `publish_spxw_plan_evidence` trace committed
Silver segments through `DuckDBHistoryReader` (with `record_type` filtering),
`ReplayEngine.run_storage`, and `ceres_features.watermark.admit(..., bodies=None)`
into `BridgeStore.set_plan_evidence`, reusing the exact original
`StorageRecord` instances bound to the selected observations.

- **Cross-stream consistency:** manifest fingerprints for all four streams
  (`option-quote`, `index-level`, `rate`, `bar`) are checked before and after
  the combined read; any change refuses the refresh as `evidence-superseded`.
- **Pre-replay authorization and read-time rechecks:** `local_compute`,
  `derived_use`, and `display` rights are checked against the actual manifest
  source, policy, instrument, and freshness before replay or plan computation.
  HTTP reads continue to recheck rights at the server clock so expired or
  revoked rights block previously accepted snapshots.
- **Deterministic quote selection:** `spot` and `rate` use the single newest
  active observation before validity checks. Active 0DTE SPXW quotes are
  partitioned by `(strike, option_right)` and reduced to the single newest
  active observation per pair (ordered by event time, availability time,
  sequence, revision, record ID) before validity, admissibility, or clock
  checks. A newer quote or correction never silently falls back to an older
  quote. When no explicit strike is given, the publisher selects the paired ATM
  strike closest to the latest spot (tie-breaking to the lower strike). Call,
  put, and spot event times must agree within one second.
- **Refresh-tied publish and suppression:** every refresh allocates a monotonic
  refresh ID via `BridgeStore.begin_plan_refresh()`. Publication and
  suppression are guarded against both older refresh IDs and older `as_of_utc`
  cutoffs (including failures before evidence selection). Confirmed corruption,
  revocation, supersession, or other refresh validation failures suppress the
  previous plan only if no newer refresh or cutoff has already applied.
  Rejected older submissions or older refreshes never overwrite or hide a newer
  valid plan. Active-session progression tracking compares option quotes per
  contract `(expiry, strike, side)`, resets on a new 0DTE session date, and
  advances only after the full snapshot passes validation.
- **Publication and read decision points:** During publication, the final
  `verify_committed_records(..., verify_record_payloads=True,
  stream_windows=stream_windows)` call inside `BridgeStore.set_plan_evidence`
  under the commit lock is the authoritative publication decision point. It pins
  one read-only SQLite WAL snapshot across the selected records and all four
  build-cutoff stream windows: writes committed before that snapshot starts are
  rejected, while concurrent writes committed after it is pinned cannot split
  the four-stream check and are observed by later reads or refreshes. On HTTP
  `GET /v1/spxw/plan`, the authoritative read decision point runs at
  `decision_now = server_now_ns()` immediately before returning `status="ok"`,
  checking rights, live clocks, and one read-only SQLite snapshot plus the
  selected Parquet segment files without replaying storage or rescanning all
  four streams.
- **Known limitations:** When `feature_config=None`,
  `max_retained_observations_per_stream` defaults to
  `max(128, expected_bars + 32)` on the shared `SPXW` `option-quote` stream;
  sessions with more than 128 committed option quotes evict older quotes in
  admission order unless callers pass a larger `feature_config`. Standalone
  `build_spxw_plan_evidence` checks wall-clock `server_now_ns()` via
  `source_clock_status` when `as_of_utc <= server_now_ns()` (refusing unmocked
  historical calls as `stale-feed`), while skipping `source_clock_status` and
  put-call parity arithmetic when `as_of_utc > server_now_ns()`;
  `publish_spxw_plan_evidence` always validates against `server_now_ns()` via
  `BridgeStore.set_plan_evidence`.

## V2 exact and coherent read protocol

Additive read endpoints `GET /v2/session/launch`, `GET /v2/view`, and
`WS /v2/stream` coexist with unchanged `/v1/*` routes:

- **Exact-string wire format (`protocol_v2.py`):** timestamps, revisions,
  sequences, watermarks, and decimals serialize as exact strings in explicitly
  typed v2 models (`ViewSnapshotV2`, `ViewDeltaV2`, `ViewEnvelope`).
- **Atomic single-batch bundle (`publish_spxw_view_bundle`):** derives SPX
  state, the verified call/put ladder pair, and SPXW plan evidence from one
  4-stream committed Silver batch. `BridgeStore.publish_view_bundle` requires
  complete 4-stream `stream_windows`, refuses swapped bars/quotes or unbound
  extra strikes (`provenance-unverified`), and rechecks `market_generation`,
  refresh progress, registry/policy identity, storage snapshot, and
  time-sensitive gates under the commit lock.
- **Coherent reads and `503` resnapshot:** `GET /v2/view` evaluates all four
  sections against one frozen `_StoreSnapshot` (`epoch`, `revision`,
  `market_generation`), withholding older-generation sections as
  `generation-mismatch`. A concurrent write during the read returns HTTP `503`
  with `Cache-Control: no-store` and `ViewEnvelope(kind="resnapshot_required",
  reason="snapshot-inconsistent")`.
- **Stream updates and silent-feed checks (`WS /v2/stream`):** uses
  subscribe-first bounded queues (`maxsize=16`), fresh snapshots and explicit
  invalidations, queue preemption + pre-send monotonic fence so `RED` or revoked
  rights cannot be restored by older messages, reconnect hints
  `?epoch=<epoch>&last_revision=<rev>`, and a non-blocking shared single-flight
  `probe_active_plan_storage(blocking=False)` check (default `1.0 s` interval,
  `5.0 s` overdue ceiling emitting `storage-probe-delayed`) with a per-plan
  stale-probe replacement guard. Polling intervals (`250 ms`
  `v2_recheck_interval_s`, `1.25 s` combined storage target) are nominal
  targets, not hard real-time guarantees; server detection latency is separate
  from client delivery latency (`+` scheduling, `T_hash`, and `T_send`).
- **Browser auth and exact origin:** requires `LoopbackSessionConfig` with an
  exact `<scheme>://<loopback-host>:<port>` origin. Without it, `/v2/*` fails
  closed with `403`. `GET /v2/session/launch?code=...` burns a single-use code
  and returns `303` with `Referrer-Policy: no-referrer`, setting cookie
  `ceres_v2_session` with `HttpOnly; SameSite=Strict; Path=/v2` (`Secure` on
  `https`). `GET /v2/view` and `WS /v2/stream` accept `ceres_v2_session` or
  `X-Ceres-Session`, enforce exact `Host`, scheme (`http`/`https`, `ws`/`wss`),
  `Origin` (mandatory on WS), and `Sec-Fetch-Site` (`same-origin`/`none`), and
  reject query-string tokens.
- **Client receiver rule (`V2StreamReceiver`):** accepts `snapshot` envelopes
  strictly monotonically within an epoch (`rev > last_revision` and
  `rev > invalidated_revision`) so stale or same-revision snapshots never
  restore a cleared view. Accepts `invalidation` and `expired` envelopes
  inclusively (`rev >= last_revision`) so a fallback invalidation followed by
  an explicit invalidation at the same revision is never dropped: the receiver
  clears the affected view (`invalidate_all` clears all market sections;
  partial invalidation clears `changed_sections`), retains all unique reasons
  for that revision in `invalidation_reasons`, and preserves explicit storage
  failure reasons (`provenance-unverified`, `evidence-superseded`,
  `evidence-not-admissible`) as the active `invalidation_reason` until a
  strictly newer coherent snapshot (or new server epoch) arrives.
  `resnapshot_required` clears the view, records its revision as
  `resnapshot_min_revision` (rejecting replacement snapshots below that revision
  while allowing a snapshot at `>= resnapshot_min_revision` when not blocked by
  `invalidated_revision`), and leaves `last_revision` unchanged so pending
  explicit invalidations are not discarded.

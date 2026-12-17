# CERES Data Summary

**PROPOSAL** — Provider selection, live deployment, model promotion, and performance targets require implementation and owner approval.

## Goal

**PROPOSAL** — CERES identifies material movers and options-flow context for SPX/SPXW 0DTE first, with 1--7 DTE comparisons and SPY/QQQ/ES/NQ context. It may show candidate contracts and whole-contract advisory `TradeSuggestion` records, but it never submits or routes an order. NO_TRADE is normal; the system never forces a pick count.

## Inputs and owner configuration

- **PROPOSAL** — Licensed SPX/SPXW live and historical options and underlying feeds.
- **PROPOSAL** — ES, SPY, QQQ, NQ, and a short list of correlated-market context feeds.
- **PROPOSAL** — SEC EDGAR, FRED/ALFRED, Cboe product calendars, and agency calendars.
- **Owner-confirmed (Dec 10, 2026)** — The owner's Robinhood account is a MARGIN account with options level 3. Spreads are allowed at level 3.
- **PROPOSAL** — Manual authenticated fill confirmation and statement/CSV import are the default broker-state inputs.
- **VERIFIED** — Robinhood states stocks and options take one trading day to settle. Source: [settlement and buying power](https://robinhood.com/us/en/support/articles/settlement-and-buying-power/), accessed Dec 10, 2026.
- **PROPOSAL** — Verify current account permissions before sizing. Apply the owner-confirmed account type and options level; do not infer permissions.
- **TODO: verify** — SEC Reg T rules are reported to include a 90-day freeriding freeze; Robinhood's own Good Faith Violation policy remains unverified. [SEC Investor.gov freeriding](https://www.investor.gov/introduction-investing/investing-basics/glossary/freeriding).

## Provider and capability status

- **VERIFIED** — ThetaData documents FREE historical EOD data, first access 2023-06-01, and a one-day delay. Source: [ThetaData subscriptions](https://www.thetadata.net/docs/Articles/Getting-Started/Subscriptions.html), accessed Dec 10, 2026.
- **TODO: verify** — ThetaData FREE index-data access is reported unavailable; its page gives conflicting 30 requests/minute in a table and 20 in text. Resolve the discrepancy and confirm index entitlements. [ThetaData subscriptions](https://www.thetadata.net/docs/Articles/Getting-Started/Subscriptions.html), accessed Dec 10, 2026.
- **VERIFIED** — Unusual Whales lists API Basic at $150/month, two years of history, and no daily request cap. WebSocket streaming is listed for Advanced. API Basic and API Advanced allow 3 REST requests in flight; a request past that limit returns HTTP 429 `concurrent_limit_exceeded`. Sources: [Unusual Whales API/pricing](https://unusualwhales.com/public-api) and [API conventions](https://api.unusualwhales.com/docs/conventions), accessed Dec 16, 2026. The conventions page says it was last modified December 4, 2026.
- **TODO: verify** — An undated Unusual Whales changelog is reported to say Basic has 40,000 requests/day. That claim conflicts with the conventions page above, which says API Basic has no daily cap. The changelog URL is still unlinked.
- **TODO: verify** — Flow-alert coverage for SPX, and whether SPXW contract quotes exist on this API. Conventions say index tickers are supported on greek and exposure endpoints and return HTTP 422 on raw quote or OHLC. [API conventions](https://api.unusualwhales.com/docs/conventions), accessed Dec 16, 2026.
- **Superseded (Dec 14, 2026)** — moomoo OpenAPI is reported to have option subscription quotas 20/60/200/400 by tier; US options LV1 is free only above an undocumented threshold, otherwise an OPRA quote purchase. US index quotes are reported unavailable through API, while US index options including SPXW are listed. [moomoo OpenAPI quote docs](https://openapi.moomoo.com/moomoo-api-doc/en/qa/quote.html), accessed Dec 10, 2026. Superseded because the owner confirmed moomoo as the primary live intraday source: SPX index price and VIX are live, and SPXW quotes come from the snapshot ladder. That confirmation replaces this unverified quota and index-unavailable note.
- **Owner-confirmed (Dec 14, 2026)** — moomoo is the primary live intraday source. SPX index price is live. VIX is live. SPXW live bid/ask, sizes, Greeks, IV, open interest, and volume come from the snapshot call, not the quote call. There is no chain-list endpoint: CERES builds the SPXW contract codes for strikes around the money and requests that ladder in one snapshot call (`chain_list: false`, `snapshot_ladder: true`). Vendor Greeks and IV are informational only. Authoritative numbers come only from this repository's tested quant code.
- **VERIFIED** — SnapTrade's portal defaults `connectionType` to `read` (“Data access only”); its docs say read-only OAuth cannot create a trading-enabled connection. Source: [connection portal](https://docs.snaptrade.com/docs/implement-connection-portal), accessed Dec 10, 2026.
- **VERIFIED** — SnapTrade currently lists Build at $0 for up to five connections and Launch at $100/month plus $2 per connected user/month. Source: [pricing](https://snaptrade.com/pricing), accessed Dec 10, 2026.
- **VERIFIED** — SnapTrade says Robinhood trade detection is available at intervals of five minutes or longer, scheduled near regular market hours (about 9:00 a.m.–4:30 p.m. America/New_York), and is not a contractual delivery SLA. Source: [trade detection](https://docs.snaptrade.com/docs/trade-detection), accessed Dec 10, 2026.
- **TODO: verify** — SnapTrade personal-use terms, option-position/fill/correction field coverage, data-storage permissions, and negative write-path test. [Connection portal](https://docs.snaptrade.com/docs/implement-connection-portal), [pricing](https://snaptrade.com/pricing). Accessed Dec 10, 2026.
- **VERIFIED** — Robinhood's official help says an external agent can place orders, including options, in an Agentic/MCP account; this is not a read-only integration. Sources: [external-agent onboarding](https://robinhood.com/us/en/support/articles/onboarding-an-external-agent/), [trading with your agent](https://robinhood.com/us/en/support/articles/trading-with-your-agent/), accessed Dec 10, 2026.
- **TODO: verify** — Reported by owner research (unverified): Robinhood's MCP gives read access to accounts, positions, balances, and order history while exposing `place_option_order`, `cancel_option_order`, and `exercise_option`; confirm these exact scopes/tools and whether a read-only credential exists. Do not use unless read-only scope is officially documented. [External-agent onboarding](https://robinhood.com/us/en/support/articles/onboarding-an-external-agent/), [trading with your agent](https://robinhood.com/us/en/support/articles/trading-with-your-agent/), accessed Dec 10, 2026.
- **TODO: verify** — Robinhood Crypto Trading API is reported crypto-only. [Robinhood Crypto API](https://docs.robinhood.com/crypto/), accessed Dec 10, 2026.

**Owner-confirmed (Dec 14, 2026)** — IBKR is a read-only backup and intel
source, never a trading source. Delays are ES 600s, SPX index 900s, SPXW
options 900s, and SPY real-time. ES is delayed because there is no live ES
subscription. The IBKR timestamp contracts are strict-replay eligible with
those delays applied. WP-4's synthetic adapter remains fixture-only and does
not connect to IBKR.

**Owner-confirmed (Dec 14, 2026)** — ThetaData's enabled plan is the FREE
plan: end of day only, history from 2023-06-01, a one-day delay, and no
intraday. End-of-day data is available at the later of the next
America/New_York RTH open and the versioned report publication time plus the
declared delay, and not earlier than receipt. That publication time is 17:15
ET on the session date, from the ThetaData end-of-day docs, and it lives on
the timestamp contract rather than in loader code. This is not midnight UTC.
Paid-only endpoints are refused.

**VERIFIED (implementation)** — The free end-of-day loader sets
`available_time_utc` to the later of the next America/New_York RTH open from
the registry calendar and the timestamp contract's `report_publication_local`
plus the declared delay on the `thetadata` free-plan row. Availability is
never earlier than receipt. Event and provider times are the session date, not the
close. The loader calls `require_registered_source` before a request, refuses
dates before the row's history start, refuses paths other than the two FREE
end-of-day reports, refuses an empty, partial, or duplicate report, and keeps
at most four requests in flight in the process. It does not retain the raw response or the
NBBO quote fields. The packaged Cboe calendar does not cover 2023-06-01, so
that history fails closed until coverage is extended.

**TODO: verify** — Owner-run acceptance against a local Theta Terminal v3.
The subscriptions page says both "20-requests/minute" in prose and "30
reqs/min" in the FREE table cell; neither cell is a concurrency count.
STANDARD lists 4 concurrent requests. The in-flight cap of 4 is the
owner-approved ceiling for this loader, not a claim that FREE publishes a
concurrency integer of 4. The same page says "1 year of free historical EOD"
in prose and a first-access date of 2023-06-01 in the table. Index rows say
FREE has no access, while the index endpoint table uses a different mark
from the stock and option check marks. [ThetaData subscriptions](https://www.thetadata.net/docs/Articles/Getting-Started/Subscriptions.html).

**Owner-confirmed (Dec 14, 2026)** — FRED supplies daily risk-free rates, end
of day, with no intraday. Availability stays 08:00 America/New_York on the
next business day.

**Owner-confirmed (Dec 14, 2026)** — Databento is disabled. Unusual Whales was
recorded that day as a planned flow source. Benzinga is human-use only and is
never scraped.

**VERIFIED (implementation, Dec 16, 2026)** — U1 adds `ceres_feed_unusual_whales`.
The package is in the wheel and in the authority source scan. Only its own
client may import the flow-alert transport. The read client stays fail-closed:
the registry row is still disabled, so the Dec 14 planned-source note is not
the current client status. It scores synthetic flow fixtures and can build
`GET /api/option-trades/flow-alerts` only after admission. Admission requires
an explicit delivery mode, live/history schema consistency `yes`, a
verified or owner-confirmed timestamp contract that maps availability to
`created_at` plus `availability_delay_seconds`, a feed that matches that
use, and display rights
before a score can be returned. Direction output is fill-side evidence with
veto fixed false. It does not infer an open or a close from volume and open
interest, and it does not infer dealer intent. No canonical event is emitted.
Package limits and the owner decision required before any live read are in
[the package note](../src/ceres_feed_unusual_whales/README.md).

**TODO: verify** — Enabling Unusual Whales needs an owner decision for
`created_at` timestamp semantics, storage and display rights, and turning the
registry row on. The owner's connection was returning HTTP 401 on Dec 16, 2026.
Tests do not call the live API.

**VERIFIED (implementation)** — L1's local moomoo diagnostic client now calls
`require_registered_source` before each snapshot request, checks the row's
effective dates and live capability declarations, and refuses disabled sources.
Other future fetch paths must apply the same check. A registry row alone does
not wire or authorize a new consumer.
Storage and display rights that were not stated stay `unknown` and fail
closed. Raw redistribution is denied.

**Owner-confirmed (Dec 15, 2026)** — L1 is scoped to local quote-only
connectivity and freshness diagnostics. [Package usage and limits](../src/ceres_feed_moomoo/README.md)
describe the owner-run check. No provider quote values, vendor Greeks/IV, or
raw response/error bodies are published or retained. Vendor update time has an
unknown origin and no per-side clock. CERES assigns its own receipt and
availability times to the diagnostic boundary; these are not fabricated event
or provider times. The existing `MarketEvent` and `FeedObservation` require
canonical timestamps that are unavailable here, so L1 emits neither. Existing
Sentinel rules suppress canonical analysis even after a recent snapshot.
Strict replay stays excluded; timestamp/rights configuration and core schemas
are unchanged. Synthetic tests and SDK source inspection do not establish live
acceptance.

**PROPOSAL** — An explicit opt-in helper can admit one live SPX or SPXW
snapshot for alerting. The quote keeps the vendor update time and is tagged
`source_unknown` / `live-alerting-only`. It is excluded from strict replay.
The diagnostics client stays the default and still emits no canonical event.
The local read-only bridge (`ceres_bridge`) serves GET and WebSocket reads
on loopback. Each read checks the process clock and the current sentinel.
SPXW premium, implied volatility, and greeks on that bridge come from
`ceres_quant`. Plans stay unsized.

**TODO: verify** — Whether ThetaData index tiers are bundled with options plans, and any coverage, pacing, license, or cost fact that the registry still marks unknown.

**PROPOSAL** — The capability matrix still requires every dimension. Dimensions the owner did not state stay `unknown`. Live actionable SPXW suggestions stay blocked until a validated source is approved for that use. Eligible feeds may support synthetic replay and non-actionable charts; delayed data never proves live readiness.

**PROPOSAL** — `config/entitlements.yaml` is required before storage or
display. It records storage, display, retention, redistribution,
real-time/delayed status, tier, limits, and live/history schema consistency.
Explicit `unknown` rights are fail-closed. Owner-confirmed rows keep unstated
storage and display rights unauthorized. Trading is forbidden on every
entitlement. Raw OPRA redistribution is rejected by schema. WP-4's synthetic
adapter enforces the write-side storage decision; WP-6 now enforces storage,
display, and strict-replay admission at the corresponding boundaries.

**PROPOSAL** — `config/timestamp-contracts.yaml` records source/record-specific
mappings to `event_time_utc`, `provider_time_utc`, `received_time_utc`, and
`available_time_utc`. IBKR's ES, SPX index, SPXW option, and SPY contracts are
strict-replay eligible and apply the owner-confirmed delays. Moomoo's
event, provider, and availability timestamps stay `unavailable` until those
semantics are stated, so that contract is not strict-replay eligible. Unknown
intraday availability is excluded, never inferred.

**PROPOSAL** — WP-3 uses PyYAML's `SafeLoader` subclass to reject duplicate YAML
keys and Pydantic-validate the three local governance documents. This is
configuration parsing only; no provider adapter is added. Quote every YAML
string because YAML 1.1-compatible values such as `yes`, `no`, and dates can
otherwise be coerced to booleans or date objects.

**PROPOSAL** — WP-4 adds a pure-data `IbkrSyntheticReadOnlyAdapter` that
accepts only SPXW synthetic fixtures, assigns the system receipt boundary, and
fails closed on unknown entitlement, disconnect, stale state, red/unknown
quality, or an ineffective synthetic timestamp contract. The `todo-verify`
synthetic mapping permits only fixture normalization; it fails closed for
strict-replay eligibility and never authorizes live or replay use. The adapter
has no transport, credential, network, order, staging, transmission,
cancellation, modification, exercise, paper-routing, or broker-write
operation.

**TODO: verify** — Actual IBKR live admission, licensing, and storage/display
boundaries remain outside this synthetic-only WP-4 slice. The registry's
strict-replay contracts apply the owner-confirmed delays and do not authorize
storage, display, or a live connection. Databento is disabled.

**TODO: verify** — Live IBKR disconnect/recovery codes (`1100`, `1101`, `1102`,
`2103`, and `2104`), the historical request 100-line cap, and stateful
duplicate/out-of-order detection are deferred follow-ups. The WP-4 synthetic
boundary models only an envelope connection state and per-record order fields;
it does not claim live recovery or continuity semantics.

**TODO: verify** — Live IBKR option quotes lack an exchange event timestamp and
a provider sequence number, while the canonical `MarketEvent` currently
requires `event_time_utc` and `sequence_number`. Resolving that live boundary
without inventing source facts is deferred; the synthetic fixture fills both
fields only with explicitly fictional values.

## Storage and recovery

- **Owner-confirmed (Dec 11, 2026)** — System42 runs Python 3.12.9 with
  CPython-bundled SQLite 3.47.1, which is affected by the SQLite WAL-reset bug.
  CERES therefore brings APSW with its own SQLite amalgamation rather than
  using CPython's DLL.
- **PROPOSAL** — WP-6 locks APSW 3.54.1.0 and its SQLite 3.54.1 build.
  `require_safe_sqlite()` reads the APSW SQLite version, verifies the bundled
  amalgamation flag, and raises a real `SQLiteGuardError` unless the build is at
  least 3.51.3, or a documented 3.50.7+/3.44.6+ backport. A caller must pass the
  explicit owner-override option for an unsafe or non-amalgamated build, and
  that decision is logged as a warning.
- **PROPOSAL** — Bronze, Silver, and Gold are separate immutable Parquet
  layouts under a versioned transactional manifest. Each record explicitly
  declares a `raw-*`, `normalized`, or `derived` classification and the layer
  enforces the matching class. Bronze additionally requires provider-payload
  storage permission. Silver records carry a revision and are indexed by
  record ID/revision so duplicates fail instead of silently changing a prior
  observation. Gold is derived state, not a substitute for raw/normalized
  capture and not a persisted UI frame.
- **PROPOSAL** — An APSW-backed single-writer database uses WAL and
  `synchronous=FULL` for manual fills, positions, journal entries, scheduler
  state, audit records, and a transactional outbox. A ledger row and outbox
  message commit atomically; manual-fill acknowledgement is returned only
  after that commit and carries a separately sampled, validated commit-boundary
  time rather than the caller's record creation time. Schema upgrades are
  versioned with `PRAGMA user_version`; the original segment record index is
  transactionally rebuilt with a layer-scoped primary key.
- **PROPOSAL** — Outbox processing is at-least-once. Consumers deduplicate by
  `(message_id, consumer_id)` after commit; CERES never claims exactly-once
  delivery. Durable SQLite backups use the SQLite backup API and are accepted
  only after `PRAGMA integrity_check`.
- **PROPOSAL** — Parquet segments are written through an exclusively created
  temp descriptor, flushed/fsynced, checksummed, published with a no-clobber
  hard link, temp-unlinked, and directory-synced before registration. Rollback
  removes only the inode owned by the publication attempt.
  Recovery validates row counts, identity, exact in-segment sequence
  continuity, time bounds, and the record/revision index; it quarantines temp,
  unlisted, checksum-mismatched, or malformed files and reports missing
  segments plus sequence/time ranges.
- **PROPOSAL** — A value body is optional and, when present, is stored in the
  same `StorageRecord` and Arrow row (`value_body_json` and
  `value_body_sha256`). The manifest transaction records that checksum on the
  same index row as the record identity. There is no body side file. Recovery
  quarantines an unlisted segment file, including one whose rows carry value
  bodies, and refuses a record whose file or body checksum does not match.
  The same write-time entitlement check covers the record and its body.
  Bodyless canonical JSON omits both new fields, so a segment id, manifest
  fingerprint, and checkpoint state hash written before this column stay
  stable. SQLite `user_version` 3 adds a nullable
  `value_body_sha256` column. A read-only open of a version-2 manifest selects
  the legacy index columns and treats the missing checksum as null. A
  read-only open refuses a schema version newer than 3. Code from before this
  change cannot open a version-3 database; rolling back that code requires
  restoring a backup taken before the upgrade.
- **PROPOSAL** — DuckDB historical reads use only checksum-verified
  manifest-listed local files, require current storage and display
  entitlement, and require a strict timestamp contract for replay purpose.
  Files are read and checksummed once as bytes, parsed through in-memory
  PyArrow, and registered as an in-memory Arrow table before DuckDB queries;
  storage path glob expansion is therefore not used. Every decoded row is
  revalidated against its manifest, entitlement policy, layer, source, record
  type, and classification before registration. Silver readers may opt into
  latest-revision-only selection. DuckDB's `memory_limit` configures its
  buffer manager only; it is not a process-wide memory cap.

## Deterministic replay and checkpoints

**PROPOSAL** — WP-8 `ceres_replay` consumes only normalized Silver from the
validated Arrow output of `DuckDBHistoryReader` with `purpose="replay"`.
Bronze remains append-only raw capture and is not a canonical replay input.
This preserves WP-6 segment checksums, exact manifest/revision-index identity,
current storage/display entitlements, strict timestamp-contract admission,
availability bounds, and retention. Direct sequential processing is limited
to an explicit owner-confirmed `SyntheticReplayAuthorization`; the replay
does not import a provider SDK, open a network connection, or access a
broker/order surface.

**PROPOSAL** — Replay orders each admitted `StorageRecord` by availability,
receipt, provider time, event time, source, sequence, record/revision identity,
then the canonical record SHA-256. The original container order is never a
tie-breaker. `available_time_utc` is the sole monotonic source watermark.
Duplicates, out-of-order and late arrivals, sequence/data/time gaps,
corrections, and invalid canonical payloads remain explicit dispositions;
conflicting payloads for the same source/instrument/sequence fail closed with
their payload fingerprints. Future rows are excluded before validation,
ordering, hashing, state, result, or checkpoint identity. A late correction
can affect only a later snapshot; an as-known snapshot is immutable.

**PROPOSAL** — The engine sends a bounded request to the existing pure
`ceres_sentinel` service at each accepted availability boundary. It also
requires effective-dated `ceres_registry.Registry` state for manifest-backed
replay, and direct synthetic replay uses the same registry, entitlement, and
timestamp-contract gates. GREEN retains full certainty, AMBER applies the configured exact
certainty multiplier, and RED/UNKNOWN emits suppressed snapshots with no
reliable conclusion. The engine fails closed if a supplied Sentinel result
contradicts explicit red/unknown event quality, a data gap, or registry
session closure. Newest per-dependency Sentinel health is checkpointed and
passed as `previous_health`; normal expected-watermark progression retains
continuity, while recovery from RED/UNKNOWN still requires all four proofs.

**PROPOSAL** — WP-8 checkpoints are strict Pydantic records stored as
`scheduler-job` ledger entries in the existing APSW database. State and
envelope SHA-256 hashes bind checkpoint epoch, code version, source, record
type, availability cutoff, full input, selected manifest and revision-index
identity, replay state, gap threshold, and newest per-dependency Sentinel
health. Checkpoint operations additionally require a caller-supplied local
`ReplayCheckpointAuthenticator`; its HMAC-SHA-256 authenticates the complete
canonical checkpoint envelope. No key belongs in the repository, schema,
checkpoint, or deterministic output. WP-8 synthetic tests use an explicitly
non-secret test vector, while a restart-capable runtime must inject owner-local
key material outside this package. Without that key, checkpoint creation and
resume fail closed.

**PROPOSAL** — Ledger record ID, correlation ID, creation time, authenticated
payload, and exact checkpoint envelope must match. Resume performs a linear
structural re-derivation of safety-critical prefix state: authoritative input
membership and ordering, all source watermarks and cutoff, accepted/ignored
events, active IDs, revisions, Sentinel gate suppression, snapshots, newest
dependency health, and requirement continuity. It does not re-run Sentinel for
pre-checkpoint events, and continues from the mutable accumulator. The replay
materializes strict state once per run after log-linear ordering.
Repeated-run, synthetic sequential/storage-replay, and resume parity compare
canonical UTF-8 JSON bytes.

## Deterministic outputs

- Validated `MarketEvent` and immutable `MarketSnapshot` records.
- `FeatureSet` records and AMSE zones.
- `StructureState`, `FlowState`, `Scenario`, and `ChartDelta` records.
- NO_TRADE or advisory, verified, expiring `TradeSuggestion` records.
- Position observations and structural expiry/invalidation alerts.
- Read-only `ceres_guardian` evaluations. **PROPOSAL** — Primary state and secondary flags are advisory. Premium, Greek, and P&L numbers are omitted when quotes or Sentinel state do not support them. Suggestions are Final Verifier review prompts, not orders. `source_watermarks` keys are `underlying:<symbol>` for the underlying quote and `leg:<leg_id>` for each option quote.
- Data-quality, uncertainty, evidence, and policy states.
- Read-only daily movers snapshot for `QQQ` and `SPY`. **PROPOSAL** — Metrics are session return, gap, true range over prior Wilder ATR(14), relative volume versus the prior 20-session median, and a descriptive trend label. The current session is outside every baseline. A bar is visible only once the ThetaData free-plan availability rule says so; a caller stamp cannot make it earlier. WP-11h precedence and the novelty gate abstain on stale or missing data, a closed or unknown session, an extreme move, or a short history. Missing prices and volume stay missing.

**PROPOSAL** — Guardian's single `max_underlying_age_seconds` limit governs both underlying and option-quote staleness. It is explicitly required in schedule config and currently 60 seconds. AM schedule construction reads the Cboe repository calendar for holiday-aware prior trading days; `evaluate_position()` itself remains injected-timestamp and I/O-free.

**PROPOSAL** — No LLM creates or changes a price, Greek, level, score, size, or maximum loss.

## Canonical contracts

**PROPOSAL** — Keep `MarketEvent`, `MarketSnapshot`, `FeatureSet`, `EvidenceClaim`, `AnalysisResult`, and `TradeSuggestion` as the six versioned canonical contracts. Add subordinate versioned records for `InstrumentDefinition`, `Bar`, `Zone`, `StructureState`, `FlowState`, `Scenario`, `PositionObservation`, `ChartDelta`, `PolicyDecision`, `AuditRecord`, and `ReplayManifest`.

**PROPOSAL** — WP-7 adds versioned `SentinelReason`,
`DependencyRequirement`, `SentinelThresholds`, `SentinelConfiguration`,
`FeedObservation`, `ReferenceQuote`, `FeedDependencySignal`,
`EntitlementDependencySignal`, `SessionDependencySignal`,
`StorageDependencySignal`, `RecoveryEvidence`, `DependencyHealth`,
`SentinelTransition`, `SuppressionDecision`, `SentinelGate`,
`SentinelEvaluationRequest`, and `SentinelEvaluation` wire records. They are
additive subordinate records and do not rename canonical contracts. `1.0.0`
producers can adopt them without rewriting existing canonical payloads;
consumers that predate these additive schemas abstain rather than interpret
unknown Sentinel behavior, while strict consumers reject unknown fields.
Synthetic round-trip, JSON Schema, state-transition, and fault fixtures are
required before replay or advisory consumers trust them. Replay/recovery
manifests must preserve the Sentinel evaluation/correlation IDs, source
watermarks, registry revisions, and recovery evidence; no elapsed-clock
baseline may substitute for that lineage.

**PROPOSAL** — Do not use alias schema names, including `MarketData`, `CurrentMarket`, `SnapshotData`, or `MarketContext`.

**PROPOSAL** — `GuardianEvaluation` and `WatchdogAlert` are subordinate read-only records in `ceres_guardian`. They do not alias `MarketEvent`, `MarketSnapshot`, `FeatureSet`, `EvidenceClaim`, `AnalysisResult`, or `TradeSuggestion`.

## Data quality

**Owner-revisitable default (Dec 16, 2026)** — Market-state quality is amber,
not green, when tradability is degraded. A single entitlement policy that is
not in the configured entitlement registry abstains and does not publish a
FeatureSet, the same way mixed entitlements abstain. Both are safe-side
defaults. The registry location is explicit: an argument, a settings path,
or the checkout default `config/entitlements.yaml`. A missing or empty
registry raises `entitlement-registry-missing`. An installed copy does not
carry `config/` and must be given the path.

**VERIFIED (implementation, Dec 16, 2026)** — Each stream stores at most four
retention windows of positive revision high-water marks
(`4 * max_retained_observations_per_stream`). Marks for records still in the
live window, the retained superseded keys, or the missing-body keys are kept
first, so a later revision below the highest one seen is still refused.
Room left in the cap keeps the most recently retired marks. Older retired
marks are dropped and can no longer refuse a later row. A revision of zero
is not stored.

**PROPOSAL** — Data Sentinel states apply per dependency:

- Green: analysis permitted.
- Amber: degraded, restricted, and less certain.
- Red: affected new advice suppressed.
- Unknown: Red.

Recovery requires verified reconnect/backfill or a new baseline, reconciliation, and watermark match.

**PROPOSAL** — WP-7's pure `ceres_sentinel` service evaluates heartbeat,
bounded per-symbol staleness from latest event time, sequence/time continuity, duplicate and out-of-order
events, invalid quotes, chain completeness, symbol mapping, source
disagreement, clock drift, delay, corrections, effective-dated WP-5 session
status/halt facts, WP-3 entitlement state, and WP-6 recovery/disk/queue
health. Every dependency evaluation records UTC nanosecond source/evaluation
times, watermarks, structured reason codes, evidence references, and an
effective fail-closed action. The aggregate exposes Amber limitations and an
exact Decimal certainty multiplier while Red/Unknown emits a suppression
decision.

**PROPOSAL** — Recovery cannot be inferred from elapsed time. A
Red/Unknown-to-Green transition requires reconnect evidence, verified
backfill or an explicit owner/system baseline, reconciliation, and an exact
watermark match. Missing proof leaves the dependency Red. All WP-7 fixtures
are synthetic; the service has no transport, network, credential, broker,
ordering, or persistence path.

**PROPOSAL** — Required instruments, complete-chain contracts, and expected
watermark identity/value are configuration on `DependencyRequirement`, and
the evaluator revalidates wire input at entry. Previous health is used as
continuity evidence only while its dependency identity and bounded age are
valid and its deterministic continuity token matches; otherwise it requires
cold-start recovery proofs. Expected watermarks are configuration only for
provider-feed and storage dependencies. Recovery
reconciliation and watermark fingerprints are bound to the current
dependency fingerprint, and cold-start reconnect age is bounded.
Raw-OPRA access requires verified entitlement, while a bounded 100-record
Amber sequence-gap window prevents oversized gaps from being treated as
degraded-only. Reference quote freshness and midpoint disagreement are
evaluated per source symbol. Malformed prior-history members are quarantined
individually, all duplicate dependency IDs are discarded, and AMBER history
from another certainty configuration is unusable; accepted records remain
strictly validated and any absent/invalid continuity state requires the full
four-proof recovery path.

## Broker boundary

**PROPOSAL** — The advisory runtime may perform read-only position/fill sync or accept authenticated owner-entered fills. It may never place, stage, transmit, cancel, modify, exercise, or route an order.

**PROPOSAL** — The offline research simulator is the only place that creates simulated orders and fills. Confirmed fills remain pending reconciliation; ambiguous duplicates block dependent sizing and are never silently netted.

**PROPOSAL** — No sizing occurs without reconciled account state and approved owner limits. Account size, settled buying power, daily loss limit, per-trade maximum, allowed structures, undefined-risk permission, and drawdown limits are never hard-coded. Account type and options level come from owner config. Unknown or unlimited maximum loss prevents a live suggestion.

# End-to-End Implementation Plan
0DTE SPX/SPXW Market-Intelligence and Decision-Support Platform

**PROPOSAL** — Architecture, thresholds, tools, schedules, and operating targets below are proposals until implemented and measured. A normative owner risk rule is never invented by a coding agent.

**TODO: verify** — Live quote coverage, provider entitlements, account capabilities, hardware, and external implementation details remain open below.

## 1. Target operating model

**PROPOSAL** — CERES is an advisory, replay, research, journaling, and decision-support system. It must never place, stage, transmit, cancel, or modify orders and must never hold or expose an order-capable credential. The owner makes every trading decision.

**PROPOSAL** — The system keeps six cooperating planes:

1. Data plane
2. State plane
3. Intelligence plane
4. Reasoning plane
5. Risk and verification plane
6. Experience and learning plane

**PROPOSAL** — Deterministic services produce facts. Models produce probabilistic inferences. Agents interpret and challenge evidence. The Final Verifier may suppress or downgrade output. The owner decides.

**PROPOSAL** — Three execution paths are required:

- A deterministic fast live path: Data Sentinel, immutable snapshots, AMSE and quant engines, Opportunity Scanner, and Position Guardian.
- An event-triggered reasoning path: bounded LangGraph subgraphs producing structured evidence.
- An isolated offline research path: replay, a reference simulator, cost-aware backtests, evaluation, shadow operation, and owner-approved promotion.

The initial scope is SPX/SPXW 0DTE, with 1--7 DTE comparisons. XSP and SPXO remain in the instrument registry. ES, SPY, QQQ, and NQ are context instruments. Liquid equities and ETFs follow only after the core platform passes its gates.

**PROPOSAL** — NO_TRADE is a normal result. The system never forces a number of picks.

### 1.1 Advisory and prohibited behavior

**PROPOSAL** — The advisory runtime may describe candidate zones, structure, options context, uncertainty, scenarios, invalidation, data-quality warnings, and owner-configured TradeSuggestion records. Suggestions are advisory text for the owner to act on manually.

The following are always prohibited:

- Order placement, staging, transmission, cancellation, modification, or broker-write endpoints.
- Paper-brokerage routing or an order-capable credential.
- Autonomous entry or exit.
- Guaranteed profit, perfect setups, profit projections, or price-only urgency wording.
- Martingale or loss-recovery logic.
- Automatic changes to owner risk limits.
- Agent-created missing market facts or LLM-created numbers.

The only allowed simulated orders are inside the isolated offline research simulator. They have no broker adapter, credential, or advisory-runtime connection.

Owner-entered notes and fills may arrive through an authenticated local API. A manual fill is an input, not a broker write.

### 1.2 Owner configuration

**PROPOSAL** — Account size, settled-cash state, daily loss limit, per-trade maximum, allowed strategies, undefined-risk permission, and drawdown limits are owner configuration. They are not hard-coded.

Do not include example account figures or loss percentages as facts.

**Owner-confirmed (Dec 10, 2026)** — The owner's Robinhood account is a MARGIN account with options level 3. Spreads are allowed at level 3.

**VERIFIED** — Robinhood states stocks and options take one trading day to settle. Source: [Robinhood settlement and buying power](https://robinhood.com/us/en/support/articles/settlement-and-buying-power/), accessed Dec 10, 2026.

**TODO: verify** — SEC Investor.gov describes freeriding restrictions and a 90-day freeze; Robinhood's own Good Faith Violation policy and applicable restrictions need confirmation. [SEC Investor.gov: freeriding](https://www.investor.gov/introduction-investing/investing-basics/glossary/freeriding).

**PROPOSAL** — Verify current account permissions before sizing. Apply the owner-confirmed account type and options level; do not infer permissions.

## 2. Recommended technology stack

### 2.1 Local architecture

**PROPOSAL** — CERES runs locally on one Windows workstation. Codespaces is limited to development, review, synthetic or sanitized licensed fixtures, and CI.

Use:

- Python, Pydantic or JSON Schema, asyncio, FastAPI, and SQLite.
- Polars, NumPy, SciPy, TA-Lib, and the agreed quant stack.
- Parquet, DuckDB, and Arrow.
- React and TypeScript, TradingView Lightweight Charts, Plotly, and WebSocket or SSE.
- LangGraph only for evidence reasoning after benchmarking against a plain Python DAG.
- Pytest, Hypothesis, Ruff, Pyright, GitHub Actions, uv with a lockfile, and OpenTelemetry.

**TODO: verify** — APScheduler `>=3.11.3,<4` is the proposed pin; check current stable releases and the 4.0 pre-release status before locking it. [APScheduler on PyPI](https://pypi.org/project/APScheduler/).

Remove Azure Foundation, Microsoft Fabric, Event Hubs, Eventhouse, OneLake, Azure databases and cache, Batch/ML, Entra ID, Key Vault, Purview, Azure Monitor, infrastructure-as-code, Azure DevOps, registries, Container Apps/AKS, Copilot Studio, Microsoft Agent Framework, and the old team/role model.

Do not adopt Kubernetes, Kafka, NATS, Redis, PostgreSQL, QuestDB, Temporal, vector databases, custom Rust, reinforcement-learning frameworks, or Qlib until a measured need exists.

### 2.2 Security and secrets

Secrets exist only in local gitignored `.env` files. **PROPOSAL** — Restrict them to the owner's Windows user, keep them outside agent-visible folders where feasible, allow only the provider adapter process to read them, never export them to child processes, and redact signed URLs/tokens from logs.

CI and Codespaces receive no broker or live-market credentials. An OS credential store remains optional for a future owner decision.

The same data and secrets rules apply to local runtime, shadow, and research environments:

- Do not send secrets or raw account details to an LLM.
- Never commit licensed data, credentials, account details, model caches, or large artifacts.
- Enforce permissions through the OS and process boundaries, not prompt discipline alone.

### 2.3 Runtime topology

**PROPOSAL** — One local supervisor runs a small set of processes:

| Process | Owns | Failure behavior |
| --- | --- | --- |
| Ingestion and state worker | provider connections, normalization, snapshots, AMSE, features | affected dependencies become Red; reconnect/backfill |
| Portfolio writer and sync adapter | confirmed fills, read-only reconciliation, account and positions | keep last confirmed state; block dependent sizing |
| Position Guardian and watchdog | position dependencies, structural and expiry alerts | watchdog alerts owner; suppress position-dependent advice |
| API, UI, and scheduler | local views, journal, idempotent jobs | resnapshot; preserve history and deduplicate effects |
| Reasoning worker | bounded LangGraph runs | cancel stale work; deterministic fallback |
| Research worker | offline replay, simulator, experiments | stopped for market-hour advisory use; no live credentials |

Default to in-process queues and immutable snapshots. Isolate only authority or resource boundaries.

## 3. Repository structure

**PROPOSAL** — Keep this as a single documentation-and-implementation repository. Conceptual modules are:

`contracts`, `adapters`, `eventstore`, `sentinel`, `marketstate`, `amse`, `quant`, `scanner`, `portfolio`, `position_guardian`, `verifier`, `reasoning`, `research`, `scheduler`, `api`, `ui`, and `ops`.

These are not approved directories or a commitment to a package layout. Each implementation module must document:

| Field | Requirement |
| --- | --- |
| Owner | human or role |
| Interface | versioned |
| Tests | focused behavior |
| SLO | measured target |
| Telemetry | trace and metric names |
| Rollback | exact last-known-good step |
| Threat model | authority and data boundaries |

## 4. Five-phase implementation roadmap

**PROPOSAL** — Keep the existing Phases 1--5 unchanged. There is no Phase 0, and this documentation rewrite is not itself a phase.

### 4.1 Product charter

The goal is to find material movers and candidate tickers, assess move direction and options flow, and present advisory TradeSuggestion records for owner review. **PROPOSAL** — No mandatory news, flow veto, fixed opening-minute blackout, universal OI/RVOL/R:R threshold, or forced pick count.

Cash, replay, charting, and research observations remain valid even when live actionable suggestions are unavailable.

### 4.2 Data licensing and provider assessment

**PROPOSAL** — Before storage or display, every source has a row in `config/entitlements.yaml`. WP-4 storage and WP-6 display/replay consumers will enforce those decisions at their boundaries. The row records store/display/retain/redistribute rights, live versus delayed status, rate limits, tier, schema consistency between live and history, and permission to retain provider payloads. Rights are `allowed`, `denied`, or `unknown`; unknown is fail-closed. The IBKR target row keeps live rights unknown and therefore authorizes no live storage or display. Raw OPRA redistribution is schema-invalid.

**PROPOSAL** — Read-only data adapters:

- Authenticate to one provider.
- Preserve original payloads.
- Assign receipt timestamps.
- Preserve provider event and receive times and sequence IDs.
- Map symbols and instrument definitions.
- Quarantine malformed records.
- Report heartbeats and disconnects.
- Reconnect without silent gaps.
- Preserve corrections and revision identity.

**PROPOSAL** — Chain records carry expiration, strike, call/put, bid/ask and sizes, traded volume, open interest, IV, and vendor Greeks. Missing values are null with a reason.

Provider facts and owner decisions:

- **VERIFIED** — ThetaData documents FREE historical EOD data, first access 2023-06-01, and a one-day delay. Source: [official subscriptions documentation](https://www.thetadata.net/docs/Articles/Getting-Started/Subscriptions.html), accessed Dec 10, 2026.
- **TODO: verify** — ThetaData FREE index-data access is reported unavailable; its page gives conflicting 30 requests/minute in a table and 20 in text. Resolve the discrepancy and confirm index entitlements. [Official subscriptions documentation](https://www.thetadata.net/docs/Articles/Getting-Started/Subscriptions.html), accessed Dec 10, 2026.
- **VERIFIED** — Unusual Whales lists API Basic at $150/month, two years of history, and no daily request cap; WebSocket streaming is listed for Advanced. Source: [official API pricing](https://unusualwhales.com/public-api), accessed Dec 10, 2026.
- **TODO: verify** — An undated Unusual Whales changelog is reported to say Basic has 40,000 requests/day; the changelog is undated and its source URL is not yet linked.
- **VERIFIED** — API Basic and API Advanced allow 3 REST requests in flight. A request past that limit returns HTTP 429 `concurrent_limit_exceeded`. Sources: [Unusual Whales API/pricing](https://unusualwhales.com/public-api) and [API conventions](https://api.unusualwhales.com/docs/conventions), accessed Dec 16, 2026. The conventions page says it was last modified December 4, 2026.
- **TODO: verify** — Flow-alert coverage for SPX, and whether SPXW contract quotes exist. Conventions say index tickers are supported on greek and exposure endpoints and return HTTP 422 on raw quote or OHLC. [API conventions](https://api.unusualwhales.com/docs/conventions), accessed Dec 16, 2026.
- **Owner-confirmed (Dec 14, 2026)** — moomoo is the primary live intraday source. SPX index price and VIX are live. SPXW live bid/ask, sizes, Greeks, IV, open interest, and volume come from the snapshot call, not the quote call. There is no chain-list endpoint, so CERES builds SPXW contract codes around the money and requests that ladder in one snapshot call. Vendor Greeks and IV are informational only.
- **TODO: verify** — Related-market context source selection and rights.
- **TODO: verify** — Databento OPRA history before 2023-03-28 is reported subsampled and unsuitable for tick/one-second work; OPRA is disabled under the $0 baseline. Confirm the date, timestamp flags, licensing, and current plan. [Databento OPRA documentation](https://databento.com/docs/venues-and-datasets/opra-pillar).

**PROPOSAL** — Keep open-position symbols pinned in any bounded subscription cache; do not silently evict them.

**Owner-confirmed (Dec 14, 2026)** — IBKR is a read-only backup and intel
source, never a trading source. Delays are ES 600s, SPX index and options
900s, and SPY real-time. ES has no live subscription. Timestamp contracts for
those instruments are strict-replay eligible with the delays applied.
ThetaData's FREE plan is end of day only, with history from 2023-06-01, a
one-day delay, no intraday, and paid-only endpoints refused. FRED is daily
risk-free rates, end of day, with no intraday. Databento is disabled, Unusual
Whales is a planned flow source and is not yet wired, and Benzinga is
human-use only and is never scraped. The registry is not enforced at
runtime yet. Fetch code will call `require_registered_source` later, before
a source can be used. Until that call exists, a row here does not admit or
block a fetch. The intended rule is that a source is usable only when the
registry lists it and marks it enabled. WP-4 still selects only the synthetic
adapter boundary; it does not connect to a provider or place an order.

**TODO: verify** — IBKR chain completeness, pacing, history, licensing,
retention, display, and cost remain unstated, so those matrix dimensions stay
unknown. Synthetic fixtures are not evidence for any live capability.

**PROPOSAL** — `config/source-capabilities.yaml` requires all matrix
dimensions; missing or duplicate dimensions are invalid. Anything requiring
live SPXW quotes remains blocked until the owner-confirmed moomoo row and its
entitlement tests are the selected path for that use. Delayed data never
proves live readiness.

### 4.3 Canonical data contracts

**PROPOSAL** — Preserve these six canonical contracts:

- `MarketEvent`
- `MarketSnapshot`
- `FeatureSet`
- `EvidenceClaim`
- `AnalysisResult`
- `TradeSuggestion`

Do not add aliases: `MarketData`, `CurrentMarket`, `SnapshotData`, or `MarketContext`.

Versioned subordinate records are `InstrumentDefinition`, `Bar`, `Zone`, `StructureState`, `FlowState`, `Scenario`, `PositionObservation`, `ChartDelta`, `PolicyDecision`, `AuditRecord`, and `ReplayManifest`.

Use Pydantic or JSON Schema at trust and IPC boundaries. UTC int64 nanoseconds are internal timestamps. Prices use integer ticks or scaled decimals with tick size, multiplier, and currency. Money and quantity use exact arithmetic.

#### 4.3.1 Timestamps and availability

`MarketEvent` keeps:

- `event_time_utc`
- `provider_time_utc`
- `received_time_utc`
- `available_time_utc`

The available timestamp is the first moment the record is observable under the stated live or replay policy. Strict replay excludes records with unknown intraday availability.

**TODO: verify** — Databento OPRA `ts_event` is reported as consolidator block time, `ts_recv` as NY4 capture, `ts_in_delta` as zero/unused, and definition expirations as date-only at UTC midnight; validate from current vendor docs and fixtures. [Databento OPRA documentation](https://databento.com/docs/venues-and-datasets/opra-pillar).

**PROPOSAL** — FRED/ALFRED observations with date-only timestamps become usable at 08:00 ET on the next business day unless an exact release calendar provides earlier same-day availability. This conservative policy intentionally loses same-day information. [FRED release documentation](https://fred.stlouisfed.org/docs/api/fred/releases.html).

Event types include `flow`, `news`, `filing`, `macro`, `position`, `fill`, and `bar`.

Provider timestamp mappings must be documented in the canonical contracts reference.

**Owner-confirmed (Dec 14, 2026)** — IBKR strict replay applies the declared
delays: ES 600s, SPX index 900s, SPXW options 900s, and SPY real-time. The
contracts do not name a vendor timestamp field. A synthetic fixture uses
fictional UTC-nanosecond fields only and cannot enable live or replay
eligibility.

**PROPOSAL** — `config/timestamp-contracts.yaml` contains versioned,
source/record-specific mappings for all four canonical timestamps. Every
contract declares strict-replay eligibility and must exclude unknown intraday
availability. IBKR's declared-delay contracts are strict-replay eligible.
Moomoo availability stays unknown and is excluded from strict replay.

#### 4.3.2 TradeSuggestion and EvidenceClaim

`EvidenceClaim.claim_type` includes `suggestion`. Actionability is:

- `informational-only`
- `suggestion-owner-manual`

Claims carry structured predicates: metric, unit, relation, observed value, snapshot, freshness, and uncertainty.

`TradeSuggestion` is the sixth canonical contract and includes a unique versioned ID; ticker and instrument identity; contract and alternatives; direction; entry range or limit; stop; underlying and contract invalidation; target ladder; fees; maximum loss; whole-contract size; evidence IDs; expiry; rejection reasons; owner-config version; policy-decision ID; snapshot ID; model IDs; and code version.

Unknown or unlimited maximum loss means no live suggestion.

`AnalysisResult` includes suggestions, owner-config version, abstention, and abstention reasons.

### 4.4 Provider adapters

**PROPOSAL** — Adapters are read-only in the advisory runtime. Supported read-only and manual inputs are:

- Licensed market and option data.
- SEC EDGAR.
- FRED/ALFRED.
- Official Cboe and agency calendars.
- Owner-confirmed fills and statement/CSV imports.
- Optional read-only brokerage reconciliation if the owner approves and a negative capability test proves no write path.

No unofficial scraper or order-capable credential is allowed.

**PROPOSAL** — Default to manual authenticated fill confirmation plus statement/CSV import. User-confirmed fills remain pending reconciliation; reconcile on stable ID, quantity, timestamp, corrections, and duplicates. Never auto-net an ambiguous duplicate or fabricate broker state. If sync is unavailable, the Guardian continues declared-position monitoring and displays “check your broker”.

- **VERIFIED** — SnapTrade's portal defaults `connectionType` to `read` (“Data access only”); its docs say read-only OAuth cannot create a trading-enabled connection. Source: [official connection portal](https://docs.snaptrade.com/docs/implement-connection-portal), accessed Dec 10, 2026.
- **VERIFIED** — SnapTrade currently lists Build at $0 for up to five connections and Launch at $100/month plus $2 per connected user/month. Source: [official pricing](https://snaptrade.com/pricing), accessed Dec 10, 2026.
- **VERIFIED** — SnapTrade says Robinhood trade detection is available at intervals of five minutes or longer, scheduled near regular market hours (about 9:00 a.m.–4:30 p.m. America/New_York), and is not a contractual delivery SLA. Source: [official trade detection](https://docs.snaptrade.com/docs/trade-detection), accessed Dec 10, 2026.
- **TODO: verify** — SnapTrade personal-use terms, option-position/fill/correction field coverage, data-storage permissions, and negative write-path test. [Official pricing](https://snaptrade.com/pricing), [connection portal](https://docs.snaptrade.com/docs/implement-connection-portal). Accessed Dec 10, 2026.
- **VERIFIED** — Robinhood's official help explains that an external agent can place orders, including options, in an Agentic/MCP account; this is not a read-only integration. Sources: [external-agent onboarding](https://robinhood.com/us/en/support/articles/onboarding-an-external-agent/), [trading with your agent](https://robinhood.com/us/en/support/articles/trading-with-your-agent/), accessed Dec 10, 2026.
- **TODO: verify** — Reported by owner research (unverified): Robinhood's MCP gives read access to accounts, positions, balances, and order history while exposing `place_option_order`, `cancel_option_order`, and `exercise_option`; confirm these exact scopes/tools and whether a read-only credential exists. Do not use unless read-only scope is officially documented. [Official external-agent onboarding](https://robinhood.com/us/en/support/articles/onboarding-an-external-agent/), [trading with your agent](https://robinhood.com/us/en/support/articles/trading-with-your-agent/), accessed Dec 10, 2026.
- **TODO: verify** — Robinhood's Trading API is reported crypto-only. [Official Robinhood Crypto API](https://docs.robinhood.com/crypto/), accessed Dec 10, 2026.
- **TODO: verify** — No order, staging, cancel, modify, exercise, or broker-write endpoint may be imported or called in the advisory runtime; a negative capability test must prove no order-capable credential exists on the host.

**PROPOSAL** — Automated sync is an owner decision, not a prerequisite.

**PROPOSAL** — WP-4's `IbkrSyntheticReadOnlyAdapter` is a pure-data boundary.
It accepts an allowlisted synthetic SPXW fixture, a fail-closed entitlement,
and a source/record timestamp contract. It assigns receipt and availability
only at that synthetic system boundary. Disconnect, staleness, red/unknown
quality, or denied/unknown entitlement suppresses normalized output. The
adapter exposes no transport, network, credential, or broker-write surface.

### 4.5 Storage architecture

**PROPOSAL** — Use Bronze/Silver/Gold data:

- Bronze: raw and append-only where licensing permits.
- Silver: normalized, revision-aware, duplicate-aware.
- Gold: features, chain summaries, zones, and state.

**PROPOSAL** — Bronze, Silver, and Gold use separate immutable Parquet roots.
Every write is checked by the source `allows_storage()` decision at the
effective UTC time. Record classification is explicit: Bronze is raw, Silver
is normalized, and Gold is derived. Bronze additionally requires an allowed
provider-payload right and a raw entitlement classification. Silver records
carry record ID/revision in a transactional index, allowing later revisions
while rejecting an exact duplicate. Gold stores derived state separately from
capture; disposable UI frames are not durability records.

**Owner-confirmed (Dec 11, 2026)** — System42 uses Python 3.12.9 with
CPython-bundled SQLite 3.47.1, so CERES must not depend on that vulnerable DLL
for WAL durability. WP-6 bundles APSW, including its own fixed SQLite
amalgamation, rather than using the standard-library `sqlite3` module.

Use the bundled APSW SQLite with WAL, one writer, and `synchronous=FULL` for
manual-fill, position, journal, scheduler/job-state, and audit ledgers. Use
Parquet plus DuckDB for local history and Arrow between components.

**VERIFIED** — SQLite WAL documentation confirms a reset bug affecting versions 3.7.0 through 3.51.2 when two or more connections write concurrently; SQLite 3.51.3 is fixed, with backports 3.50.7 and 3.44.6. Source: [SQLite WAL documentation, section 11](https://sqlite.org/wal.html#the_wal_reset_bug), accessed Dec 10, 2026.

**PROPOSAL** — Startup calls the bundled `apsw.sqlitelibversion()`, checks
`apsw.using_amalgamation`, and raises `SQLiteGuardError` (never `assert`)
unless SQLite is at least 3.51.3, or a 3.50.7+/3.44.6+ backport. The owner must
explicitly pass the logged override for an unsafe or non-amalgamated build. CI
runs the same guard on Ubuntu and Windows.

**PROPOSAL** — WP-6 locks APSW 3.54.1.0 and uses SQLite 3.54.1 from its
prebuilt wheel. CPython's SQLite version remains outside the storage path.

**PROPOSAL** — DuckDB's `memory_limit` configures only its buffer manager, not
the Python or DuckDB process as a whole. CERES does not present this setting as
a process-wide cap.

Durability is at-least-once, never claimed exactly-once:

- Commit ledger state and transactional outbox atomically.
- Acknowledge a manual fill only after the durable commit, with a separately
  sampled commit-boundary timestamp.
- Deduplicate consumer redelivery; at-least-once does not imply exactly-once.
- Write Parquet segments through an exclusively created temp descriptor,
  flush/fsync and checksum, publish with an atomic no-clobber hard link, remove
  the temp link, directory-sync the completed name, then register the manifest
  and record/revision index in one APSW transaction. Rollback removes only the
  inode owned by that publication attempt.
- Reject source records that are not unique and contiguous within a segment.
- Read historical Parquet only through checksum-verified manifest entries after
  reading each exact file into memory, hashing those bytes, and parsing the
  same buffer through PyArrow; never pass storage paths through DuckDB glob
  expansion. Require current storage/display entitlement and, for replay,
  strict timestamp admission. Silver consumers may explicitly request
  latest-revision-only rows.
- When a record has a value body, carry `value_body_json` and
  `value_body_sha256` in that same Arrow row and commit the checksum on the
  record index in the same manifest transaction. Do not write a side file.
  A missing pair is a record with no value body and remains valid for older
  segments. A half pair is invalid. Entitlement checks cover the record and
  its body together.
- Recover and quarantine orphan temp, unlisted, and checksum-mismatched
  segments; validate rows and record/revision indexes, and report malformed
  rows, internal gaps, missing files, and cross-segment sequence/time ranges.
- Back up with the SQLite backup API, run `PRAGMA integrity_check`, and test
  restore round trips regularly. Restores refuse an existing database or
  sidecars unless replacement is explicit. The restore writer lock is acquired
  before a second destination check. Replacement preserves the old database
  and sidecars until the new main file and directory sync are durable, and
  rolls them back on any pre-commit failure.

### 4.6 Data-quality and Sentinel service

**PROPOSAL** — Data Sentinel reports Green, Amber, Red, or Unknown for each required dependency:

- Green permits analysis.
- Amber exposes limitations and lowers certainty.
- Red suppresses affected new advice.
- Unknown is Red.

Checks include heartbeat, gaps, stale or invalid quotes, missing instruments, partial chains, crossed or locked quotes, duplicates, out-of-order events, clock drift, session status, halts, corrections, symbol-map failures, disagreement, delayed feeds, entitlement changes, and disk/queue health.

Recovery requires reconnect plus verified backfill or an explicit baseline, reconciliation, and watermark match. A timer is not proof of recovery.

**PROPOSAL** — WP-7 evaluates quote staleness independently per
`source_symbol`, using that symbol's newest `event_time_utc`. Required
instruments, chain membership, and the expected watermark source/value come
from versioned `DependencyRequirement` configuration rather than the feed
signal. Reference quotes are bounded by the same staleness window and
compared to the matching source symbol only.

**PROPOSAL** — WP-7 implements this gate as the pure `ceres_sentinel`
package. Strict contracts keep source and evaluation nanosecond UTC times,
dependency identity, source watermarks, structured reason evidence,
transitions, and suppression decisions. Thresholds have finite int64-safe
upper bounds; exact Decimal values remain strings on the wire. Missing
signals/configuration, unverified registry gaps, and unknown entitlement or
storage state cannot silently authorize analysis.

**PROPOSAL** — WP-7 consumes WP-3 `EntitlementRegistry`, WP-5
`ceres_registry.Registry.session_at()`, and WP-6 `RecoveryReport` values
through narrow translations. It does not copy provider rights, market hours,
or storage recovery rules. The session translation therefore follows
effective-dated registry revisions and treats `todo-verify` calendar facts
as fail-closed Unknown. Storage translation combines WP-6 recovery,
quarantine, and gap evidence with explicit disk/queue observations.

**PROPOSAL** — A state moving from Red/Unknown to Green must carry reconnect
evidence, a verified backfill or explicit owner/system baseline,
reconciliation completion, and matching observed/expected/current
watermarks. The gate stays Red while any proof is absent, even if the clock
advances. Synthetic tests cover the negative timer-only case and every
recovery proof independently.

**PROPOSAL** — The evaluator revalidates each request from wire values at
entry, preventing `model_copy`/`model_construct` from bypassing strict enums
or bounds. `DependencyHealth` validates that status, effective status,
publication action, suppression flag, and certainty are mutually consistent.
A previous record is continuity evidence only when dependency ID, kind, and
source match, its evaluation precedes the current evaluation, and its age is
within `heartbeat_timeout_ns`; otherwise it is treated as absent and all four
recovery proofs are required. The prior record carries an exact
evaluation/configuration/requirement/dependency continuity token; a
caller-mutated token is treated as absent. `DependencyHealth` rejects a
reported source time later than its own evaluation. Cold-start reconnect age
is bounded by the same window. Expected watermark configuration is accepted
only for provider-feed and storage dependencies; session and entitlement
requirements reject ambiguous watermark expectations.

**PROPOSAL** — Previous health is a quarantine input at the wire boundary,
not a request-fatal nested contract. Malformed members are discarded
individually, every occurrence of a duplicated dependency ID is discarded,
and AMBER history whose certainty does not match the current configuration
is discarded. Strict `DependencyHealth` remains required for every accepted
record. If no usable prior remains, current Green/Amber diagnostics require
the complete reconnect, baseline, reconciliation, and watermark proof set.

**PROPOSAL** — Reconciliation and watermark fingerprints are computable
SHA-256 values over purpose, dependency ID, observed watermark, and the
deterministic dependency fingerprint. Raw-OPRA entitlement use requires
`verified` status. Sequence gaps are Amber only through the configured
100-record maximum; larger gaps are Red. Cross-source disagreement and Amber
certainty constraints are explicit exclusive decimal bounds in JSON Schema.

### 4.7 Replay engine

**PROPOSAL** — Replay is availability-time ordered and prefix deterministic.
It shares live feature code and never grants future visibility.

The replay engine supports:

- Pause, resume, and step.
- Reordered, duplicate, delayed, corrected, and gap-filled fixtures.
- Exact snapshot reconstruction.
- Source watermarks and a run manifest.
- Late-correction revisions that do not alter an as-known snapshot.

**PROPOSAL** — WP-8 reads only checksum-verified, entitlement-authorized,
manifest-backed normalized Silver Parquet rows through `DuckDBHistoryReader`
and persists resumable state through the APSW `SqliteStorage` ledger. Bronze
remains the immutable raw storage boundary and is not admitted into canonical
replay; it never provides a raw-provider or raw-OPRA bypass. Direct sequential
synthetic processing requires an explicit owner-confirmed,
`synthetic-only=True` authorization bound to the source, record type, and
entitlement policy. Its strict ordering key
is `(available_time_utc, received_time_utc, provider_time_utc,
event_time_utc, source, canonical_symbol, source_symbol, sequence_number,
record_id, revision, correlation_id, entitlement policy, storage
classification, canonical record SHA-256)`;
the order is prefix-stable and independent of Python hash iteration. The
source watermark is the maximum admitted `available_time_utc`. Equal
availability ties are resolved only by the remaining key.

**PROPOSAL** — WP-8 exposes accepted, duplicate, out-of-order, late-arrival,
sequence-gap, data-gap, time-gap, correction, sequence-conflict, and invalid
dispositions.
Duplicates, late arrivals, and arrivals older than the persisted availability
watermark do not mutate as-known state. Revisions with a higher record revision
publish only a later snapshot and retain the prior snapshot disposition.
Conflicting records for the same source/instrument/sequence fail closed with
both payload fingerprints. Future rows are removed before validation,
ordering, hashing, manifest identity, state mutation, result emission, or
checkpointing; they do not create an `unavailable` result record.

**PROPOSAL** — Direct sequential and manifest-backed replay apply the same
entitlement registry, strict timestamp contract, and effective-dated registry
session/calendar boundary. Closed, halted, unknown, `todo-verify`, expired, or
unregistered facts cannot become permitted output. The inner canonical
`MarketEvent` must match the outer stored record's four UTC timestamps,
correlation ID, entitlement policy, identity, source/symbols, and sequence.

**PROPOSAL** — Every accepted boundary is gated by a deterministic
`ceres_sentinel` request bound to the same correlation ID, code version, and
`available_time_utc`. GREEN permits the informational snapshot, AMBER degrades
its certainty, and RED/UNKNOWN suppress its analysis; a replay aborts if the
verdict conflicts with red/unknown event quality, an explicit data gap, or a
closed/halted registry session. The newest validated health record for each
dependency is persisted in replay state and supplied as `previous_health` on
the next boundary. A changing operational expected watermark does not erase
dependency continuity; configuration, source, dependency identity, code,
evaluation ordering, age, and continuity token remain strict. Consequently
RED/UNKNOWN remains suppressed until genuine reconnect, baseline,
reconciliation, and watermark proofs are supplied.

**PROPOSAL** — WP-8 checkpoints contain the full strict replay state plus
run-input, exact selected manifest/revision-index, state, and envelope SHA-256
evidence. Resume validates the checkpoint envelope with Pydantic, verifies its
caller-injected HMAC-SHA-256, and linearly re-derives gate suppression,
snapshots, source watermarks, active events, dependency health, requirements,
and replay counters from the canonical admitted prefix. It then continues
without re-evaluating Sentinel for pre-checkpoint events. Mutable replay
accumulation plus one final strict model materialization keeps the state-update
path linear after canonical log-linear sorting. No checkpoint key is stored in
code, schema, or durable output; synthetic tests use a non-secret test vector
and a real local runtime must inject owner-local key material. Missing or wrong
key, wrong epoch, seed, source, code version, run input, manifest, gap limit,
stale checkpoint, corruption, prefix mismatch, or derived safety-invariant
mismatch fails closed. Canonical JSON bytes, rather than Python object
equality, are the live/replay and repeated-run parity evidence.

### 4.8 Instrument registry and trading calendar

**PROPOSAL** — The instrument registry is versioned and effective-dated. Store product identity, multiplier, price increment, settlement style and value, expiration calendar, session schedule, source, and valid-from/valid-to timestamps. Do not hard-code market hours in code.

- **VERIFIED** — Cboe lists a $100 multiplier, regular trading hours 9:30 a.m.–4:15 p.m. ET, and GTH 8:15 p.m.–9:25 a.m. ET for SPX. Sources: [Cboe SPX specifications](https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications), [Cboe US options hours and holidays](https://www.cboe.com/about/hours/us-options/), accessed Dec 10, 2026.
- **VERIFIED** — Cboe lists XSP as one-tenth the SPX index value and a $100 contract multiplier. Source: [Cboe XSP specifications](https://www.cboe.com/tradable-products/sp-500/xsp-options/specifications), accessed Dec 10, 2026.
- **VERIFIED** — Cboe lists SPXW expiration trading through 4:00 p.m. ET on regular expiration days and 1:00 p.m. ET on half-day holidays. Source: [Cboe SPX specifications](https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications), accessed Dec 10, 2026.
- **VERIFIED** — Cboe GTH opens Sunday evening at 8:15 p.m. ET. Source: [Cboe Global Trading Hours](https://www.cboe.com/about/global-trading-hours/), accessed Dec 10, 2026.
- **VERIFIED** — Cboe notice id=61537 says SPXO expires at the open and settles to SET, sharing SPX's schedule except for the final-trading-day cutoff described in the notice. Source: [Cboe Notice 61537](https://www.cboe.com/notices/content/?id=61537), accessed Dec 10, 2026.
- **TODO: verify** — Registry tick/settlement details for SPX, SPXW, SPXO, and XSP: SPX/SPXW ticks of $0.05 below $3 and $0.10 at/above $3; XSP tick $0.01; SPXW PM settlement at expiration close (4:00 p.m., 1:00 p.m. half days); SPX/SPXO AM settlement to SET; XSP PM settlement at one-tenth the official SPX close; cash delivery the next business day. Confirm current product rules, XSP rounding, and exceptions before implementation. Sources: [Cboe SPX specifications](https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications), [Cboe XSP specifications](https://www.cboe.com/tradable-products/sp-500/xsp-options/specifications), [Cboe SPXO notice](https://www.cboe.com/notices/content/?id=61537).

**PROPOSAL** — Use `America/New_York` and a versioned, effective-dated calendar configuration with Cboe defaults for RTH, GTH, holidays, early closes, and product expiration schedules. GTH opens Sunday evening; keep RTH, GTH, curb, and overnight distinct. Never encode market hours as constants in application logic.

**TODO: verify** — Use `exchange_calendars` for equity calendars only; layer Cboe options holidays, early closes, expiration schedules, and GTH explicitly because the package is not a Cboe options calendar. Confirm package coverage against [exchange_calendars repository](https://github.com/gerrymanoim/exchange_calendars). The official Cboe schedule takes precedence.

## 5. Deterministic features and AMSE

### 5.1 Feature-engine design principles

**PROPOSAL** — Every feature records definition, inputs, event-time rules, warm-up, missing-data behavior, cadence, version, expected range, tests, owner, rationale, and limitations.

Greek records include source, assumptions, timestamp, rate, volatility, time-to-expiration convention, dividend assumption, and vendor/internal origin.

Candidate zones are ranges with provenance, method, invalidation, and expiry. Entry, stop, and target derive from zones and invalidation through deterministic code.

### 5.2 Underlying and index features

**PROPOSAL** — Implement VWAP, opening-range breakout, key levels, breakout versus fakeout, swing structure, compression/expansion, volume and spread/liquidity, IV skew/term structure/changes, stale/missing-chain counts, and quote-quality statistics.

**PROPOSAL** — Treat SPX as a calculated index: do not infer native trade volume, VWAP, or order flow from it. ES/SPY transaction volume and VWAP are separate, labeled context.

### 5.3 Related-market context

**TODO: verify** — ES, SPY, volatility measures, breadth, and a short correlated-market list are candidate context sources. Select licensed sources before use.

Outputs are Agreement, Disagreement, No meaningful relationship, or Insufficient data. Never claim causality.

### 5.4 Options-chain features

**PROPOSAL** — Required data includes chain completeness, strike spacing, quotes, sizes, trades, IV, open interest, and vendor Greeks. GEX is a scenario estimate, not observed dealer inventory.

#### 5.4.1 Pricing and Greeks

**PROPOSAL** — Price European index options with Black-76 using an explicit forward, discount factor, volatility, and time-to-expiration convention. Handle American-style ETF/equity options with a validated early-exercise-capable model; do not apply European assumptions silently.

**PROPOSAL** — Solve implied volatility with a bounded, bracketed root finder, explicit no-solution/invalid-quote reasons, and documented tolerances. Cross-check prices and Greeks against an independent QuantLib implementation using golden cases.

**PROPOSAL** — Every Greek and IV record is versioned and carries vendor-versus-internal origin, formula/model version, timestamp, underlying/forward source, rate, volatility input, dividend assumption, exercise style, settlement convention, day-count convention, time zone, and time-to-expiration rule. Vendor values retain their own source and are never silently substituted for internal values.

### 5.5 AMSE

**PROPOSAL** — AMSE is the deterministic candidate-zone engine. It owns `Zone`, `StructureState`, `FlowState`, `Scenario`, and `ChartDelta`.

1. Every observation is available no later than the replay clock.
2. Bars in `[start,end)` require source completion and watermark checks; in-progress highs/lows are provisional.
3. Pivots confirm only after bars to the right close.
4. Corrections create revisions, never silently replace as-known snapshots.
5. Count a zone interaction only after that zone was known; for a coarse bar straddling creation, use event data or skip it.
6. Session boundaries use the versioned calendar config; keep RTH, GTH, overnight, and empty sessions separate. Never invent bars for an empty session; distinguish no trades from a missing feed.
7. An index mark is not a transaction.
8. Candidate levels include prior-session extremes, weekly levels, overnight/premarket extremes, opening ranges, confirmed swings, directional-change pivots, event/session VWAP, volume-profile nodes, gaps, consolidation edges, retests, and option strike concentrations.

**PROPOSAL** — Candidate zone half-width is `max(k_tick*tick, k_atr*ATR, k_spread*spread)`, rounded outward from complete bars. Geometry is frozen by version; a change creates a new version and tombstones the previous one. Merge only overlapping zones with compatible source/session/timeframe under a bounded span, complete-link deterministic ordering, and no correlated-feature double counting.

Zone evidence score and relevance are separate; a score is not a probability unless calibrated. Lifecycle states: CANDIDATE, ACTIVE, TESTING, BREAK_PENDING, ACCEPTED, RETEST_HELD, FAILED/REJECTED, SUPERSEDED, EXPIRED, RETIRED. A wick is an excursion, not a breakout. A break requires closes beyond the edge plus a buffer for k consecutive closes or a validated time/volume alternative. Use hysteresis and dwell time. Bound active zones, pin those used by open positions, and visibly degrade if pinned zones exceed capacity.

Per-timeframe trend state is UNKNOWN, UP, DOWN, RANGE, TRANSITION, or MIXED; phase is separately IMPULSE, PULLBACK, CONSOLIDATION, BREAK_PENDING, ACCEPTED, or FAILED. A lower-timeframe reversal is not a higher-timeframe reversal until higher-timeframe invalidation criteria are met.

Fixed thresholds and static charts are the baseline. Adaptive thresholds using past-only volatility, change points, or regimes must beat the baseline tournament, run in shadow, receive owner approval, and never self-modify. Log parameter changes with effective time, training range, model hash, and rollback version. Do not claim to predict a reversal before it happens.

Order-flow imbalance uses only contiguous full quote updates with the correct sequence scope; sampled BBO is not equivalent. Keep signed traded volume (CVD) separate, report unclassifiable trades, and never infer opening/closing flow from volume above open interest or dealer intent from trade side. Trade VWAP uses eligible transactions and a known anchor; bar VWAP is labeled approximate. Cross-market alignment uses maturity-matched basis and past-only synchronized returns; divergence is context, not a veto or causal claim. GEX is an estimate, not observed dealer inventory. **TODO: verify** — Transcribe and test the exact Cont, Kukanov, and Stoikov OFI formula from the paper.

For each scenario, use a pre-existing next barrier, structural invalidation, target ladder, and alternatives. If there is no barrier, target is unknown. A breakout candidate is not an order. Test the first completed five-minute opening range, then 15- and 30-minute variants; there is no mandatory wait until 9:45 ET. Suggestions expire on TTL, dependency change, quote/structure invalidation, or risk-state change; replacements do not mutate the original decision.

**PROPOSAL** — AMSE performance targets to measure: at 10,000 events/s and 100 active instruments, ingestion-to-state p99 <20 ms, structure update p99 <50 ms, alert p99 <250 ms, UI redraw coalesced to 10–30 Hz. Report provider and network latency separately. Critical queue overflow halts dependent outputs; decision events are never silently dropped.

**PROPOSAL** — Evaluation proceeds from contract freeze and golden examples (AM/PM settlement, index vs ETF, DST), through a deterministic prefix-invariant reference implementation tested against delayed/reordered/duplicate/corrected events, gaps, partial bars, and late confirmation; then durable replay and snapshot/delta transport, independent overlay comparisons, and a chronological tournament against prior-day levels, opening range, static pivots, and fixed ATR. Use purged horizons, untouched holdout, bid/ask, fees, delay, bootstrap uncertainty, multiple-testing control, and the full denominator including rejected opportunities. The simple baseline wins ties; no edge is valid. Shadow evaluation and manual promotion follow.

**VERIFIED** — Methodology references (not proof of an SPX edge): [NY Fed, Support for Resistance: Technical Analysis](https://www.newyorkfed.org/research/epr/00v06n2/0007osle.html), [Cont, Kukanov, and Stoikov, The price impact of order book events](https://arxiv.org/abs/1011.6402), [Bayesian Online Changepoint Detection](https://arxiv.org/abs/0710.3742), and [Lightweight Charts series primitives](https://tradingview.github.io/lightweight-charts/docs/series-types). Accessed Dec 10, 2026.

### 5.6 Market-state engine

**PROPOSAL** — The immutable state includes session, structure, trend/range, compression/expansion, volatility, liquidity, zones, options context, event risk, cross-market agreement, data quality, novelty, and uncertainty decomposition.

Unknown novelty or out-of-distribution input abstains.

### 5.7 Baseline models

**PROPOSAL** — The baseline is deterministic rules plus logistic regression, change-point detection, clustering, quantile buckets, robust z-scores, isolation forest, standardized nearest neighbors, isotonic or Platt calibration, and novelty distance.

### 5.8 Opportunity Scanner

**PROPOSAL** — The fast path has no LLM dependency. Pipeline: broad inexpensive underlying filter, focused chain acquisition, structure and option economics, account/risk gate, then rank or abstain.

Setup families include opening range, retest, continuation, reversal, catalyst momentum, movers/relative volume, flow anomalies, and cross-market divergence. There is no forced pick count, mandatory news requirement, flow veto, fixed first-15-minute blackout, or universal OI/RVOL/R:R threshold; treat these as research hypotheses unless owner-approved feasibility/risk constraints.

NO_TRADE and holding cash are normal outputs. Re-evaluate on meaningful state changes and expiry plus periodic reconciliation; dedupe alert keys; pin open positions above discovery capacity. The scanner continues deterministic operation if LLMs are unavailable.

### 5.9 Position Guardian

**PROPOSAL** — Position Guardian is a supervised OS process with watchdog, no LLM and no research dependency. It watches manually confirmed or reconciled positions, original thesis/invalidation, owner-declared stop, structure, time/expiry, and quote/Greek quality.

It distinguishes normal pullback, structural warning, and invalidation using causal state. Structural invalidation alerts still fire when option quotes are missing/stale; unsupported premium or P&L values are suppressed. Keep user-declared stops separate from actual order status. It cannot change a stop or claim an exit occurred; it may suggest tighter protection, partial targets, or reassessment only through the Final Verifier.

Uncertain exposure or fill mismatch requires manual confirmation and blocks dependent suggestions. The watchdog alerts if the Guardian dies, including when UI/agents are down. If machine or network is off, no monitoring occurs; tell the owner to check the broker directly.

**PROPOSAL** — The offline implementation is `ceres_guardian`. It evaluates an injected `as_of_ts` and does not place, stage, transmit, cancel, modify, or claim an exit. It is not a `TradeSuggestion` producer. Review prompts are read-only and require Final Verifier review. Broker closeout warnings apply only to `PHYSICAL_STANDARD` and `PHYSICAL_LATE_CLOSE`. `CASH_INDEX_PM` and `CASH_INDEX_AM` never receive that warning. AM settlement warns from the injected prior-session RTH close through the curb cutoff, including Thursday SPX and Tuesday VIX/SPXO session dates. Half-day and holiday clocks are injected; they are not invented by the evaluator.

**VERIFIED (with source link)** — Default clocks live in configuration, not evaluator literals. Robinhood best-effort closeout starts at 15:30 ET for standard physical options and 15:45 ET for late-close names; index options are exempt. Cboe RTH for SPY/QQQ/IWM options runs to 16:15 ET, and the Curb hard cutoff is 17:00 ET. SPX AM-settled contracts cease trading on the prior business day. Sources, accessed 2026-12-12: [Robinhood options trading hours](https://robinhood.com/us/en/support/articles/options-trading-hours/), [Cboe US options hours](https://www.cboe.com/about/hours/us-options/), [SPX specifications](https://www.cboe.com/en/tradable-products/sp-500/spx-options/spx-specifications/).

**TODO: verify** — The regular-day customer DNE deadline of 17:00 ET is a supplied default, not a confirmed broker guarantee. `dne_guaranteed_on_half_day` is false. The proposed half-day DNE clocks (13:00 ET STANDARD, 13:15 ET LATE_CLOSE) are UNVERIFIED and emit `half-day-dne-unverified`. Whether the broker accepts Curb orders after 16:15 ET is unresolved.

## 6. Transparent models and evaluation

Model work starts only after deterministic replay and feature foundations exist. Training never occurs in the advisory runtime.

### 6.1 Research simulator and backtesting

**PROPOSAL** — Split runtime and research environments. Begin with a small hand-checked simulator using an exact cash ledger, signed quantity, multiplier, fees, settlement, partial fills, and owner-configured account-type/options-level rules. Golden cases are computed independently.

**PROPOSAL** — All simulated orders and fills remain inside an isolated offline research simulator with no broker adapter, credential, or advisory-runtime import path. A negative test must fail if any live node or broker adapter is imported by the simulator or advisory runtime.

**TODO: verify** — NautilusTrader option expiry behavior and version-specific margin-account spread behavior. Reported by owner research (unverified): spread legs skip short-sale checks and an insufficient-cash error can stop a run; discard errored runs. Keep Nautilus offline only; test its exact version/multiplier and hand-computed payoff unit. Supply the official settlement value to `CONTRACT_EXPIRED`; compute payoff from that value and never use a raw index level as an option's price. A missing settlement reference invalidates the run or leaves settlement pending, never silently substitutes a cached underlying. Keep `liquidity_consumption=false` if required for spread simulation and independently check size against displayed quotes. [NautilusTrader options documentation](https://nautilustrader.io/docs/latest/concepts/options/).

**TODO: verify** — LEAN/QuantConnect may be an independent cross-check. Reported by owner research (unverified): US index-option data licensing separately for SPX and SPXW, minute history, per-ticker/day/per-data-type QCC charges through the CLI, and cloud access on a paid organization tier; confirm current licensing and annual cost before use. [QuantConnect index options data](https://www.quantconnect.com/docs/v2/lean-cli/datasets/quantconnect/index-options).

**TODO: verify** — VectorBT is reported as Apache-2.0 with Commons Clause; verify the exact package/repository license and restrictions before use. If approved, use for screening only, not realistic returns, and pair with Optuna without tuning the final test period. Automated strategy optimization is gated and excluded from first release. [VectorBT repository](https://github.com/polakowo/vectorbt), [Optuna](https://optuna.org/).

**PROPOSAL** — Each backtest includes bid/ask, commissions, slippage, and fill delay. Baseline buys at ask and sells at bid after signal availability plus decision/manual delay; run sensitivity at 1, 5, 15, 30, and 60 seconds and owner-measured delay. Include fees, additional slippage, displayed size, partial/rejected fills, and stop gaps. No midpoint-only P&L, guaranteed stops, or unsupported price improvement. Use whole contracts and settled-cash rules. Compare isolated full-settled-capital stress and owner-constrained profiles; neither modifies advisory risk policy.

### 6.2 Promotion gate

**PROPOSAL** — Model tournament order: deterministic baseline; logistic/linear; trees and ensembles; gradient boosting; regime switching; sequence/foundation models only with durable improvement. Challengers may include LightGBM, CatBoost, TabICLv2, HAR-RV, GARCH, MAPIE, and River for monitoring only; River does not automatically retrain.

**TODO: verify** — Use `arch>=9.0.0` only after confirming the reported Nov 11, 2026 release and API behavior. The version is reported to change SPA/StepM default studentization; confirm that `SPA.better_models` is a method and `StepM.superior_models` is a property read after compute. [Official arch project on PyPI](https://pypi.org/project/arch/), [arch documentation](https://arch.readthedocs.io/).

**TODO: verify** — Kronos is reported to use MIT code and weights, with its project README stating AAAI 2026 acceptance; the proceedings page was not verified. Keep it out of promotion candidates until the official repository license, model card/weights license, and proceedings entry are checked. [Kronos project repository](https://github.com/shiyu-coder/Kronos), [AAAI proceedings](https://ojs.aaai.org/).

**TODO: verify** — TimesFM 2.5 licensing/weights and the non-commercial, non-production restriction reported for TimesFM 3.0 must be checked against the exact model card/license before use. [Google TimesFM repository](https://github.com/google-research/timesfm).

**PROPOSAL** — Promotion requires prospective labels; chronological temporal validation; leakage checks; positive net expectancy after costs; beating cash and the incumbent; calibrated probabilities; stress tests and slices for session phase, volatility, liquidity, chain completeness, and data quality; drawdown limits from owner config; complete model card; forward shadow period; rollback plan; and manual owner approval.

**PROPOSAL** — Never promote on simulated profit alone. **TODO: verify** — The owner decides whether to retain the separate 21-field model-card template.

**PROPOSAL** — Ablate quant-only vs. a single LLM vs. the specialist team. Remove agents from the critical path if they add no measured value. Champion/challenger use identical snapshots and periods; challengers remain hidden until approved.

## 7. Evidence graph and specialist reasoning

### 7.1 v2 specialist roles

**PROPOSAL** — The 12 specialist roles map to bounded subgraphs:

| v1 role | v2 subgraph |
| --- | --- |
| Structure Analyst, Breakout Skeptic, Consolidation Analyst, Cross-Market Analyst | Technical |
| Options Context Analyst | Options |
| Event-Risk Analyst | Catalyst |
| Scenario Challenger, Research Council | Scenario |
| Evidence Synthesizer | Evidence Synthesis |
| Explanation Agent | Explanation |
| Behavior Coach | Owner reflection only |
| Post-Session Reviewer | Post-Trade Review |

Historical and Position Analysis are new subgraphs. Opportunity Scanner review is new.

**PROPOSAL** — The graph carries immutable snapshot IDs. Nodes carry ID, type, source, snapshot, timestamp, version, confidence, expiration, and provenance. Edges support, contradict, derive, supersede, invalidate, depend, or duplicate evidence.

**PROPOSAL** — Every graph has call, retry, timeout, token, schema-validation, fallback, termination, and tool allowlists. News and web text are untrusted data.

### 7.2 Behavior and explanation limits

**PROPOSAL** — Behavior Coach may show process reminders and reflection questions from owner-entered checklist and journal data. It must never encourage action or alter risk limits.

**PROPOSAL** — Post-Trade Review distinguishes known at the time, concluded, recorded, later, knowable, and hindsight.

**PROPOSAL** — Explanation Agent cites evidence IDs, states missing inputs, and cannot become more certain than the evidence.

### 7.3 Final Verifier

**PROPOSAL** — The Final Verifier is deterministic code, never an LLM. It owns the former Risk Guardian powers and writes a versioned `PolicyDecision` audit record separately from the publication-decision audit record.

Stage 1: owner-policy decision, operating without agents.

- Reconciled settled cash and permissions.
- Whole-contract size and correlated exposure.
- Maximum loss against intended stops.
- Owner-approved per-trade, daily, and drawdown limits.
- Exercise, assignment, expiry, broker cutoff, and unauthorized structures.
- Allow or deny with reasons, bound to candidate, account-state version, snapshot, and owner-config version.

Stage 2: publication.

- Block Red or Unknown quality outputs.
- Reduce certainty for Amber.
- Suppress stale, expired, unsupported, malformed, or OOD output.
- Independently re-check suggestions against deterministic data, evidence, units, snapshots, entitlements, model promotion, and account freshness.
- Fail closed and revalidate on refresh.

Owner policy cannot change during analysis. The verifier may suppress or downgrade, never create market interpretation or revive an expired suggestion.

## 8. Shadow, MLOps, and CI

**PROPOSAL** — The environment, MLOps, and CI practices in this section are proposed and require implementation evidence.

### 8.1 Environment model

The environment ladder is local runtime, local research, shadow, then advisory use. Codespaces is development and CI only.

No live Guardian, broker credential, or live-market credential belongs in Codespaces.

### 8.2 MLOps lifecycle

MLflow runs in local store only. The promotion bundle is hashed and includes dataset manifest, code commit, lockfile, intervals, seed, trial history, model card, costs, and promotion status.

No MLflow server belongs in live runtime.

### 8.3 CI/CD quality gates

Required gates include:

- Schema and contract tests.
- Numerical and event-order tests.
- Live/replay parity.
- Calibration and temporal validation.
- Agent schema and prompt regression.
- Unsupported-language and security checks.
- Dependency and secret scans.
- Performance and rollback artifacts.

Pin CI actions to commit SHAs and compatibility suites to versions.

Skipped mandatory tests are BLOCK, never PASS.

## 9. Human oversight and team model

**PROPOSAL** — The owner is the sole decision maker. The reviewer functions are implementation review, architecture/governance review, data/model-risk review, security review, and shadow acceptance. A reviewer cannot approve its own change.

No 16-role team or Microsoft learning resources remain in this architecture.

## 10. Skills and agents

**PROPOSAL** — Keep the four reusable skills and role-isolated agents described here, subject to the tool and authority boundaries in section 7.

The repository keeps the four reusable skills:

- contracts-and-replay
- quant-ml-governance
- specialist-agent-design
- validate-and-fault-test

It keeps the Arch Auditor and Phase Builder agents with read/search or implementation limits as defined in their frontmatter.

All agent tools are allowlisted. Agent memory or tools require explicit review.

## 11. MVP and shadow operation

**PROPOSAL** — The MVP is replayable, deterministic, entitlement-aware, and advisory-only.

Required MVP behaviors:

- A live or replay snapshot and source lineage.
- Sentinel and replay recovery.
- AMSE zones and market-state classification.
- Opportunity Scanner and NO_TRADE.
- Position Guardian for manually confirmed or reconciled positions.
- Baseline Final Verifier.
- A read-only dashboard and audit ledger.
- A local journal of owner-entered observations only.

Shadow operation runs without execution access and continues through manual promotion gates.

### 11.1 Dashboard, API and local security

**PROPOSAL** — The local FastAPI service binds to loopback only, uses an authenticated local session/token, validates Origin and Host, enables no cross-origin access, exposes no external port, has no broker-execution controls, and never returns secrets.

**PROPOSAL** — The UI uses React with TypeScript, TradingView Lightweight Charts for live/replay charts, Plotly for research, and WebSocket or SSE for updates. **TODO: verify** — Confirm the exact chart library license and attribution requirements before distribution. [TradingView Lightweight Charts license](https://github.com/tradingview/lightweight-charts/blob/master/LICENSE).

**PROPOSAL** — Chart synchronization sends a committed snapshot, then `ChartDelta` messages with base/new revisions, upserts, and tombstones. Any revision gap requests a fresh snapshot. Coalesce chart redraws only; never coalesce alerts or decision history.

Show four separate modes: live advisory, replay, research, and post-session review. Display provisional, confirmed, expired, and superseded states; origin time versus known time; stale status and source badges; pinned positions; and why a level changed. Never display LLM-generated numeric overlays.

Show data health, uncertainty, evidence for and against, invalidation, scenarios, contract comparisons, and an explicit “no reliable conclusion” state. Alerts carry severity, reason, source time, expiry, evidence link, system state, and acknowledgement. Maintain a terminal/local health view and Guardian warnings independent of the UI.

The journal stores only owner-entered checklist, interpretation, confidence, reasoning, rule adherence, and later observations. Never infer emotions.

## 12. Definition of done

**PROPOSAL** — Definition of done requires:

- Every market fact traces to a licensed source.
- Every feature traces to source events.
- Every model result has a version.
- Every agent claim cites evidence and expires.
- Uncertainty is decomposed.
- Novelty can abstain.
- Red/Unknown data suppresses affected output.
- Replay matches live within documented tolerances.
- No order or broker-write pathway exists.
- Read-only sync has stale-state checks.
- Agent tools are allowlisted.
- Shadow, security, data, and model-risk reviews are signed off.
- Restore, rollback, and recovery runbooks exist.

Live actionable SPXW output remains blocked until the owner selects a validated live quote source and approves the entitlement/cost test.

### 12.1 Accepted build order

**PROPOSAL** — The owner-approved build order is:

1. Contracts and authority.
2. Licensed data and storage.
3. Validation and Data Sentinel.
4. Deterministic replay.
5. Deterministic features, AMSE, and quant engine.
6. Fast-path scanner, Position Guardian, and baseline Final Verifier.
7. Read-only dashboard.
8. Transparent models and isolated offline simulator.
9. Evidence graph.
10. Specialist reasoning and publication verification.
11. Shadow operation.
12. Advisory production.

No downstream feature may depend on an unaccepted contract.

### Phase mapping

| Phase | Build-order steps |
| --- | --- |
| Phase 1 | 1--4 |
| Phase 2 | 5--7 |
| Phase 3 | 8--10 |
| Phase 4 | 11 plus journaling |
| Phase 5 | 12 and operations/runbooks |

### Phase gates

Every phase requires passing mandatory tests and explicit owner sign-off before the next phase. A skipped mandatory test or a required test marked NOT RUN is BLOCK for that capability.

| Phase | Steps | Objective | Acceptance gate and owner sign-off |
| --- | --- | --- | --- |
| Phase 1 | 1–4 | Contracts, authority, licensed adapters/storage, Sentinel, calendar, deterministic replay | Contract and entitlement review; timestamp/availability rules; gap visibility; reproducible replay and watermarks. Owner accepts Phase 1 before Phase 2. |
| Phase 2 | 5–7 | AMSE/quant, scanner, Position Guardian, baseline Final Verifier, read-only dashboard | Deterministic features; stale-data suppression; no write path; suggestion validation; no-conclusion UI state; narrow tests. Owner accepts Phase 2 before Phase 3. |
| Phase 3 | 8–10 | Offline simulator, transparent models, evidence graph, specialist reasoning | Golden simulator cases and isolation; cost-aware temporal evaluation; calibration; schema-valid bounded agents; Final Verifier publication checks; owner approves any promotion. Owner accepts Phase 3 before Phase 4. |
| Phase 4 | 11 plus journaling | Shadow operation, user experience, journal, validation | Shadow completes without execution access; alerts and recovery tested; only owner-entered journal data; no stale publication. Owner accepts Phase 4 before Phase 5. |
| Phase 5 | 12 | Production hardening, operations, runbooks, advisory readiness | Restore/rollback, security/model-risk review, telemetry and performance evidence, entitlement audit, and explicit readiness sign-off. Owner approves advisory use; it does not imply strategy profitability. |

## I. Operating playbook and resource policy

**PROPOSAL** — I.1 through I.4 do not become acceptance facts until measured.

### I.1 Development and release

- GitHub is the source of truth.
- Use short PRs and one issue or phase per branch/worktree.
- Review data authority and temporal correctness first, then risk/recovery, performance, and features.
- Pin Python, Node, and package-manager versions.
- Define supported commands for doctor, test, replay, shadow, start-advisory, status, stop, backup, restore, research, and rollback.
- Use `uv sync --locked` only after a lockfile exists.
- Release bundles contain code commit, lock hashes, migrations, model/feature/policy hashes, entitlement snapshot, and manifest.

### I.2 Daily operation

Before a session: verify calendar, feeds, clock, disk, supervisor, reconciliation, version IDs, and settled cash. **PROPOSAL** — Session rules come from the versioned calendar configuration in section 4.8.

Premarket: scan catalysts and movers, compute provisional levels, and reject stale quotes.

Around releases: invalidate affected scenarios and re-rank at the actual release time.

Regular session: run Guardian and AMSE continuously; trigger agents only on meaningful state changes.

Pre-expiry/close: show product and broker warnings and declared exposure; never promise an exit.

After session: reconcile fills, fees, and cash; seal manifests and review candidates.

Off-session: run offline experiments only without monitored GTH position risk.

If the workstation or network is off, no live monitoring occurs. The owner checks the broker directly.

### I.3 Resources and cost

Measure at 1,000 and 10,000 normalized events/s plus bursts. Report p50, p95, p99, p99.9, CPU, memory, disk growth, queue saturation, recovery, and cost per useful alert.

Reserve OS and Guardian headroom. Apply live memory limits and hard limits to research processes.

New recurring spend defaults to zero. Paid news/social retrieval needs an owner cap.

### I.4 Failure and recovery

- Feed gap: Red/Unknown dependencies, reconnect, bounded backoff, verified backfill or an irrecoverable-gap declaration.
- Broker mismatch: freeze dependent sizing and request manual reconciliation.
- Agent/model down: deterministic fallback, stale unsupported claims rejected.
- Disk full/corruption: stop durable writes, suppress affected output, maintain Guardian warning, test restore.
- Process crash: bounded restart and cursor/outbox recovery.
- UI disconnect: show disconnected and resnapshot.
- Policy/model rollback: stop suggestions, validate and shadow test, owner approval before resume.

## J. Source anchors

Source list and access records. Volatile facts are re-opened at implementation. Only entries labeled VERIFIED below were retrieved from the linked official source on Dec 10, 2026; other sources are explicitly TODO: verify.

- **VERIFIED** — [Cboe SPX specifications](https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications), accessed Dec 10, 2026.
- **VERIFIED** — [Cboe XSP product specifications](https://www.cboe.com/tradable-products/sp-500/xsp-options/specifications), accessed Dec 10, 2026; verified for the one-tenth SPX index value and $100 contract multiplier.
- **TODO: verify** — [Cboe XSP product specifications](https://www.cboe.com/tradable-products/sp-500/xsp-options/specifications), accessed Dec 10, 2026; exact tick, settlement, and rounding details remain to be confirmed.
- **VERIFIED** — [Cboe US options hours and holidays](https://www.cboe.com/about/hours/us-options/), accessed Dec 10, 2026.
- **VERIFIED** — [Cboe Global Trading Hours](https://www.cboe.com/about/global-trading-hours/), accessed Dec 10, 2026.
- **VERIFIED** — [Cboe SPXO notice 61537](https://www.cboe.com/notices/content/?id=61537), accessed Dec 10, 2026.
- **VERIFIED** — Methodology references: [NY Fed, Support for Resistance: Technical Analysis](https://www.newyorkfed.org/research/epr/00v06n2/0007osle.html), [Cont, Kukanov, and Stoikov, The price impact of order book events](https://arxiv.org/abs/1011.6402), [Bayesian Online Changepoint Detection](https://arxiv.org/abs/0710.3742), and [Lightweight Charts series primitives](https://tradingview.github.io/lightweight-charts/docs/series-types). Accessed Dec 10, 2026.
- **VERIFIED** — Robinhood: [settlement and buying power](https://robinhood.com/us/en/support/articles/settlement-and-buying-power/), [onboarding an external agent](https://robinhood.com/us/en/support/articles/onboarding-an-external-agent/), [trading with your agent](https://robinhood.com/us/en/support/articles/trading-with-your-agent/). Accessed Dec 10, 2026.
- **TODO: verify** — Robinhood MCP scopes, exact tools, and read-only credential status: [onboarding an external agent](https://robinhood.com/us/en/support/articles/onboarding-an-external-agent/), [trading with your agent](https://robinhood.com/us/en/support/articles/trading-with-your-agent/). Accessed Dec 10, 2026.
- **VERIFIED** — SnapTrade: [pricing](https://snaptrade.com/pricing), [trade detection](https://docs.snaptrade.com/docs/trade-detection), [connection portal](https://docs.snaptrade.com/docs/implement-connection-portal). Accessed Dec 10, 2026.
- **TODO: verify** — SnapTrade personal-use terms, option-position/fill/correction fields, storage permissions, and negative write-path test: [pricing](https://snaptrade.com/pricing), [connection portal](https://docs.snaptrade.com/docs/implement-connection-portal). Accessed Dec 10, 2026.
- **VERIFIED** — [ThetaData subscriptions](https://www.thetadata.net/docs/Articles/Getting-Started/Subscriptions.html), accessed Dec 10, 2026; verified for FREE historical EOD, first access 2023-06-01, and one-day delay.
- **TODO: verify** — [ThetaData subscriptions](https://www.thetadata.net/docs/Articles/Getting-Started/Subscriptions.html), accessed Dec 10, 2026; index entitlements, conflicting request limits, and paid plan prices remain unverified.
- **VERIFIED** — Unusual Whales: [public API/pricing](https://unusualwhales.com/public-api), accessed Dec 10, 2026; verified for Basic $150/month, two years of history, no daily request cap, and Advanced WebSocket streaming.
- **VERIFIED** — Unusual Whales allows 3 REST requests in flight on API Basic and API Advanced. [API conventions](https://api.unusualwhales.com/docs/conventions) and [public API/pricing](https://unusualwhales.com/public-api), accessed Dec 16, 2026.
- **TODO: verify** — Unusual Whales SPX flow-alert coverage and SPXW contract quotes remain unverified. [API conventions](https://api.unusualwhales.com/docs/conventions), accessed Dec 16, 2026.
- **TODO: verify** — [moomoo OpenAPI quote documentation](https://openapi.moomoo.com/moomoo-api-doc/en/qa/quote.html). Accessed Dec 10, 2026.
- **TODO: verify** — [Databento OPRA documentation](https://databento.com/docs/venues-and-datasets/opra-pillar). Accessed Dec 10, 2026.
- **TODO: verify** — [NautilusTrader options documentation](https://nautilustrader.io/docs/latest/concepts/options/). Access date not yet recorded.
- **VERIFIED** — [Official SQLite WAL documentation, section 11](https://sqlite.org/wal.html#the_wal_reset_bug), accessed Dec 10, 2026.
- **TODO: verify** — [OWASP Secrets Management Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Secrets_Management_Cheat_Sheet.html), accessed Dec 10, 2026.
- **TODO: verify** — [SEC Investor.gov freeriding](https://www.investor.gov/introduction-investing/investing-basics/glossary/freeriding), accessed Dec 10, 2026; page retrieval was blocked, so the exact claim remains unverified.
- **TODO: verify** — [GitHub Codespaces lifecycle](https://docs.github.com/en/codespaces/about-codespaces/understanding-the-codespace-lifecycle), accessed Dec 10, 2026.

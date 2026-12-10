# End-to-End Implementation Plan
0DTE SPX/SPXW Market-Intelligence and Decision-Support Platform

**VERIFIED** — This document's version and section structure must agree with the repository's implementation and the approved owner spec. Source: [this repository](../).
**PROPOSAL** — Architecture, thresholds, tools, schedules, and operating targets below are proposals until implemented and measured. A normative owner risk rule is never invented by a coding agent.
**TODO: verify** — Live quote coverage, provider entitlements, cash-account capabilities, hardware, and external implementation details remain open below.

## 1. Target operating model

CERES is an advisory, replay, research, journaling, and decision-support system. It must never place, stage, transmit, cancel, or modify orders and must never hold or expose an order-capable credential. The owner makes every trading decision.

The system keeps six cooperating planes:

1. Data plane
2. State plane
3. Intelligence plane
4. Reasoning plane
5. Risk and verification plane
6. Experience and learning plane

Deterministic services produce facts. Models produce probabilistic inferences. Agents interpret and challenge evidence. The Final Verifier may suppress or downgrade output. The owner decides.

Three execution paths are required:

- A deterministic fast live path: Data Sentinel, immutable snapshots, AMSE and quant engines, Opportunity Scanner, and Position Guardian.
- An event-triggered reasoning path: bounded LangGraph subgraphs producing structured evidence.
- An isolated offline research path: replay, a reference simulator, cost-aware backtests, evaluation, shadow operation, and owner-approved promotion.

The initial scope is SPX/SPXW 0DTE, with 1--7 DTE comparisons. XSP and SPXO remain in the instrument registry. ES, SPY, QQQ, and NQ are context instruments. Liquid equities and ETFs follow only after the core platform passes its gates.

NO_TRADE is a normal result. The system never forces a number of picks.

### 1.1 Advisory and prohibited behavior

The advisory runtime may describe candidate zones, structure, options context, uncertainty, scenarios, invalidation, data-quality warnings, and owner-configured TradeSuggestion records. Suggestions are advisory text for the owner to act on manually.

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

**FACT** — The owner confirmed on Dec 10, 2026 that his Robinhood account is a cash account.

Robinhood settlement and cash-account restrictions must be modeled without assuming unsupported structures:

- Stocks and options take one trading day to settle.
- A cash account cannot trade with unsettled funds.
- A cash account cannot roll an option by closing and opening in one step.
- Level 3 multi-leg options are not available in a cash account.
- Free-riding rules and Robinhood Good Faith Violation handling require verification.
- Index-option exercise cash arrives the business day after expiration for applicable Cboe products.

**TODO: verify** — The exact single-leg structures allowed in the owner's account.

## 2. Recommended technology stack

### 2.1 Local architecture

**PROPOSAL** — CERES runs locally on one Windows workstation. Codespaces is limited to development, review, synthetic or sanitized licensed fixtures, and CI.

Use:

- Python, Pydantic or JSON Schema, asyncio, APScheduler >=3.11.3,<4, FastAPI, and SQLite.
- Polars, NumPy, SciPy, TA-Lib, and the agreed quant stack.
- Parquet, DuckDB, and Arrow.
- React and TypeScript, TradingView Lightweight Charts, Plotly, and WebSocket or SSE.
- LangGraph only for evidence reasoning after benchmarking against a plain Python DAG.
- Pytest, Hypothesis, Ruff, Pyright, GitHub Actions, uv with a lockfile, and OpenTelemetry.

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

This repository remains a single documentation-and-implementation repository. Conceptual modules are:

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

The existing Phases 1--5 remain unchanged. There is no Phase 0, and this documentation rewrite is not itself a phase.

### 4.1 Product charter

The goal is to find material movers and candidate tickers, assess move direction and options flow, and present advisory TradeSuggestion records for owner review. **PROPOSAL** — No mandatory news, flow veto, fixed opening-minute blackout, universal OI/RVOL/R:R threshold, or forced pick count.

Cash, replay, charting, and research observations remain valid even when live actionable suggestions are unavailable.

### 4.2 Data licensing and provider assessment

Before storage or display, every source has an entitlement row.

**PROPOSAL** — an entitlements registry stores source, store/display/retain/redistribute rights, real-time or delayed status, tier, rate limits, and live/historical schema mapping.

Adapter requirements:

- Authenticate to one provider.
- Preserve original payloads.
- Assign receipt timestamps.
- Preserve provider event and receive times and sequence IDs.
- Map symbols and instrument definitions.
- Quarantine malformed records.
- Report heartbeats and disconnects.
- Reconnect without silent gaps.
- Preserve corrections and revision identity.

Chain records carry expiration, strike, call/put, bid/ask and sizes, traded volume, open interest, IV, and vendor Greeks. Missing values are null with a reason.

Provider facts that remain volatile must be re-opened at implementation:

- ThetaData FREE is end-of-day, delayed one day, first access 2023-06-01, and has no index data.
- Unusual Whales Basic is reported at $150/month with two years of history and three concurrent REST requests.
- moomoo exposes per-tier option subscription quotas and a reported US index-options capability, while US index quotes are not listed as available through the API.
- Related-market context source remains TODO: verify.

### 4.3 Canonical data contracts

**PROPOSAL** — Preserve these five canonical contracts:

- `MarketEvent`
- `MarketSnapshot`
- `FeatureSet`
- `EvidenceClaim`
- `AnalysisResult`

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

Event types include `flow`, `news`, `filing`, `macro`, `position`, `fill`, and `bar`.

Provider timestamp mappings must be documented in the canonical contracts reference.

#### 4.3.2 TradeSuggestion and EvidenceClaim

`EvidenceClaim.claim_type` includes `suggestion`. Actionability is:

- `informational-only`
- `suggestion-owner-manual`

Claims carry structured predicates: metric, unit, relation, observed value, snapshot, freshness, and uncertainty.

**PROPOSAL** — `TradeSuggestion` is canonical and includes a unique versioned ID; ticker and instrument identity; contract and alternatives; direction; entry range or limit; stop; underlying and contract invalidation; target ladder; fees; maximum loss; whole-contract size; evidence IDs; expiry; rejection reasons; owner-config version; policy-decision ID; snapshot ID; model IDs; and code version.

Unknown or unlimited maximum loss means no live suggestion.

`AnalysisResult` includes suggestions, owner-config version, abstention, and abstention reasons.

### 4.4 Provider adapters

Adapters are read-only in the advisory runtime. Supported read-only and manual inputs are:

- Licensed market and option data.
- SEC EDGAR.
- FRED/ALFRED.
- Official Cboe and agency calendars.
- Owner-confirmed fills and statement/CSV imports.
- Optional read-only brokerage reconciliation if the owner approves and a negative capability test proves no write path.

No unofficial scraper or order-capable credential is allowed.

**TODO: verify** — Robinhood read-only credential scope and whether its MCP exposes option/index quotes suitable as a quote source.

### 4.5 Storage architecture

Use Bronze/Silver/Gold data:

- Bronze: raw and append-only where licensing permits.
- Silver: normalized, revision-aware, duplicate-aware.
- Gold: features, chain summaries, zones, and state.

Use SQLite with WAL, one writer, and `synchronous=FULL` for fill and journal ledgers. Use Parquet plus DuckDB for history and Arrow between components.

SQLite startup requires a patched supported SQLite version or an owner override logged explicitly. **TODO: verify** — installed and shipped Python SQLite versions on Windows, plus the Windows installation route.

Durability is at-least-once, never claimed exactly-once:

- Commit ledger state and transactional outbox atomically.
- Acknowledge a manual fill only after the durable commit.
- Deduplicate redelivery.
- Write Parquet segments to temp files, checksum and flush, rename, then update a transactional manifest.
- Recover orphan segments and missing ranges.
- Back up with the SQLite backup API and test restores regularly.

### 4.6 Data-quality and Sentinel service

Data Sentinel reports Green, Amber, Red, or Unknown for each required dependency:

- Green permits analysis.
- Amber exposes limitations and lowers certainty.
- Red suppresses affected new advice.
- Unknown is Red.

Checks include heartbeat, gaps, stale or invalid quotes, missing instruments, partial chains, crossed or locked quotes, duplicates, out-of-order events, clock drift, session status, halts, corrections, symbol-map failures, disagreement, delayed feeds, entitlement changes, and disk/queue health.

Recovery requires reconnect plus verified backfill or an explicit baseline, reconciliation, and watermark match. A timer is not proof of recovery.

### 4.7 Replay engine

Replay is event-time ordered and prefix deterministic. It shares live feature code and never grants future visibility.

The replay engine supports:

- Pause, resume, and step.
- Reordered, duplicate, delayed, corrected, and gap-filled fixtures.
- Exact snapshot reconstruction.
- Source watermarks and a run manifest.
- Late-correction revisions that do not alter an as-known snapshot.

## 5. Deterministic features and AMSE

### 5.1 Feature-engine design principles

Every feature records definition, inputs, event-time rules, warm-up, missing-data behavior, cadence, version, expected range, tests, owner, rationale, and limitations.

Greek records include source, assumptions, timestamp, rate, volatility, time-to-expiration convention, dividend assumption, and vendor/internal origin.

Candidate zones are ranges with provenance, method, invalidation, and expiry. Entry, stop, and target derive from zones and invalidation through deterministic code.

### 5.2 Underlying and index features

**PROPOSAL** — Implement VWAP, opening-range breakout, key levels, breakout versus fakeout, swing structure, compression/expansion, volume and spread/liquidity, IV skew/term structure/changes, stale/missing-chain counts, and quote-quality statistics.

SPX is a calculated index. It has no native trade volume, VWAP, or inferred order flow. ES/SPY transactions and VWAP are separate context.

### 5.3 Related-market context

ES, SPY, volatility measures, breadth, and a short correlated-market list are context only. Source remains TODO: verify.

Outputs are Agreement, Disagreement, No meaningful relationship, or Insufficient data. Never claim causality.

### 5.4 Options-chain features

Required data includes chain completeness, strike spacing, quotes, sizes, trades, IV, open interest, and vendor Greeks. GEX is a scenario estimate, not observed dealer inventory.

### 5.5 AMSE

**PROPOSAL** — AMSE is the deterministic candidate-zone engine. It owns `Zone`, `StructureState`, `FlowState`, `Scenario`, and `ChartDelta`.

1. Every observation is available no later than the replay clock.
2. Bars in `[start,end)` require source completion and watermark checks.
3. Pivots confirm only after bars to the right close.
4. Corrections create revisions, never silently replace as-known snapshots.
5. Session boundaries keep RTH, GTH, overnight, and empty sessions separate.
6. Candidate levels include prior-session extremes, weekly levels, overnight/premarket extremes, opening ranges, confirmed swings, directional-change pivots, event/session VWAP, volume-profile nodes, gaps, consolidation edges, retests, and option strike concentrations.

Zones have deterministic geometry, lifecycle, hysteresis, evidence scoring, expiry, and bounded active sets. Wick-only excursions are not breaks. A break requires closes beyond the edge with the configured buffer and consecutive closes or a validated alternative.

Adaptive thresholds may be fitted in shadow only after they beat fixed baselines. They never modify themselves.

### 5.6 Market-state engine

The immutable state includes session, structure, trend/range, compression/expansion, volatility, liquidity, zones, options context, event risk, cross-market agreement, data quality, novelty, and uncertainty decomposition.

Unknown novelty or out-of-distribution input abstains.

### 5.7 Baseline models

The baseline is deterministic rules plus logistic regression, change-point detection, clustering, quantile buckets, robust z-scores, isolation forest, standardized nearest neighbors, isotonic or Platt calibration, and novelty distance.

## 6. Transparent models and evaluation

**TODO: verify** — The owner decision whether to keep the 21-field model card is open.

Model work starts after deterministic replay and feature foundations are complete.

1. Baselines: deterministic scoring and logistic/linear regression.
2. Challengers: LightGBM, CatBoost, TabICLv2, HAR-RV, GARCH.
3. Foundation candidates require durable improvement and compliant licensing.
4. TimesFM 2.5 may be considered; TimesFM 3.0 is excluded by non-commercial terms.
5. Kronos license/model-card claims remain TODO: verify before use.
6. MAPIE supports uncertainty; River is monitor-only, never an automatic retraining system.

Training never occurs in the advisory runtime.

Promotion requires:

- Prospective labels.
- Chronological temporal validation.
- Leakage and untouched-holdout checks.
- Positive net expectancy after costs.
- Baseline and incumbent comparisons.
- Calibrated probabilities.
- Stress tests and slice results.
- Owner-configured drawdown limits.
- A complete model card.
- Forward shadow testing.
- A rollback plan and manual owner approval.

Never promote on simulated profit alone.

## 7. Evidence graph and specialist reasoning

### 7.1 v2 specialist roles

The 12 specialist roles map to bounded subgraphs:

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

The graph carries immutable snapshot IDs. Nodes carry ID, type, source, snapshot, timestamp, version, confidence, expiration, and provenance. Edges support, contradict, derive, supersede, invalidate, depend, or duplicate evidence.

Every graph has call, retry, timeout, token, schema-validation, fallback, termination, and tool allowlists. News and web text are untrusted data.

### 7.2 Behavior and explanation limits

Behavior Coach may show process reminders and reflection questions from owner-entered checklist and journal data. It must never encourage action or alter risk limits.

Post-Trade Review distinguishes known at the time, concluded, recorded, later, knowable, and hindsight.

Explanation Agent cites evidence IDs, states missing inputs, and cannot become more certain than the evidence.

### 7.3 Final Verifier

The Final Verifier is deterministic code, never an LLM. It owns the former Risk Guardian powers and writes two independent audit records.

Stage 1: policy decision.

- Reconciled settled cash and permissions.
- Whole-contract size and correlated exposure.
- Maximum loss against intended stops.
- Owner-approved per-trade, daily, and drawdown limits.
- Exercise, assignment, expiry, broker cutoff, and unauthorized structures.
- Allow or deny with reasons.

Stage 2: publication.

- Block Red or Unknown quality outputs.
- Reduce certainty for Amber.
- Suppress stale, expired, unsupported, malformed, or OOD output.
- Independently re-check suggestions against deterministic data, evidence, units, snapshots, entitlements, model promotion, and account freshness.
- Fail closed and revalidate on refresh.

The verifier may suppress or downgrade, never create market interpretation or revive an expired suggestion.

## 8. Shadow, MLOps, and CI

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

The owner is the sole decision maker. The reviewer functions are implementation review, architecture/governance review, data/model-risk review, security review, and shadow acceptance. A reviewer cannot approve its own change.

No 16-role team or Microsoft learning resources remain in this architecture.

## 10. Skills and agents

The repository keeps the four reusable skills:

- contracts-and-replay
- quant-ml-governance
- specialist-agent-design
- validate-and-fault-test

It keeps the Arch Auditor and Phase Builder agents with read/search or implementation limits as defined in their frontmatter.

All agent tools are allowlisted. Agent memory or tools require explicit review.

## 11. MVP and shadow operation

The MVP is replayable, deterministic, entitlement-aware, and advisory-only.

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

## 12. Definition of done

Definition of done requires:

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

## 12.1 Accepted build order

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

## I. Operating playbook and resource policy

**PROPOSAL** — I.1 through I.5 do not become acceptance facts until measured.

### I.1 Development and release

- GitHub is the source of truth.
- Use short PRs and one issue or phase per branch/worktree.
- Review data authority and temporal correctness first, then risk/recovery, performance, and features.
- Pin Python, Node, and package-manager versions.
- Define supported commands for doctor, test, replay, shadow, start-advisory, status, stop, backup, restore, research, and rollback.
- Use `uv sync --locked` only after a lockfile exists.
- Release bundles contain code commit, lock hashes, migrations, model/feature/policy hashes, entitlement snapshot, and manifest.

### I.2 Daily operation

Before a session: verify calendar, feeds, clock, disk, supervisor, reconciliation, version IDs, and settled cash.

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

Source anchors are re-opened at implementation. Every volatile fact records source and access date.

- Cboe: SPX, XSP, SPXO, hours/holidays, and global trading hours.
- Robinhood help: external agents, settlement, accounts, and options.
- SnapTrade: pricing, trade detection, and connection portal.
- ThetaData: subscriptions.
- Unusual Whales: public API and conventions.
- moomoo: OpenAPI quote documentation.
- Databento: OPRA documentation.
- NautilusTrader: options concepts.
- SQLite: WAL reset and recovery.
- OWASP: secrets management.
- SEC: cash-account and freeriding rules.
- GitHub Docs: Codespaces lifecycle.

# Repository agent instructions

## Sources and read triggers

- [Implementation plan](../docs/end-to-end-implementation-plan.md) is the architecture and delivery source of truth.
- [Data summary](../docs/data.md) summarizes feeds, features, models, agents, and human-facing output.
- This repository contains Phase 1 contracts, governance, registry, storage,
  adapter, and Sentinel packages plus planning documents for later phases.
- Before proposing or changing a schema or contract, read plan sections `4.3`-`4.8` and [docs/data.md](../docs/data.md).
- Before proposing or changing a deterministic feature or provider adapter, read `4.2`, `4.4`, `5.1`-`5.9`, and [docs/data.md](../docs/data.md).
- Before proposing or changing a model, temporal split, calibration, or model card, read `6.1`-`6.2`, `8.2`-`8.3`, and [docs/data.md](../docs/data.md).
- Before proposing or changing evidence graphs or specialist-agent behavior, read `7`.
- Before proposing or changing replay, validation, shadow operation, or production gates, read `4.7`, `8`, `11`, and `12`.

## Always-on guardrails

- **PROPOSAL** — Preserve advisory-only behavior: descriptive analysis, replay, market-state classification, candidate zones, uncertainty, scenarios, data-quality warnings, user journaling, and process reminders are allowed.
- Never add or imply order placement, staging, transmission, cancellation, modification, broker-write endpoints, order-capable credentials, paper-brokerage routing, or autonomous entry/exit.
- Contract selection, entry/stop/target ranges, whole-contract sizing, and direction may appear only as an advisory TradeSuggestion produced from deterministic candidate generation and verified by the Final Verifier.
- No guaranteed profit, perfect setup, profit projection, price-only urgency, martingale/loss-recovery logic, or automatic owner-risk-limit change.
- Offline simulated orders are allowed only in an isolated research simulator with no broker adapter or credential.
- Do not invent missing market data or let an LLM create or change a number.
- The 12-step build order is: contracts and authority; licensed data/storage; Sentinel validation; replay; deterministic features/AMSE/quant; scanner/Guardian/baseline verifier; read-only dashboard; transparent models/offline simulator; evidence graph; specialist reasoning/extended verifier; shadow; advisory production.
- Keep deterministic facts separate from probabilistic inference, agent interpretation, policy decisions, and human decisions.
- Do not use an LLM to calculate market numerics or invent missing market facts.
- Every feature must record definition, inputs, event-time rules, warm-up, missing-data behavior, cadence, version, tests, owner, rationale, and limitations.
- Canonical concepts are `MarketEvent`, `MarketSnapshot`, `FeatureSet`, `EvidenceClaim`, `AnalysisResult`, and `TradeSuggestion`; subordinate versioned records reuse the plan vocabulary.
- Never use `MarketData`, `CurrentMarket`, `SnapshotData`, or `MarketContext` aliases.
- Preserve source/canonical symbols, UTC event/provider/received/available times, receipt/creation/validity/expiration times, sequence numbers, watermarks, schema/feature/model versions, quality state, entitlement policy, correlation ID, evidence references, uncertainty, invalidation, missing-data state, and actionability.
- Phase 1 replay is deterministic and event-time ordered: live/replay share feature code, no future visibility, correction/disconnect handling, run manifests/seeds, exact snapshot reconstruction, and source watermarks.
- Green permits analysis; Amber warns and lowers certainty; Red/Unknown suppress affected analysis.
- Temporal model work requires prospective labels, temporal cross-validation, untouched test periods, no lookahead/leakage, calibration, baseline comparison, and rollback behavior.
- Agents need evidence IDs, contradictions, unknowns, uncertainty, expiration, invalidation, bounded calls/retries/timeouts, allowlisted tools, schema validation, deterministic fallback, and checkpoint epoch guards.
- The deterministic Final Verifier may suppress Red/Unknown, stale, expired, unsupported, malformed, or novel-out-of-distribution output; it does not create interpretations.
- UI and API behavior must support an explicit no-reliable-conclusion state; show entries, stops, targets and size only inside a verified, unexpired `TradeSuggestion`; never show an order ticket or order-routing control.
- Account type and options level must come from owner config and be checked before sizing; the owner's account is MARGIN with options level 3, and spreads are allowed at level 3. Limits are owner-configured, not hard-coded.
- The live runtime and secrets are local-only; keys live only in local gitignored `.env` files. Codespaces and CI hold no broker or live-market credentials.
- Use one correlation ID from provider event through snapshot, feature, model, agent, evidence, API, and dashboard.
- Use licensed, entitlement-aware data paths; never commit credentials or expose unrestricted payloads/journal content unnecessarily.
- Label every fact or requirement `VERIFIED (with source link)`, `Owner-confirmed (date)`, `PROPOSAL`, or `TODO: verify`.

## Execution workflow

- Inspect the workspace tree, manifests, existing implementation, tests, and directly related docs before changing anything.
- Do not infer package structure, commands, dependencies, or tests from the plan.
- Make the smallest coherent diff and avoid unrelated edits or premature scaffolding.
- Validate with the narrowest repository-defined test or check; report exact observed command output.
- Never claim a test, build, replay, migration, or deployment succeeded unless it was executed and observed.
- Update directly related contracts, schemas, fixtures, docs, and tests when behavior changes.

## Specialized customization

- Reusable workflows live in [.github/skills/](./skills/).
- Role-isolated agents live in [.github/agents/](./agents/).

# CERES Data Summary

**PROPOSAL** — Provider selection, live deployment, model promotion, and performance targets require implementation and owner approval.

## Goal

**PROPOSAL** — CERES identifies material movers and options-flow context for SPX/SPXW 0DTE first, with 1--7 DTE comparisons and SPY/QQQ/ES/NQ context. It may show candidate contracts and whole-contract advisory `TradeSuggestion` records, but it never submits or routes an order. NO_TRADE is normal; the system never forces a pick count.

## Inputs and owner configuration

- **PROPOSAL** — Licensed SPX/SPXW live and historical options and underlying feeds.
- **PROPOSAL** — ES, SPY, QQQ, NQ, and a short list of correlated-market context feeds.
- **PROPOSAL** — SEC EDGAR, FRED/ALFRED, Cboe product calendars, and agency calendars.
- **TODO: verify** — Reported by owner research (unverified): confirm the owner's cash-account status in-product before enabling any sizing; the owner has reported the account type.
- **PROPOSAL** — Manual authenticated fill confirmation and statement/CSV import are the default broker-state inputs.
- **VERIFIED** — Robinhood states stocks and options take one trading day to settle and cash accounts cannot trade with unsettled funds. Source: [settlement and buying power](https://robinhood.com/us/en/support/articles/settlement-and-buying-power/), accessed Dec 10, 2026.
- **VERIFIED** — Robinhood states cash accounts cannot roll an option by simultaneously closing and opening a new one and cannot use Level 3 options (multi-leg strategies). Sources: [Robinhood accounts](https://robinhood.com/us/en/support/articles/robinhood-accounts/), [options investing](https://robinhood.com/us/en/support/articles/options-investing/), accessed Dec 10, 2026.
- **TODO: verify** — Confirm which single-leg structures are enabled in the owner's account.
- **TODO: verify** — SEC Reg T rules are reported to include a 90-day freeriding freeze; Robinhood's own Good Faith Violation policy remains unverified. [SEC Investor.gov freeriding](https://www.investor.gov/introduction-investing/investing-basics/glossary/freeriding).

## Provider and capability status

- **VERIFIED** — ThetaData documents FREE historical EOD data, first access 2023-06-01, and a one-day delay. Source: [ThetaData subscriptions](https://www.thetadata.net/docs/Articles/Getting-Started/Subscriptions.html), accessed Dec 10, 2026.
- **TODO: verify** — ThetaData FREE index-data access is reported unavailable; its page gives conflicting 30 requests/minute in a table and 20 in text. Resolve the discrepancy and confirm index entitlements. [ThetaData subscriptions](https://www.thetadata.net/docs/Articles/Getting-Started/Subscriptions.html), accessed Dec 10, 2026.
- **VERIFIED** — Unusual Whales lists API Basic at $150/month, two years of history, and no daily request cap; WebSocket streaming is listed for Advanced. Source: [Unusual Whales API/pricing](https://unusualwhales.com/public-api), accessed Dec 10, 2026.
- **TODO: verify** — An undated Unusual Whales changelog is reported to say Basic has 40,000 requests/day; the changelog is undated and the source URL is not yet linked.
- **TODO: verify** — Reported by owner research (unverified): three concurrent REST requests for Basic; current SPX endpoint coverage (Greek/exposure versus raw quote/OHLC) and SPXW contract-quote coverage remain unconfirmed. [API conventions](https://api.unusualwhales.com/docs/conventions), accessed Dec 10, 2026.
- **TODO: verify** — moomoo OpenAPI is reported to have option subscription quotas 20/60/200/400 by tier; US options LV1 is free only above an undocumented threshold, otherwise an OPRA quote purchase. US index quotes are reported unavailable through API, while US index options including SPXW are listed. [moomoo OpenAPI quote docs](https://openapi.moomoo.com/moomoo-api-doc/en/qa/quote.html), accessed Dec 10, 2026.
- **VERIFIED** — SnapTrade's portal defaults `connectionType` to `read` (“Data access only”); its docs say read-only OAuth cannot create a trading-enabled connection. Source: [connection portal](https://docs.snaptrade.com/docs/implement-connection-portal), accessed Dec 10, 2026.
- **VERIFIED** — SnapTrade currently lists Build at $0 for up to five connections and Launch at $100/month plus $2 per connected user/month. Source: [pricing](https://snaptrade.com/pricing), accessed Dec 10, 2026.
- **VERIFIED** — SnapTrade says Robinhood trade detection is available at intervals of five minutes or longer, scheduled near regular market hours (about 9:00 a.m.–4:30 p.m. America/New_York), and is not a contractual delivery SLA. Source: [trade detection](https://docs.snaptrade.com/docs/trade-detection), accessed Dec 10, 2026.
- **TODO: verify** — SnapTrade personal-use terms, option-position/fill/correction field coverage, data-storage permissions, and negative write-path test. [Connection portal](https://docs.snaptrade.com/docs/implement-connection-portal), [pricing](https://snaptrade.com/pricing). Accessed Dec 10, 2026.
- **VERIFIED** — Robinhood's official help says an external agent can place orders, including options, in an Agentic/MCP account; this is not a read-only integration. Sources: [external-agent onboarding](https://robinhood.com/us/en/support/articles/onboarding-an-external-agent/), [trading with your agent](https://robinhood.com/us/en/support/articles/trading-with-your-agent/), accessed Dec 10, 2026.
- **TODO: verify** — Reported by owner research (unverified): Robinhood's MCP gives read access to accounts, positions, balances, and order history while exposing `place_option_order`, `cancel_option_order`, and `exercise_option`; confirm these exact scopes/tools and whether a read-only credential exists. Do not use unless read-only scope is officially documented. [External-agent onboarding](https://robinhood.com/us/en/support/articles/onboarding-an-external-agent/), [trading with your agent](https://robinhood.com/us/en/support/articles/trading-with-your-agent/), accessed Dec 10, 2026.
- **TODO: verify** — Robinhood Crypto Trading API is reported crypto-only. [Robinhood Crypto API](https://docs.robinhood.com/crypto/), accessed Dec 10, 2026.

**PROPOSAL** — The live intraday SPXW quote source remains an open owner decision: paid ThetaData Options Standard (reported $80/month, tick-level real-time OPRA NBBO) or Value (reported $40/month, one-minute); Databento OPRA history from 2023-03-28 and disabled under the $0 baseline; or moomoo LV1 if the owner meets its threshold. **TODO: verify** — Price source not yet linked.

**TODO: verify** — Whether ThetaData index tiers are bundled with options plans, its exact delays/coverage, all provider entitlements, history, and costs.

**PROPOSAL** — Record a source capability matrix before purchase: live index and option NBBO; RTH/GTH; timestamp meanings; chain completeness; trade/size data; expiration reference; history depth; license/redistribution; local latency; quotas; monthly and one-off cost. Run identical coverage/cost tests for each authorized source. New recurring spend defaults to zero. Live actionable SPXW suggestions stay blocked until the owner selects and approves a validated source. Eligible feeds may support synthetic replay and non-actionable charts; delayed data never proves live readiness.

**PROPOSAL** — `entitlements.yaml` is required before storage or display. It records storage, display, retention, redistribution, real-time/delayed status, tier, limits, and live/history schema consistency. Raw OPRA is not redistributed.

## Deterministic outputs

- Validated `MarketEvent` and immutable `MarketSnapshot` records.
- `FeatureSet` records and AMSE zones.
- `StructureState`, `FlowState`, `Scenario`, and `ChartDelta` records.
- NO_TRADE or advisory, verified, expiring `TradeSuggestion` records.
- Position observations and structural expiry/invalidation alerts.
- Data-quality, uncertainty, evidence, and policy states.

**PROPOSAL** — No LLM creates or changes a price, Greek, level, score, size, or maximum loss.

## Canonical contracts

**PROPOSAL** — Keep `MarketEvent`, `MarketSnapshot`, `FeatureSet`, `EvidenceClaim`, `AnalysisResult`, and `TradeSuggestion` as the six versioned canonical contracts. Add subordinate versioned records for `InstrumentDefinition`, `Bar`, `Zone`, `StructureState`, `FlowState`, `Scenario`, `PositionObservation`, `ChartDelta`, `PolicyDecision`, `AuditRecord`, and `ReplayManifest`.

**PROPOSAL** — Do not use alias schema names, including `MarketData`, `CurrentMarket`, `SnapshotData`, or `MarketContext`.

## Data quality

**PROPOSAL** — Data Sentinel states apply per dependency:

- Green: analysis permitted.
- Amber: degraded, restricted, and less certain.
- Red: affected new advice suppressed.
- Unknown: Red.

Recovery requires verified reconnect/backfill or a new baseline, reconciliation, and watermark match.

## Broker boundary

**PROPOSAL** — The advisory runtime may perform read-only position/fill sync or accept authenticated owner-entered fills. It may never place, stage, transmit, cancel, modify, exercise, or route an order.

**PROPOSAL** — The offline research simulator is the only place that creates simulated orders and fills. Confirmed fills remain pending reconciliation; ambiguous duplicates block dependent sizing and are never silently netted.

**PROPOSAL** — No sizing occurs without reconciled account state and approved owner limits. Account size, settled cash, daily loss limit, per-trade maximum, allowed structures, undefined-risk permission, and drawdown limits are never hard-coded. Unknown or unlimited maximum loss prevents a live suggestion.

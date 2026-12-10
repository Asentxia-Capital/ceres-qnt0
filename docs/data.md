# CERES Data Summary

**VERIFIED** — The repository is currently documentation-only. Source: [the implementation plan](./end-to-end-implementation-plan.md).
**PROPOSAL** — Provider selection, live deployment, model promotion, and performance targets require implementation and owner approval.

## Goal

CERES identifies the biggest movers and options-flow context for SPX/SPXW 0DTE first, with 1--7 DTE comparisons and SPY/QQQ/ES/NQ context. It may show candidate contracts and whole-contract advisory TradeSuggestion records, but it never submits or routes an order.

NO_TRADE is normal; the system never forces a pick count.

## Inputs

- **PROPOSAL** — Licensed SPX/SPXW live and historical options and underlying feeds.
- **PROPOSAL** — ES, SPY, QQQ, NQ, and a short list of correlated-market context feeds.
- **PROPOSAL** — SEC EDGAR, FRED/ALFRED, Cboe product calendars, and agency calendars.
- **FACT** — The owner's Robinhood account is a cash account, confirmed Dec 10, 2026.
- **PROPOSAL** — Manual fill confirmation or statement/CSV import.
- **TODO: verify** — Automated read-only brokerage reconciliation and the live SPXW quote source.

## Deterministic outputs

- Validated MarketEvent and immutable MarketSnapshot records.
- FeatureSet records and AMSE zones.
- StructureState, FlowState, Scenario, and ChartDelta records.
- NO_TRADE or advisory, verified, expiring TradeSuggestion records.
- Position observations and structural expiry/invalidation alerts.
- Data-quality, uncertainty, evidence, and policy states.

No LLM creates or changes a price, Greek, level, score, size, or maximum loss.

## Canonical contracts

Keep `MarketEvent`, `MarketSnapshot`, `FeatureSet`, `EvidenceClaim`, and `AnalysisResult` as versioned contracts. Add subordinate versioned records for:

- InstrumentDefinition
- Bar
- Zone
- StructureState
- FlowState
- Scenario
- PositionObservation
- ChartDelta
- PolicyDecision
- AuditRecord
- ReplayManifest

Do not use alias schema names, including `MarketData`, `CurrentMarket`, `SnapshotData`, or `MarketContext`.

## Data quality

Data Sentinel states apply per dependency:

- Green: analysis permitted.
- Amber: degraded, restricted, and less certain.
- Red: affected new advice suppressed.
- Unknown: Red.

Recovery requires verified reconnect/backfill or a new baseline, reconciliation, and watermark match.

## Broker boundary

**PROPOSAL** — The advisory runtime may perform read-only position/fill sync or accept authenticated owner-entered fills. It may never place, stage, transmit, cancel, modify, exercise, or route an order.

The offline research simulator is the only place that creates simulated orders and fills.

The owner must choose whether to use a read-only adapter. SnapTrade and Robinhood MCP remain TODO: verify.

## Owner risk policy

Account size, settled cash, daily loss limit, per-trade maximum, allowed structures, undefined-risk permission, and drawdown limits come only from an approved owner policy.

No sizing occurs without reconciled account state and approved limits. Unknown or unlimited maximum loss prevents a live suggestion.

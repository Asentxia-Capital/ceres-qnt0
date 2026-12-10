---
name: contracts-and-replay
description: "Use for Phase 1 canonical contracts, provider adapters, entitlements, timestamp/available-time rules, TradeSuggestion records, Sentinel states, replay parity, and anti-aliasing checks."
---

# Contracts and Replay

Use this workflow for provider adapters, canonical schemas, data quality, snapshots, and replay foundations. The exact schemas and states are in [canonical-contracts.md](./canonical-contracts.md).

## 1. Inspect before implementation

1. Read [docs/data.md](../../../docs/data.md) and plan sections `4.3`-`4.7` in [end-to-end-implementation-plan.md](../../../docs/end-to-end-implementation-plan.md).
2. Inspect existing manifests, contracts, fixtures, adapters, storage, and replay code.
3. Confirm licensing and entitlement policy are known before adding provider data or retention.
4. Stop if the repository has no implementation but the task asks for application scaffolding; add only a dependency-first contract or explicitly requested milestone.

## 2. Design canonical contracts

1. Reuse or version `MarketEvent`, `MarketSnapshot`, `FeatureSet`, `EvidenceClaim`, `AnalysisResult`, and `TradeSuggestion`.
2. Do not introduce aliases such as `MarketData`, `CurrentMarket`, `SnapshotData`, or `MarketContext`.
3. Keep provider payload extensions outside canonical fields unless an approved mapping strategy exists.
4. Preserve event identity, source/canonical symbols, UTC event/provider/received times, sequence numbers, schema versions, quality flags, entitlement policy, and correlation ID.
5. Preserve snapshot IDs, source watermarks, creation/validity/expiration times, feature/model versions, uncertainty, invalidation, missing-data state, and actionability.
6. Preserve `event_type`, `available_time_utc`, and source timestamp mappings.
7. Use `informational-only` or `suggestion-owner-manual`; add `suggestion` to EvidenceClaim.claim_type.
8. A live `TradeSuggestion` carries evidence IDs, expiry, invalidation, bounded maximum loss, policy decision, snapshot, model IDs, code version, and owner-config version.
9. Record compatibility impact, required/optional/renamed/removed fields, affected producers and consumers, migrations, tests, fixtures, and replay implications.

## 3. Isolate provider adapters

1. Authenticate to one provider.
2. Receive events without transforming away original payloads.
3. Assign receipt timestamps while preserving provider timestamps and sequence IDs.
4. Map source symbols to canonical symbols.
5. Publish to the event bus with correlation context.
6. Report heartbeats and disconnects.
7. Reconnect without silently losing continuity.
8. Quarantine malformed records.
9. Keep Bronze append-only and source-specific, Silver normalized and revision-aware, and Gold feature/snapshot-oriented.

## 4. Implement Data Sentinel transitions

1. Validate heartbeat, sequence gaps, stale quotes, missing instruments, partial chains, invalid bid/ask, duplicates, out-of-order events, clock drift, unexpected session status, symbol-map failures, source disagreement, delayed economic events, and schema changes.
2. Set Green only when affected analysis is permitted.
3. Set Amber for degraded state and lower certainty while displaying the warning.
4. Set Red to suppress affected analysis.
5. Treat Unknown as Red.
6. Propagate the state through snapshots and downstream feature/model/agent results.

## 5. Build replay before models

1. Reorder by event time.
2. Use a deterministic clock and explicit seeds.
3. Support pause, resume, step, and variable speed.
4. Reuse the exact live feature calculation path.
5. Prevent future-data visibility and exclude records with unknown intraday availability.
6. Handle correction events, duplicate events, disconnects, and schema changes.
7. Produce a reproducible run manifest and source-watermark trace.
8. Reconstruct exact snapshots and display the snapshot lineage.
9. Verify replay parity within the documented tolerance rather than only confirming successful execution.

## 6. Pass/fail gate

Proceed only after:

- one complete session replays deterministically;
- raw-to-normalized lineage works;
- sequence gaps are visible;
- stale data blocks analysis;
- every snapshot references source watermarks;
- every required timestamp mapping is documented;
- suggestion and policy schemas reject unknown/unbounded loss;
- no order, cancel, modify, or paper-routing path and no order-capable credential exists; any read-only sync passes the negative-capability test;
- licensing review is approved.


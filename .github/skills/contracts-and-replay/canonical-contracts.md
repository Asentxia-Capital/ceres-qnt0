# Canonical Contracts

## VERIFICATION STATUS

- **PROPOSAL** — Pydantic/JSON Schema representations and storage mappings below require implementation.
- **PROPOSAL** — Use the canonical vocabulary defined in [implementation plan section 4.3](../../../docs/end-to-end-implementation-plan.md#43-canonical-data-contracts).

## Canonical contracts

**PROPOSAL** — Keep these contracts versioned:

- MarketEvent
- MarketSnapshot
- FeatureSet
- EvidenceClaim
- AnalysisResult
- TradeSuggestion

**PROPOSAL** — Never add aliases such as MarketData, CurrentMarket, SnapshotData, or MarketContext.

**PROPOSAL** — Use these versioned subordinate records:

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

## MarketEvent timestamps

| Field | Meaning |
| --- | --- |
| event_time_utc | venue or vendor event time |
| provider_time_utc | vendor publish or receive stamp |
| received_time_utc | this system's receipt time |
| available_time_utc | first moment observable under live/replay policy |

**PROPOSAL** — Strict replay uses `available_time_utc`; an intraday record with unknown availability is excluded.

**PROPOSAL** — Additional event types: `flow`, `news`, `filing`, `macro`, `position`, `fill`, and `bar`.

## Provider timestamp rules

**TODO: verify** — Confirm vendor semantics against current official documentation and fixtures before using these mappings for live or replay eligibility.

| Provider/record | Proposed mapping |
| --- | --- |
| Databento OPRA | ts_event is consolidator block time; ts_recv is NY4 capture; ts_in_delta is zero or unused |
| OPRA definition expiration | date-only, normalized at UTC midnight; settlement timing follows Cboe rules |
| Pre-2023-03-28 Databento | subsampled; ts_recv equals event time, so do not use it for tick or delay tests; require F_BAD_TS_RECV visibility |
| FRED/ALFRED | dates only; default research availability is 08:00 ET next business day, pending exact calendars |

**PROPOSAL** — These mappings become active only after source-specific parsing and golden fixtures pass. Sources to verify: [Databento OPRA dataset docs](https://databento.com/docs/venues-and-datasets/opra-pillar), [FRED release documentation](https://fred.stlouisfed.org/docs/api/fred/releases.html), and [Cboe SPX specifications](https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications).

## EvidenceClaim

**PROPOSAL** — The claim type includes `suggestion`.

**PROPOSAL** — Actionability values:

- informational-only
- suggestion-owner-manual

**PROPOSAL** — Every claim carries a structured predicate: metric, unit, relation, observed value, snapshot, freshness, uncertainty, evidence IDs, invalidation, and expiration.

## TradeSuggestion

**PROPOSAL** — A live TradeSuggestion record is canonical and must contain:

- unique versioned ID
- ticker and instrument identity
- contract and alternative contracts
- direction
- entry range or limit
- stop
- underlying and contract invalidation
- target ladder
- fees
- maximum loss
- whole-contract size allowed by reconciled cash and permissions
- evidence IDs
- expiry
- rejection reasons
- owner-config version
- policy-decision ID
- snapshot ID
- model IDs
- code version

**PROPOSAL** — Unknown or unlimited maximum loss means the record cannot become a live suggestion.

## Sentinel states

| State | Publication behavior |
| --- | --- |
| Green | permits affected analysis |
| Amber | warns, narrows applicability, lowers certainty |
| Red | suppresses affected new advice |
| Unknown | treated as Red |

## Replay gate

**PROPOSAL** — Proceed only when event-time replay is deterministic, available-time rules hold, corrections and gaps are explicit, watermarks are complete, and live/replay features agree within a defined tolerance. No broker-write path or order-capable credential may exist.

# Canonical Contracts

## VERIFICATION STATUS

- **PROPOSAL** — The canonical, provider-governance, and WP-6 storage/recovery
  Pydantic/JSON Schema representations are implemented; live provider
  eligibility remains separately entitlement- and timestamp-gated.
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

## Provider governance records

**PROPOSAL** — Provider rights and readiness are represented separately from
canonical market records:

- `ProviderEntitlement` and `EntitlementRegistry`
- `CapabilityAssessment`, `SourceCapabilityRow`, and `SourceCapabilityMatrix`
- `TimestampMapping`, `ProviderTimestampContract`, and `TimestampContractRegistry`
- `SyntheticIbkrOptionQuote` and `ProviderAdapterResult`
- `StorageRecord`, `SegmentManifestEntry`, and `RecoveryReport`
- `LedgerRecord`, `LedgerCommit`, `OutboxMessage`, and `OutboxDelivery`
- `SentinelReason`, `DependencyRequirement`, `SentinelThresholds`, and
  `SentinelConfiguration`
- `FeedObservation`, `ReferenceQuote`, `FeedDependencySignal`,
  `EntitlementDependencySignal`, `SessionDependencySignal`, and
  `StorageDependencySignal`
- `RecoveryEvidence`, `DependencyHealth`, `SentinelTransition`,
  `SuppressionDecision`, `SentinelGate`, `SentinelEvaluationRequest`, and
  `SentinelEvaluation`

**PROPOSAL** — Sentinel wire additions do not rename or replace canonical
records. `1.0.0` adoption is additive; legacy consumers abstain on unknown
Sentinel behavior, and strict consumers reject extra fields. Producers and
consumers require synthetic round-trip/JSON Schema/state-transition coverage.
Replay manifests and recovery retain evaluation/correlation IDs, source
watermarks, registry revisions, and evidence references so an elapsed timer
cannot reconstruct an approved state.

**PROPOSAL** — Entitlements use explicit `allowed`, `denied`, or `unknown`
rights. Unknown is fail-closed: it never permits storage or display. An empty
registry is valid and means that no source is authorized. Raw OPRA
redistribution is schema-invalid.

**PROPOSAL** — Every capability row covers live index and option NBBO, RTH/GTH,
timestamp semantics, chain completeness, trade/size, expiration reference,
history, local latency, quotas, license/redistribution, and monthly/one-time
cost. Missing dimensions or duplicate dimensions are schema-invalid.

**PROPOSAL** — Operational documents are
`config/entitlements.yaml`, `config/source-capabilities.yaml`, and
`config/timestamp-contracts.yaml`. The registry is not enforced at runtime
yet. Fetch code will call `require_registered_source` later, before a source
can be used. Until that call exists, these documents do not admit or block a
fetch. The intended rule is that a source is usable only when the capability
registry lists it and marks it enabled. Owner-confirmed IBKR
timestamp contracts are strict-replay eligible with the declared delays
applied. Unstated storage and display rights stay fail-closed. PyYAML is
required to parse and validate these owner-controlled YAML documents with
`SafeLoader`; provider/network code remains out of scope.

**PROPOSAL** — Quote all YAML strings. The loader deliberately follows YAML 1.1
compatibility behavior, so unquoted `yes`, `no`, and date-like values may be
coerced instead of parsed as strings.

**PROPOSAL** — WP-4's `IbkrSyntheticReadOnlyAdapter` is a pure-data boundary
over the existing canonical and governance contracts. It accepts only
`SyntheticIbkrOptionQuote` fixtures, an approved offline synthetic
entitlement, and a matching synthetic timestamp contract. It returns a
`ProviderAdapterResult`; a suppressed result never carries a `MarketEvent`.
Operational live IBKR rights remain fail-closed.

## Storage records

**PROPOSAL** — Storage metadata reuses canonical provider and entitlement
fields rather than creating market-event aliases. `StorageRecord` wraps a
versioned canonical payload as JSON, preserving record identity, source and
canonical symbols, four UTC nanosecond timestamps, explicit raw/normalized/
derived classification, sequence/revision, and entitlement policy. Decimal
values remain strings on that wire. An optional value body is the same
record: `value_body_json` plus `value_body_sha256` over those exact UTF-8
bytes. Old JSON that omits both fields remains valid. One field without the
other is invalid. The Arrow segment and the SQLite record index commit that
checksum together; a body is not stored as its own file.

**PROPOSAL** — Bronze, Silver, and Gold segments are represented by
`SegmentManifestEntry` and linked to a checksum, sequence/time range, and
immutable relative path. The SQLite manifest also indexes Silver record
ID/revision pairs. `RecoveryReport` distinguishes unlisted, orphaned,
corrupted, missing, in-segment continuity, and cross-segment continuity
conditions.

**PROPOSAL** — `LedgerRecord` is committed with `OutboxMessage` atomically.
`LedgerCommit` is an acknowledgement only after that transaction. Delivery is
at-least-once and idempotence is `(message_id, consumer_id)` in
`OutboxDelivery`; no exactly-once claim is made.

**PROPOSAL** — DuckDB historical reads are admitted by current storage/display
rights. A replay-purpose read additionally requires an effective strict
`ProviderTimestampContract`; checksums are verified before any Arrow rows are
returned.

## MarketEvent timestamps

| Field | Meaning |
| --- | --- |
| event_time_utc | venue or vendor event time |
| provider_time_utc | vendor publish or receive stamp |
| received_time_utc | this system's receipt time |
| available_time_utc | first moment observable under live/replay policy |

**PROPOSAL** — Strict replay uses `available_time_utc`; an intraday record with unknown availability is excluded.

**PROPOSAL** — Additional event types: `flow`, `news`, `filing`, `macro`, `position`, `fill`, and `bar`.

**PROPOSAL** — Each `ProviderTimestampContract` maps all four canonical
timestamps. Unknown intraday availability is always
`exclude-from-strict-replay`; an unavailable mapping cannot claim strict
replay eligibility. Mappings are source-record-specific and versioned.

## Provider timestamp rules

**TODO: verify** — Confirm vendor semantics against current official documentation and fixtures before using these mappings for live or replay eligibility.

| Provider/record | Proposed mapping |
| --- | --- |
| Databento OPRA | ts_event is consolidator block time; ts_recv is NY4 capture; ts_in_delta is zero or unused |
| OPRA definition expiration | date-only, normalized at UTC midnight; settlement timing follows Cboe rules |
| Pre-2023-03-28 Databento | subsampled; ts_recv equals event time, so do not use it for tick or delay tests; require F_BAD_TS_RECV visibility |
| FRED/ALFRED | dates only; default research availability is 08:00 ET next business day, pending exact calendars |
| IBKR option quote | actual event/provider/availability fields, timezone, and precision are unknown; strict-replay ineligible |

**PROPOSAL** — These mappings become active only after source-specific parsing and golden fixtures pass. Sources to verify: [Databento OPRA dataset docs](https://databento.com/docs/venues-and-datasets/opra-pillar), [FRED release documentation](https://fred.stlouisfed.org/docs/api/fred/releases.html), and [Cboe SPX specifications](https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications).

**Owner-confirmed (Dec 10, 2026)** — IBKR is the approved live SPXW source
target, but no live or paid IBKR call was made. The checked-in `option-quote`
contract deliberately has `unavailable` source mappings and `unknown`
timezone/precision. The adapter's fictional synthetic contract is
non-equivalent evidence and cannot enable strict replay.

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

**PROPOSAL** — WP-7 Sentinel inputs remain pure signals. WP-3
`EntitlementRegistry`, WP-5 registry session results, and WP-6
`RecoveryReport` are consumed through narrow translations rather than copied
into parallel governance, calendar, or recovery types. Every transition and
suppression record includes source/evaluation times, watermarks, structured
reason codes, and evidence references. Recovery from Red/Unknown requires
reconnect, verified backfill or explicit baseline, reconciliation, and
watermark match.

## Replay gate

**PROPOSAL** — Proceed only when event-time replay is deterministic, available-time rules hold, corrections and gaps are explicit, watermarks are complete, and live/replay features agree within a defined tolerance. No broker-write path or order-capable credential may exist.

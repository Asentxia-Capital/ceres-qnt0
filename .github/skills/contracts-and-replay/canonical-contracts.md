# Canonical Contracts and Data Sentinel States

This file transcribes the exact Phase 1 contract and state definitions from [the implementation plan](../../../docs/end-to-end-implementation-plan.md). It also records provider and replay requirements that constrain these representations.

## MarketEvent

```json
{
  "event_id": "uuid",
  "provider_id": "string",
  "event_type": "quote|trade|option_quote|reference|calendar|system",
  "source_symbol": "string",
  "canonical_symbol": "string",
  "event_time_utc": "ISO-8601",
  "provider_time_utc": "ISO-8601",
  "received_time_utc": "ISO-8601",
  "sequence_number": "string|null",
  "schema_version": "string",
  "payload": {},
  "quality_flags": [],
  "entitlement_policy_id": "string",
  "correlation_id": "uuid"
}
```

## MarketSnapshot

```json
{
  "snapshot_id": "uuid",
  "as_of_time_utc": "ISO-8601",
  "session_id": "string",
  "underlying_state": {},
  "related_market_state": {},
  "option_chain_state": {},
  "volatility_state": {},
  "calendar_state": {},
  "data_quality": {},
  "source_watermarks": {},
  "created_at": "ISO-8601"
}
```

## FeatureSet

```json
{
  "feature_set_id": "uuid",
  "snapshot_id": "uuid",
  "feature_version": "string",
  "features": {},
  "missing_features": [],
  "quality_status": "green|amber|red",
  "created_at": "ISO-8601"
}
```

## EvidenceClaim

```json
{
  "claim_id": "uuid",
  "snapshot_id": "uuid",
  "producer_id": "string",
  "claim_type": "state|zone|structure|warning|scenario",
  "summary": "string",
  "supporting_evidence_ids": [],
  "contradicting_evidence_ids": [],
  "data_certainty": 0.0,
  "model_certainty": 0.0,
  "agreement_score": 0.0,
  "invalidation_conditions": [],
  "unknowns": [],
  "valid_from": "ISO-8601",
  "expires_at": "ISO-8601",
  "model_version": "string|null",
  "actionability": "informational-only"
}
```

## AnalysisResult

```json
{
  "analysis_id": "uuid",
  "snapshot_id": "uuid",
  "leading_interpretations": [],
  "competing_interpretations": [],
  "important_zones": [],
  "warnings": [],
  "uncertainty": {},
  "abstained": true,
  "abstention_reasons": [],
  "expires_at": "ISO-8601"
}
```

## Data Sentinel states

| State | Behavior |
| --- | --- |
| Green | Analysis permitted |
| Amber | Display degraded-state warning and lower certainty |
| Red | Suppress affected analysis |
| Unknown | Treat as red |

Validate source heartbeat, sequence gaps, stale quotes, missing instruments, partial option chains, invalid bid/ask, duplicate events, out-of-order events, clock drift, unexpected session status, symbol-map failures, source disagreement, delayed economic-event feeds, and schema changes.

## Provider adapter boundaries

- Authenticate to one provider.
- Receive events.
- Preserve original payloads.
- Assign receipt timestamps.
- Preserve provider timestamps and sequence identifiers.
- Map provider symbols to canonical symbols.
- Publish to the event bus.
- Report heartbeats and disconnects.
- Reconnect without silently losing continuity.
- Place malformed records in quarantine.

## Replay parity

Replay requires event-time ordering; a deterministic clock; pause, resume, step, and variable speed; the same feature code as live; no future-data visibility; correction-event handling; simulated disconnects; a reproducible run manifest; seed control; and exact snapshot reconstruction.

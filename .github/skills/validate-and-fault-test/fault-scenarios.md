# 19 Fault-Injection Scenarios

Use the [validate-and-fault-test skill](./SKILL.md) and the implementation plan's [section 8.3 CI/CD quality gates](../../../docs/end-to-end-implementation-plan.md#83-cicd-quality-gates) when executing or assessing these scenarios.

| # | Scenario | Required behavior |
| --- | --- | --- |
| 1 | Provider disconnect | Less data; lower confidence or abstention as policy requires; visible data-health degradation |
| 2 | Delayed data | Stale or degraded state; Amber warning and lower certainty where affected |
| 3 | Duplicated data | Duplicate status visible; no duplicate snapshot/feature amplification |
| 4 | Missing strikes | Chain incompleteness propagates into uncertainty; affected analysis is degraded or suppressed |
| 5 | Partial option chain | Partial-chain warning; lower certainty; no invented missing instruments or Greeks |
| 6 | Incorrect timestamp | Invalid/out-of-order state; affected analysis suppressed or abstained |
| 7 | Clock drift | Clock-drift warning; timestamp alignment checked; affected analysis degraded |
| 8 | Schema change | Schema error/quarantine visible; malformed input fails closed; no silent aliasing |
| 9 | Stale model | Model is stale; novelty/degradation policy blocks or lowers affected output |
| 10 | Model timeout | Model unavailable -> baseline fallback or abstention as policy defines |
| 11 | Agent timeout | Agent unavailable -> deterministic explanation; bounded retry/timeout |
| 12 | Malformed LLM output | Final Verifier rejects output; no free-form bypass; fail closed |
| 13 | Evidence-graph outage | Deterministic fallback or abstention; no unsupported claims |
| 14 | SQLite/DuckDB failover or restart | Transaction/outbox recovery is durable; no lost correlation or source lineage |
| 15 | SQLite/DuckDB cache or buffer failure | System recomputes or abstains; no stale snapshot presented as current |
| 16 | Dashboard reconnect | Replay/current state resynchronizes; no future data or stale claim leak |
| 17 | Event-calendar revision | Revision propagated with source status; affected event claims invalidated/revised |
| 18 | Unsupported symbol | Quarantine/map-failure state visible; affected analysis suppressed |
| 19 | Configuration corruption | Configuration error fails closed; immutable audit evidence preserved |

## Common expected failure behavior

- Less data -> less confidence.
- Invalid data -> suppressed analysis.
- Model unavailable -> baseline fallback.
- Agent unavailable -> deterministic explanation.
- Unknown state -> abstain.

## Evidence required per scenario

Record:

- Scenario and fixture
- Initial and resulting Data Sentinel state
- Affected snapshot/feature/model/agent IDs
- Correlation ID
- Reproducible replay manifest
- User-visible warning or abstention
- Latency/timeout/retry behavior
- Audit record
- Rollback or recovery state

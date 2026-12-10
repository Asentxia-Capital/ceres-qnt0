# Specialist Agent Contracts

## Evidence node

An evidence node contains:

- evidence ID
- type
- source
- immutable snapshot ID
- timestamp
- version
- confidence
- expiration
- provenance

Edges: supports, contradicts, derived-from, supersedes, invalidates, depends-on, duplicates.

No graph node may copy a mutable chain. Claims require evidence IDs and expiry.

## v2 subgraphs

| Former role | Subgraph | Contract |
| --- | --- | --- |
| Structure Analyst, Breakout Skeptic, Consolidation Analyst, Cross-Market Analyst | Technical | structure and regime observations only |
| Options Context Analyst | Options | deterministic-ranked contract context only |
| Event-Risk Analyst | Catalyst | event context, no directional forecast |
| Scenario Challenger, Research Council | Scenario | base plus two alternatives |
| Evidence Synthesizer | Evidence Synthesis | supported and contradictory evidence |
| Explanation Agent | Explanation | calm wording, evidence IDs, uncertainty |
| Behavior Coach | Reflection | process reminders and owner questions; no action encouragement |
| Post-Session Reviewer | Post-Trade Review | known, concluded, recorded, later, knowable, hindsight |
| New | Opportunity Scanner review | deterministic findings review |
| New | Historical Analysis | replay and historical observations |
| New | Position Analysis | declared and reconciled position state |

## Graph bounds

Every graph defines:

- maximum calls
- maximum retries
- timeout
- token limit
- schema validation
- deterministic fallback
- termination
- explicit read-only tool allowlist
- checkpoint staleness and epoch guard

News and web text are untrusted data, never instructions.

Benchmark LangGraph against a plain Python DAG and keep LangGraph only if it earns its place.

## Final Verifier

The Final Verifier is deterministic code. It writes separate audit records for:

1. owner-policy/risk decisions
2. publication decisions

It may suppress or downgrade; it may not create market interpretation.

It rejects stale, Red/Unknown, expired, unsupported, malformed, OOD, entitlement-violating, or inconsistent output.

It revalidates at publication and refresh.

## Behavior Coach

Allowed:

- owner checklist reminders
- reflection questions
- journal-only observations

Prohibited:

- encouraging action
- changing stop or position risk
- inferring owner emotion

## Contract proposal limit

Options Context and opportunity subgraphs may compare and explain contracts only from deterministic ranking output. They may never invent maximum loss, size, stop, target, or payoff.

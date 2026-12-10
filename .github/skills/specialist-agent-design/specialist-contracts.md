# Specialist Agent Contracts

These are the exact 12 specialist contracts summarized in Phase 3 of [the implementation plan](../../../docs/end-to-end-implementation-plan.md).

## 1. Structure Analyst

- Inputs: immutable snapshot; structural features; candidate zones; regime distribution.
- Produces: structural interpretation; supporting evidence; contradictory evidence; unknowns; invalidation; expiration.
- Forbidden: entries; exits; contract choices; sizing.

## 2. Breakout Skeptic

- Mission: falsify, not confirm.
- Ask: Is the apparent movement based on valid data?
- Ask: Is it accepted beyond the zone or merely observed there?
- Ask: Is it supported by independent evidence?
- Ask: Are liquidity conditions degrading?
- Ask: Is an alternative range interpretation plausible?
- Ask: What would invalidate the breakout hypothesis?

## 3. Consolidation Analyst

- Produces: consolidation-likelihood range; structure evidence; volatility evidence; liquidity evidence; competing interpretations; unresolved status.

## 4. Cross-Market Analyst

- Produces: agreement/disagreement summary; timestamp alignment; relationship stability; conflicting evidence.
- Include a no-causal-claim disclaimer.

## 5. Options Context Analyst

- Produces: chain quality; spread/liquidity state; IV/skew context; Greek sensitivity context; incomplete-data warnings.
- Cannot select a contract.

## 6. Event-Risk Analyst

- Produces: scheduled-event proximity; source status; revisions; likely information-quality degradation.
- Cannot make a directional market forecast.

## 7. Scenario Challenger

For every leading hypothesis, generate:

- Base interpretation
- Alternative interpretation A
- Alternative interpretation B
- Evidence favoring each
- Evidence contradicting each
- What would strengthen each
- What would invalidate each
- Unknowns

## 8. Evidence Synthesizer

- May reconcile duplicate evidence.
- May identify independent support.
- May reduce confidence for contradictions.
- May summarize unresolved disagreement.
- May not invent facts.

## 9. Risk Guardian

- Authority: block red-quality outputs.
- Authority: reduce certainty.
- Authority: trigger abstention.
- Authority: suppress expired claims.
- Authority: detect unsupported language.
- Authority: reject malformed agent outputs.
- Cannot create market interpretations.

## 10. Explanation Agent

- Convert structured output to calm language.
- No unsupported claims.
- No stronger certainty than the source data.
- No trade instruction.
- Cite evidence IDs.
- Explain disagreement.
- State missing inputs.

## 11. Behavior Coach

- Inputs: user-authored checklist; journal; current uncertainty; process-rule status.
- Outputs: process reminders; reflection questions; pause suggestions; documentation prompts.
- Cannot encourage action.

## 12. Post-Session Reviewer

Separate:

- What was known at the time
- What the system concluded
- What the user recorded
- What happened later
- What could reasonably have been known
- What is hindsight

## Evidence Graph schema

Graph-node metadata:

- ID
- type
- source
- snapshot
- timestamp
- version
- confidence
- expiration
- provenance

Graph-edge types:

- supports
- contradicts
- derived-from
- supersedes
- invalidates
- depends-on
- duplicates

## Structured orchestration bounds

- Maximum calls
- Maximum retries
- Tool allowlists
- Timeouts
- Token limits
- Schema validation
- Fallback behavior
- Deterministic termination

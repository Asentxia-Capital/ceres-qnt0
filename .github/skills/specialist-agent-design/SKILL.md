---
name: specialist-agent-design
description: "Use for Phase 3 Evidence Graph v2 subgraphs, bounded agent orchestration, deterministic Final Verifier publication policy, Behavior Coach limits, and advisory-only contract proposals."
---

# Specialist Agent Design

Use this workflow for Evidence Graph records, structured specialist outputs, bounded orchestration, and advisory-only synthesis. Exact contracts are in [specialist-contracts.md](./specialist-contracts.md).

## 1. Inspect governing sources

1. Read [docs/data.md](../../../docs/data.md) and plan sections `7` and `12`.
2. Inspect existing agent schemas, prompts, tool allowlists, orchestration, traces, and fallback behavior.
3. Confirm the task belongs in Phase 3 and that Phase 1 replay and Phase 2 feature/model gates have passed.

## 2. Model Evidence Graph data

1. Graph nodes have ID, type, source, snapshot, timestamp, version, confidence, expiration, and provenance.
2. Graph edge types are supports, contradicts, derived-from, supersedes, invalidates, depends-on, and duplicates.
3. Model the chain Observation -> Feature -> Model inference -> Agent claim -> Analysis result.
4. Reconcile duplicates by evidence ID rather than inventing facts.
5. Contradictions must lower confidence or remain unresolved.
6. Every displayed claim must reconstruct source snapshots, evidence, model versions, policy decisions, and correlation IDs.

## 3. Bound orchestration

Use a bounded event-triggered flow:

Snapshot -> Data Sentinel -> Feature/AMSE/Quant -> Technical/Options/Catalyst subgraphs -> Scenario -> Evidence Synthesis -> deterministic Final Verifier -> Explanation -> Dashboard -> Audit.

Set maximum calls, maximum retries, tool allowlists, timeout, token limit, output-schema validation, fallback behavior, and deterministic termination. Do not allow open-ended loops.

## 4. Apply Final Verifier policy

The deterministic Final Verifier may:

- block red-quality outputs;
- reduce certainty;
- trigger abstention;
- suppress expired claims;
- detect unsupported language;
- reject malformed agent outputs.

The Final Verifier cannot create market interpretations. Malformed output fails closed. Agent unavailability falls back to deterministic summaries.

## 5. Maintain advisory framing

- No entries, exits, contract choices, sizing, direction-as-action, or broker/access behavior.
- Options agents may propose contracts only from deterministic ranking output.
- Event-Risk Analyst cannot make a directional market forecast.
- Behavior Coach cannot encourage action or alter risk limits.
- Explanation Agent cannot support stronger certainty than the evidence and must cite evidence IDs.
- No output may use guaranteed, perfect, buy-now, profit-projection, or urgency-only-on-price language.

## 6. Validate agent contracts

1. Test valid, malformed, unsupported, contradictory, stale, and Red/Unknown evidence.
2. Check schema validity, evidence citation coverage, contradiction handling, unsupported-claim rate, latency, retries, and trace reconstruction.
3. Verify claim expiration and invalidation conditions.
4. Require tools to be read-only and allowlisted.
5. Invoke the Arch Auditor for non-trivial agent, Evidence Graph, or orchestration changes.


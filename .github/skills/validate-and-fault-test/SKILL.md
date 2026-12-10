---
name: validate-and-fault-test
description: "Use for narrow-first tests, deterministic live/replay parity, SQLite/DuckDB recovery, 19-fault sweeps, negative execution-capability tests, and audit-ready reports."
context: fork
---

# Validate and Fault Test

Use this workflow for narrow-first verification, deterministic replay parity, CI gates, and fault-injection sweeps. The exact 19 scenarios are in [fault-scenarios.md](./fault-scenarios.md).

## 1. Discover repository verification

1. Read manifests, scripts, task runners, workflows, package configuration, and existing test files.
2. Do not invent a test command or package layout.
3. Read [docs/data.md](../../../docs/data.md) and the relevant validation sections in [end-to-end-implementation-plan.md](../../../docs/end-to-end-implementation-plan.md).
4. Identify the smallest test scope covering the changed behavior.

## 2. Run narrow-first

1. Run the repository-defined targeted unit, contract, schema, numerical, or replay test for the changed file or service.
2. Report the exact command and observed exit status/output.
3. Never claim success when a command was not executed.
4. Expand only to related suites or the repository CI gate when narrow results justify it.
5. Stop and preserve the actual failure; do not retry destructive or unknown commands.

## 3. Verify replay determinism

1. Reuse the same fixture and the same replay seed in live and replay calculations.
2. Compare event ordering and source watermarks.
3. Verify no future-data visibility.
4. Verify correction, duplicate, and disconnect behavior.
5. Confirm exact snapshot reconstruction.
6. Compare live and replay features within the documented tolerance.
7. Reproduce only the intended snapshot and no later outcome.

## 4. Run relevant fault scenarios

1. Select scenarios that cover the changed surface.
2. For a complete sweep, run all 19 scenarios from [fault-scenarios.md](./fault-scenarios.md).
3. Verify less data reduces confidence.
4. Verify invalid data suppresses affected analysis.
5. Verify model failure uses baseline fallback.
6. Verify agent failure uses deterministic explanation.
7. Verify unknown state abstains.

## 5. Structured pass/fail report

```text
Scope:
Commands:
Observed output:
PASS:
FAIL:
NOT RUN:
Replay parity:
Fault scenarios:
Remaining risk:
```

Use exact command text and concise observed evidence. Mark `NOT RUN` for unavailable tools or suites and explain why.

## 6. Required negative and capability checks

- A test fails if order, staging, cancel, modify, exercise, or broker-write endpoints enter or execute in the advisory runtime.
- A capability test proves no order-capable credential exists on the advisory host.
- Read-only sync with stale-state checks must pass before reconciliation use.
- An offline simulated order must be unreachable from a live or broker adapter.
- A manual fill commits durably and idempotently before acknowledgement.

## 7. Completion gate

Do not mark advisory production ready unless live/replay parity, schema/contract tests, calibration, agent schema tests, unsupported-language tests, security/dependency/infrastructure checks, performance, and rollback artifacts relevant to the implementation have been observed. A skipped mandatory test, or one marked NOT RUN, is BLOCK. Only non-mandatory tests may be listed as not run.


---
name: quant-ml-governance
description: "Use for deterministic quant/options features, Greek assumptions, AMSE, temporal validation, owner-configured promotion gates, backtesting, calibration, and 21-field model cards."
---

# Quant and ML Governance

Use this workflow for feature definitions, options analytics, model baselines, temporal validation, and model promotion. The Model Card template is in [model-card-template.md](./model-card-template.md).

## 1. Inspect and frame

1. Read [docs/data.md](../../../docs/data.md), feature principles in `5.1`-`5.9`, research and promotion rules in `6.1`-`6.2`, and MLOps rules in `8.2`-`8.3`.
2. Inspect existing feature and model manifests, model registries, fixtures, and test runners.
3. Define the research question, target, label availability time, intended use, baseline, metrics, and candidate scope.
4. Halt if the repository has no implementation or if promotion would precede replay, deterministic feature, calibration, or shadow gates.

## 2. Specify deterministic features

1. Record feature name, mathematical definition, input fields, event-time rules, warm-up period, missing-data behavior, update cadence, version, expected range, test cases, owner, rationale, and known limitations.
2. Use Python, Polars/Pandas, NumPy, and SciPy where appropriate.
3. Do not use an LLM to calculate market numerics.
4. Use only licensed and entitlement-aware inputs.
5. Reuse the live feature path for replay and compare within documented tolerance.
6. For each numerical function, add independent expected values or replay fixtures and edge cases, not implementation-self assertions.
7. Propagate option-chain incompleteness into uncertainty.

## 3. Handle Greek assumptions

1. Internal Greek calculations are allowed only with required inputs and a validated model.
2. Vendor Greek values require source provenance.
3. Record source, model assumptions, timestamp, interest-rate input, volatility input, time-to-expiration convention, and dividend assumption.
4. Identify vendor versus internal calculation.
5. Mark rho and higher-order sensitivities only after validation.
6. Never display aggregate exposure estimates as proven support/resistance or dealer-position facts.

## 4. Prevent temporal leakage

1. Define prospective labels without future leakage.
2. Use chronological train/validation/test boundaries and walk-forward or temporal cross-validation.
3. Keep one untouched test period; never tune against it.
4. Check target, look-ahead, survivorship, selection, timestamp, and benchmark leakage.
5. Align event and provider timestamps with the snapshot as-of time.
6. Require identical snapshots and evaluation periods for champion/challenger comparisons.

## 5. Calibrate and evaluate

1. Select metrics before evaluation.
2. Compare against the approved baseline and current champion.
3. For probabilities or confidence, evaluate calibration with isotonic regression or Platt scaling as applicable.
4. Report Brier score, calibration error, confusion matrix, class false positives, abstention rate, and out-of-distribution performance.
5. Slice results by session phase, volatility state, liquidity state, chain completeness, and data-quality state.
6. Reject promotion justified solely by simulated profit.

## 6. Author or audit the Model Card

1. Complete all 21 fields in [model-card-template.md](./model-card-template.md).
2. Record dataset, feature, code, configuration, dependency, and model versions.
3. Define missing-data, stale, partial-chain, invalid-input, novelty, and out-of-distribution behavior.
4. Record approval history and independent model-risk review.
5. Define monitoring, drift thresholds, rollback, and fallback behavior.
6. Never expose uncalibrated scores as probabilities.

## 7. Promotion gate

Promote only after temporal validation, untouched test evaluation, leakage checks, cost-aware net expectancy, calibrated probabilities, slice stress tests, approved owner drawdown limits, model-card completion, artifact registration, forward shadow comparison, and manual owner approval.

Never promote on simulated profit alone. Anything needing a live SPXW source remains blocked until the source is owned, licensed, and capability-tested.


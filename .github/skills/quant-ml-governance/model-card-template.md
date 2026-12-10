# 21-Field Model Card Template

**TODO: verify** — The owner has not decided whether to keep this repository 21-field template.

The plan's governance requirements call for a model card or equivalent record containing the fields below. Count: 21 fields. The implementation plan does not print a separate field-by-field template, so this template preserves the repository's already-stated 21-field governance vocabulary; see the ambiguity note in the verification summary.

## Required fields

1. `intended_purpose`
2. `prohibited_uses`
3. `owner`
4. `model_version`
5. `code_version`
6. `dataset_manifest`
7. `feature_set_version`
8. `label_definition`
9. `temporal_split`
10. `baseline_comparison`
11. `evaluation_metrics`
12. `calibration_results`
13. `slice_level_results`
14. `missing_data_behavior`
15. `novelty_or_out_of_distribution_behavior`
16. `known_failure_modes`
17. `approval_history`
18. `monitoring_requirements`
19. `drift_thresholds`
20. `rollback_criteria`
21. `fallback_behavior`

## Record template

```yaml
intended_purpose:
prohibited_uses:
owner:
model_version:
code_version:
dataset_manifest:
feature_set_version:
label_definition:
temporal_split:
baseline_comparison:
evaluation_metrics:
calibration_results:
slice_level_results:
missing_data_behavior:
novelty_or_out_of_distribution_behavior:
known_failure_modes:
approval_history:
monitoring_requirements:
drift_thresholds:
rollback_criteria:
fallback_behavior:
```

## Required governance review

- State when labels become knowable.
- Define and compare against the simplest meaningful baseline.
- Document temporal train, validation, and untouched test periods.
- Check target, look-ahead, survivorship, selection, and timestamp leakage.
- Report calibration for exposed probabilities or confidence values.
- Evaluate session phase, volatility, liquidity, data-quality, missing-feature, stale-feature, partial-chain, invalid-input, and out-of-distribution slices.
- Record data, feature, code, configuration, dependency, and model versions.
- Record training/evaluation periods, assumptions, limitations, and known failure modes.
- Compare with the approved baseline and current champion using identical snapshots and evaluation periods.
- Use champion/challenger or shadow evaluation for materially changed models.
- Specify rollback conditions and the approved fallback.
- Record owner-config and policy versions used for sizing or promotion.
- Never promote on simulated profit alone.
- Record drawdown limits from owner-approved policy.
- Record forward shadow period and owner promotion approval.

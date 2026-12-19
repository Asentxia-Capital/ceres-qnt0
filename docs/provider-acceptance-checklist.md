# Provider Acceptance Checklist (V2.1 Task 2: Purpose Governance)

Status: PROPOSAL for owner review. This checklist grants no rights, enables no
live data, and changes no row in `config/entitlements.yaml`. Real data stays
disabled for every purpose until the owner approves it with evidence.

## 1. Purpose taxonomy

`ceres_contracts.provider_governance.PURPOSES` (purpose-governance version `2.1.0`):

| Purpose | Backing v1 right | Needs explicit `PurposeGrant` |
| --- | --- | --- |
| `local_compute` | none (requires `storage_right == allowed`) | yes |
| `display` | `display_right` | no, but a matching grant can restrict |
| `store_retain` | `storage_right` and `retention_right` | no, but a matching grant can restrict |
| `research` | none (requires `storage_right == allowed`) | yes |
| `derived_use` | none (requires `storage_right == allowed`) | yes; artifact must be `derived` |
| `model_export_training` | none (requires `storage_right == allowed`) | yes; artifact must be `derived` |
| `redistribution` | `redistribution_right` | no; raw data is always denied |

Display, receipt, or one allowed purpose never implies any other purpose.

## 2. Interface

```python
authorize_use(
    entitlement, purpose, as_of_utc, artifact_class, *,
    purpose_policy=None, requested_freshness=None,
    instrument=None, capabilities=None,
) -> UseDecision

authorize_join(
    entitlements, purpose, as_of_utc, artifact_class, *,
    purpose_policy=None, requested_freshness=None,
    instruments=None, capabilities=None,
) -> UseDecision

require_authorized_use(decision) -> decision  # raises PermissionError on refusal
```

`UseDecision` carries `allowed`, a deterministic `reason_code`, `purpose`,
`artifact_class`, `sources`, `blocking_sources`, and `schema_version`
(`"2.1.0"`). `authorize_use` returns refusals instead of raising, so callers
can log the reason. `require_authorized_use` is the enforcement helper for
UI, research, and tool-invocation call sites. It raises `PermissionError`
unless the value is a `UseDecision` with `allowed is True` **and**
`reason_code == "allowed"`.

## 3. Fail-closed evaluation order

The first matching rule decides:

1. `as-of-invalid`: `as_of_utc` is not a canonical non-negative int64
   nanosecond integer (naive/aware `datetime`, strings, floats, bools,
   negatives, and values above int64 are refused).
2. `purpose-unknown`, `artifact-class-unknown`, `freshness-unknown`.
3. `entitlement-missing` / `entitlement-invalid` / `purpose-policy-invalid`.
4. `artifact-class-mismatch`: `derived_use` and `model_export_training`
   require `derived`; a raw artifact class must equal the entitlement's
   `data_classification`.
5. `entitlement-revoked`: policy listed in
   `PurposePolicyExtension.revoked_entitlement_policies`.
6. `entitlement-not-yet-effective` (`as_of < reviewed_at_utc`) or
   `entitlement-expired` (`as_of >= expires_at_utc`).
7. `entitlement-unverified`: status not `verified`/`owner-confirmed`, or no
   evidence references.
8. `delayed-as-live`: `requested_freshness == "live"` and the entitlement is
   not `live` with zero delay. A `mixed` entitlement passes only when the
   exact `(source, instrument)` row resolved from the **trusted capability
   registry snapshot** (`config/source-capabilities.yaml`, loaded and
   validated as `SourceCapabilityMatrix`) exists, is enabled, matches the
   entitlement's `entitlement_policy`, is valid at
   `evaluated_at_utc <= as_of_utc < expires_at_utc`, and lists that
   instrument's feed as `live` with zero delay. Missing, unregistered,
   disabled, policy-mismatched, expired, or future-dated rows are refused.
   A caller-supplied `capabilities` matrix is never authoritative: it can
   only narrow the trusted result (its own matching row must also pass the
   same checks). A caller row edited to claim live SPX/SPXW cannot override
   the registry's delayed feeds.
9. `source-inactive`: disabled, planned, or human-use-only sources.
10. Purpose right: `purpose-right-denied`, `purpose-right-unknown`,
    `purpose-right-missing` (no grant for a grant-only purpose), or
    grant defects (`artifact-class-not-granted`, revoked/expired/unverified
    grants).
11. `allowed`.

Grant rules: grants are scoped to `(entitlement_policy, source, purpose)` and
list allowed artifact classes. Grants need evidence and an approved
verification status. When several grants match, the most restrictive wins. A
grant can never lift a v1 `unknown` or `denied` right, and raw-data
redistribution is always denied.

## 4. Cross-source joins

`authorize_join` evaluates every contributing entitlement for the same
purpose, time, artifact class, and freshness. The combined artifact is allowed
only if every source is allowed (most restrictive wins). Any restricted,
unverified, expired, revoked, inactive, missing, or delayed-as-live member
refuses the join, and `blocking_sources` names the members that refused.
Fewer than two members, or fewer than two distinct canonical source IDs
(for example the same source passed twice), returns
`join-too-few-sources`. A derived artifact
built from a join must be re-authorized for its downstream purpose; a join
never upgrades rights.

## 5. Source audit against real repository config

Observed from `config/entitlements.yaml`, `config/source-capabilities.yaml`,
and `config/timestamp-contracts.yaml` at base `a40c7bc`. Every row expires at
`1828742400000000000` ns = 2027-12-14 00:00 UTC (2027-12-13 17:00 Phoenix).

| Source | Delivery | Display / storage / retention / redistribution | Result for all 7 purposes |
| --- | --- | --- | --- |
| moomoo | live | unknown / unknown / denied / denied | refused (`purpose-right-unknown`; redistribution `purpose-right-denied`) |
| ibkr | mixed (ES 600s, SPX 900s, SPXW 900s delayed; SPY live) | unknown / unknown / denied / denied | refused; any live request without a live instrument feed is `delayed-as-live` |
| thetadata | delayed 86400s (FREE, EOD only) | unknown / unknown / denied / denied | refused; live requests `delayed-as-live` |
| fred | delayed 86400s (daily) | unknown / unknown / denied / denied | refused; live requests `delayed-as-live` |
| databento | unknown, disabled | denied / denied / denied / denied | refused (`source-inactive`) |
| unusual-whales | unknown, planned | denied / denied / denied / denied | refused (`source-inactive`) |
| benzinga | unknown, human-use-only | denied / denied / denied / denied | refused (`source-inactive`) |

Timestamp semantics: moomoo SPX/SPXW/VIX availability is `unavailable` and
`todo-verify`, so it is excluded from strict replay. IBKR, ThetaData, and FRED
contracts are owner-confirmed. Diagnostics alone do not grant admission.

## 6. Acceptance checklist per provider (owner-run)

- [ ] Account evidence: plan/tier, granted scopes, read-only credential proof.
- [ ] Timestamp semantics per message type (event, provider, received, available).
- [ ] Availability clock and declared delay per instrument/session.
- [ ] Quote side age and staleness behavior.
- [ ] Coverage, corrections, and late revisions.
- [ ] Permission for non-display use: local compute, research, derived use.
- [ ] Rate limits and quotas.
- [ ] Retention limits and storage rights.
- [ ] Derived-use, model export/training, and redistribution terms.
- [ ] Expiry/renewal date and revocation procedure.
- [ ] Owner approval recorded before any real-data purpose is enabled.

## 7. Limitations

- Purpose grants are in-memory policy objects; no config file stores them, and
  none exist for real providers today.
- The trusted capability registry snapshot is read from the repository
  `config/source-capabilities.yaml`. A caller-supplied `capabilities`
  matrix is trusted registry input only in the narrowing sense: it can
  never widen or override the snapshot, and it cannot upgrade delayed, EOD,
  historical, offline, or unknown delivery.
- **OPEN ACCEPTANCE GATE:** runtime wiring of `authorize_use` /
  `require_authorized_use` into UI, research workers, and tool invocation
  is not done; until wired end-to-end they are helper boundaries only.
- **OPEN MANDATORY ACCEPTANCE GATE:** downstream provenance enforcement
  (`require_committed_provenance`, Task 1) remains a separate gate before
  authoritative analytics consume observations.

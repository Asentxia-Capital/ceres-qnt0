# CERES QNT0 Handoff

## V2.1 Task 1 — P1-R4 Committed Bodies and Causal Admission

- **Branch:** `feat/v21-p1-r4-committed-body-admission` (local only; not pushed, no PR)
- **Base SHA:** `ee487373e010f749b76ff2ad127748ae580f387d` (`main` after PR #38 `ceres_bridge`)
- **Status:** Local implementation complete; awaiting independent review and owner approval.
- **Changed files:**
  - `src/ceres_features/models.py`: added `BodyProvenance = Literal["committed-storage", "caller-supplied-unverified"]` and backward-compatible `AdmittedObservation.body_provenance` (default `"caller-supplied-unverified"`).
  - `src/ceres_features/watermark.py`: added `ResolvedBody`, `_validate_body_envelope`, and `resolve_committed_body(record, caller_body=None)` using `ceres_contracts.storage_contracts.value_body_digest` over exact committed UTF-8 bytes; integrated into fresh `admit` and checkpoint/resume `admit_next` (making `bodies` optional). Conflicting caller bodies and corrupt/invalid committed bodies fail closed with `FeatureIntegrityError` and never fall back to caller-supplied values.
  - `src/ceres_features/__init__.py`: exported `BodyProvenance`, `ResolvedBody`, and `resolve_committed_body`.
  - `tests/test_v21_r4_admission.py`: added 9 tests covering all supported record types, digest verification, conflicting caller refusal, corrupt committed-body no-fallback, envelope consistency, legacy bodyless provenance, checkpoint/resume parity & tamper rejection, causal cutoff exclusion, and end-to-end `ParquetSegmentStorage` -> `DuckDBHistoryReader` -> `ReplayEngine.run_storage` -> `admit` parity.
- **Protected files:** Untouched (`schemas/`, `pyproject.toml`, `uv.lock`, `authority.py`, `test_p1_auth.py`, `config/entitlements.yaml`).
- **Rollback:** Additive branch with zero SQLite `user_version` or Parquet schema changes (remains `user_version 3` from R4). Roll back cleanly via `git revert <commit>` or deleting the local branch.
- **Next proposed work package (PROPOSED, not started):** V2.1 Task 2 — Purpose-based data authorization (`authorize_use(...)` in `ceres_contracts.provider_governance`) and provider acceptance checklist.

## Prior Baseline Summary (`main` @ `ee487373e010f749b76ff2ad127748ae580f387d`)

- **Phase 1:** Signed off (Owner-confirmed Dec 11, 2026) for offline deterministic Phase 2 engineering scope only (`docs/phase-1-acceptance.md`). Live market-data connection remains unapproved.
- **Merged through Dec 17, 2026:** R4 value-body storage (`7fc1eff`, SQLite `user_version 3`), T1 ThetaData FREE EOD (`0ed3863`), U1 Unusual Whales fail-closed client (`9f1aebd`), R1 registry calendar history back to 2023-06-01 (`3427370`), M1–M3 daily movers / flow join / advisory plans (`ec11aaf`, `10878bb`, `c24fa47`), L1 Moomoo live feed with App Key (`7e9c52f`, RTH live diagnostic still pending), and `ceres_bridge` loopback read-only SPXW 0DTE cockpit API (`ee48737`).
- **Open / Unmerged items:** PR #39 (Dependabot Python bumps, separate review); unmerged remote branch `origin/feat/ceres-adk-quant-assistant` (`ad743da`, preserved for separate review before Task 9); R1 holiday TODOs in `docs/r1-registry-calendar.md`; Moomoo RTH live diagnostic and live entitlement resolution remain pending.
- **Pre-R4 rollback note:** R4 added a nullable body-checksum column in SQLite `user_version 3`; rolling back code prior to R4 (`7fc1eff`) requires restoring a pre-upgrade SQLite v2 backup.

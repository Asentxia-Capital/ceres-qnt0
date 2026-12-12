# CERES Phase 1 Acceptance

**PROPOSAL** — This document records implementation and test evidence for Phase
1 work packages 1 through 9. It does not authorize a live market-data
connection or any broker-facing capability. Phase 2 authorization is recorded
under Owner Phase 1 Sign-Off and is scoped to offline, deterministic
engineering work only.

## Scope and integration graph

**VERIFIED (repository implementation)** — The acceptance boundary is
synthetic and offline:

```text
synthetic IBKR-like fixture
  -> IbkrSyntheticReadOnlyAdapter
  -> canonical MarketEvent
  -> entitlement, capability, and timestamp governance
  -> configured Registry calendar/session
  -> manifest-only Silver Parquet and APSW SQLite ledger
  -> deterministic Data Sentinel
  -> availability-time ReplayEngine
  -> HMAC-authenticated checkpoint
```

**VERIFIED (repository implementation)** — The end-to-end test uses
`ceres_contracts`, `ceres_registry`, `ceres_sentinel`, and `ceres_replay`
public APIs. The synthetic adapter remains transport-free and
strict-replay-ineligible; the test-only normalized handoff has a separate,
explicit synthetic replay entitlement and timestamp contract.

**VERIFIED (repository implementation)** — Normal RTH, early-close GTH, the
unverified early-close RTH boundary, and a closed weekend are resolved through
the configured registry rather than market-hour literals in test code.

## Verification commands

The following commands are acceptance gates. Observed results in the table
were recorded at Phase 1 acceptance (pre-WP-10) and are not replaced by later
runs.

**VERIFIED (local command output, 2026-12-12)** — A later Round 2 remediation
run of `uv run ruff format --check .` reported 54 files already formatted, and
`uv run pytest -q` reported 1700 passed, 0 skipped. That run is not the Phase
1 acceptance gate.

| Command | Observed evidence |
| --- | --- |
| `uv sync --locked` | Exit 0; 25 locked packages installed. |
| `uv run pytest -q tests/test_p1_acceptance.py` | Exit 0; 7 passed, 0 skipped. |
| `uv run ruff check .` | Exit 0; all checks passed. |
| `uv run ruff format --check .` | Exit 0; 48 files already formatted. |
| `uv run python -m ceres_contracts.schema --check` | Exit 0; schema is current. |
| `uv run pytest -q` | Exit 0; 1115 passed, 0 skipped. |
| GitHub pull-request checks | 8/8 green, including Ubuntu and Windows Python jobs. |
| `git hash-object uv.lock` | `f8bf753757c5f8da04f3d952f29b9abc83e9f798`, identical to base SHA `207ae4c192194da5148d8c66814ed4141bba807e`. |

**VERIFIED (repository evidence)** — Mandatory acceptance tests contain no
`skip`, `skipif`, `xfail`, or `importorskip`; the full-suite result below is the
source for the observed skip count on the local platform.

## Phase 1 marker evidence

Every Phase 1 marker is implemented or preserved by the cited tests. The
acceptance suite adds integration evidence without replacing package-specific
invariants.

| Marker | Gate and observed evidence | Implementation and test evidence |
| --- | --- | --- |
| `P1-CONTRACT-01` | Canonical contract round-trip and schema drift; full suite. | [Canonical contracts](../src/ceres_contracts/contracts.py), [contract tests](../tests/test_p1_contract.py) |
| `P1-CONTRACT-02` | Subordinate contracts round-trip; full suite. | [Canonical contracts](../src/ceres_contracts/contracts.py), [contract tests](../tests/test_p1_contract.py) |
| `P1-CONTRACT-03` | Canonical names and anti-aliasing; full suite. | [Canonical contracts](../src/ceres_contracts/contracts.py), [contract tests](../tests/test_p1_contract.py) |
| `P1-CONTRACT-04` | Exact timestamp, pattern, and Decimal parity; full suite. | [Canonical contracts](../src/ceres_contracts/contracts.py), [contract tests](../tests/test_p1_contract.py) |
| `P1-CONTRACT-05` | EvidenceClaim actionability; full suite. | [Canonical contracts](../src/ceres_contracts/contracts.py), [contract tests](../tests/test_p1_contract.py) |
| `P1-CONTRACT-06` | Bounded TradeSuggestion loss; full suite. | [Canonical contracts](../src/ceres_contracts/contracts.py), [contract tests](../tests/test_p1_contract.py) |
| `P1-CONTRACT-07` | Policy/publication lineage validation; full suite. | [Canonical contracts](../src/ceres_contracts/contracts.py), [contract tests](../tests/test_p1_contract.py) |
| `P1-CONTRACT-08` | Separate PolicyDecision and AuditRecord; full suite. | [Canonical contracts](../src/ceres_contracts/contracts.py), [contract tests](../tests/test_p1_contract.py) |
| `P1-AUTH-01` | Negative source-tree capability scan reaches every Phase 1 package. | [Authority tests](../tests/test_p1_auth.py), [acceptance authority proof](../tests/test_p1_acceptance.py) |
| `P1-AUTH-02` | Credential and authority boundary rejects broker-write capability. | [Authority boundary](../src/ceres_contracts/authority.py), [authority tests](../tests/test_p1_auth.py) |
| `P1-AUTH-03` | No broker adapter or simulator path. | [Authority tests](../tests/test_p1_auth.py) |
| `P1-SQLITE` | Bundled safe APSW/SQLite WAL guard; full suite. | [SQLite guard](../src/ceres_contracts/sqlite_guard.py), [authority tests](../tests/test_p1_auth.py) |
| `P1-ENTITLEMENTS` | Fail-closed rights and effective periods; full suite. | [Governance contracts](../src/ceres_contracts/provider_governance.py), [governance tests](../tests/test_p1_provider_governance.py) |
| `P1-CAPABILITIES` | Complete source-capability matrix; full suite. | [Governance contracts](../src/ceres_contracts/provider_governance.py), [governance tests](../tests/test_p1_provider_governance.py) |
| `P1-TIMESTAMPS` | Timestamp mappings and strict availability admission; full suite. | [Governance contracts](../src/ceres_contracts/provider_governance.py), [governance tests](../tests/test_p1_provider_governance.py) |
| `P1-CALENDAR-01` | Effective-dated instrument selection; full suite. | [Registry](../src/ceres_registry/registry.py), [calendar tests](../tests/test_p1_calendar.py) |
| `P1-CALENDAR-02` | RTH, GTH, curb, and overnight separation; full suite. | [Registry](../src/ceres_registry/registry.py), [calendar tests](../tests/test_p1_calendar.py) |
| `P1-CALENDAR-03` | DST and AM/PM settlement; full suite. | [Registry](../src/ceres_registry/registry.py), [calendar tests](../tests/test_p1_calendar.py) |
| `P1-CALENDAR-04` | Holidays, early closes, and expiration calendar; full suite. | [Registry](../src/ceres_registry/registry.py), [calendar tests](../tests/test_p1_calendar.py) |
| `P1-CALENDAR-05` | Registry revision propagation and invalidation; full suite. | [Registry](../src/ceres_registry/registry.py), [calendar tests](../tests/test_p1_calendar.py) |
| `P1-CALENDAR-06` | No hard-coded market-hours constants in `src`; full suite. | [Calendar tests](../tests/test_p1_calendar.py) |
| `P1-ADAPTER` | Pure-data synthetic IBKR boundary; full suite. | [Synthetic adapter](../src/ceres_contracts/provider_boundary.py), [adapter tests](../tests/test_p1_ibkr_adapter.py) |
| `P1-STORAGE-01` | Entitlement-gated Bronze/Silver/Gold segments; full suite. | [Segment storage](../src/ceres_contracts/storage_segments.py), [storage tests](../tests/test_p1_storage.py) |
| `P1-STORAGE-02` | APSW WAL ledger, outbox, and durable acknowledgement; full suite. | [SQLite storage](../src/ceres_contracts/storage_sqlite.py), [storage tests](../tests/test_p1_storage.py) |
| `P1-STORAGE-03` | Backup, integrity, and restore recovery; full suite. | [SQLite storage](../src/ceres_contracts/storage_sqlite.py), [storage tests](../tests/test_p1_storage.py) |
| `P1-STORAGE-04` | Atomic Parquet manifest and crash recovery; full suite. | [Segment storage](../src/ceres_contracts/storage_segments.py), [storage tests](../tests/test_p1_storage.py) |
| `P1-STORAGE-05` | Manifest-only DuckDB Arrow reads; full suite. | [History reader](../src/ceres_contracts/storage_segments.py), [storage tests](../tests/test_p1_storage.py) |
| `P1-SENTINEL` | Deterministic fail-closed health, suppression, and recovery; full suite. | [Sentinel service](../src/ceres_sentinel/service.py), [Sentinel tests](../tests/test_p1_sentinel.py) |
| `P1-REPLAY-01` | Availability ordering and replay classifications; full suite. | [Replay engine](../src/ceres_replay/engine.py), [replay tests](../tests/test_p1_replay.py) |
| `P1-REPLAY-02` | Canonical live/replay parity; full suite. | [Replay engine](../src/ceres_replay/engine.py), [replay tests](../tests/test_p1_replay.py) |
| `P1-REPLAY-03` | Authenticated checkpoint resume and tamper rejection; full suite. | [Replay engine](../src/ceres_replay/engine.py), [replay tests](../tests/test_p1_replay.py) |
| `P1-REPLAY-04` | Storage, calendar, entitlement, and Sentinel integration; full suite. | [Replay engine](../src/ceres_replay/engine.py), [replay tests](../tests/test_p1_replay.py) |
| `P1-REPLAY-05` | Stateful and property invariants; full suite. | [Replay tests](../tests/test_p1_replay.py) |
| `P1-REPLAY-06` | Look-ahead and execution-capability boundaries; full suite. | [Replay tests](../tests/test_p1_replay.py) |
| `P1-ACCEPTANCE-01` | Synthetic adapter-to-storage-to-Sentinel-to-replay parity; narrow and full suites. | [Acceptance suite](../tests/test_p1_acceptance.py) |
| `P1-ACCEPTANCE-02` | Stale/gap/order faults and four-proof recovery; narrow and full suites. | [Acceptance suite](../tests/test_p1_acceptance.py) |
| `P1-ACCEPTANCE-03` | Random crash resume, HMAC tamper, look-ahead, and quarantine; narrow and full suites. | [Acceptance suite](../tests/test_p1_acceptance.py) |
| `P1-ACCEPTANCE-04` | Calendar gaps and authority boundary remain fail-closed. | [Acceptance suite](../tests/test_p1_acceptance.py), [authority tests](../tests/test_p1_auth.py) |
| `P1-ACCEPTANCE-05` | Owner Phase 2 start approval is recorded without live or broker authorization. | [Acceptance suite](../tests/test_p1_acceptance.py) |

## Fault and invariant summary

**VERIFIED (repository evidence)** — The synthetic acceptance suite observes:

- bit-identical canonical direct/live and manifest-backed replay outputs;
- identical health states, source watermarks, suppression, certainty, and
  emitted snapshot quality across the two replay paths;
- stale quote suppression and continued RED state when reconnect, verified
  backfill/baseline, reconciliation, or watermark recovery proof is missing;
- explicit duplicate, out-of-order, late-arrival, sequence-gap, data-gap, and
  time-gap dispositions;
- exclusion of unavailable future rows before result, input-hash, or checkpoint
  identity;
- deterministic resume at deterministic random checkpoint points through the
  APSW checkpoint store;
- HMAC authentication rejection for an altered checkpoint;
- checksum failure, quarantine, and fail-closed read after Parquet corruption;
- UNKNOWN for an unverified calendar boundary and RED for a closed weekend;
- an authority tripwire and all-package negative capability scan.

## Known deferred non-blocking nits

- **TODO: verify** — Actual IBKR live option-quote timestamps, sequence
  semantics, SPX/SPXW NBBO coverage, retention/display rights, package tier,
  quotas, latency, and cost remain unverified. The synthetic adapter cannot
  prove them.
- **TODO: verify** — The early-close RTH end on 2026-11-27 remains unresolved
  because configured sources conflict. The registry and Sentinel intentionally
  fail closed at that boundary.
- **TODO: verify** — Live IBKR disconnect/recovery codes and historical-request
  behavior are deferred; Phase 1 evidence uses synthetic offline connection
  states only.
- **VERIFIED (CI evidence)** — Markdown, dependency review, CodeQL, and both
  Ubuntu and Windows Python jobs completed successfully. CI does not replace
  the separate owner approval gate.

## Owner Phase 1 Sign-Off

Status: APPROVED FOR PHASE 2 START (OFFLINE DETERMINISTIC SCOPE ONLY)

**Owner-confirmed (Dec 11, 2026)** — The owner reviewed the Phase 1 (WP-0
through WP-9) implementation evidence, open specification gaps, licensing
constraints, and Phase 1 invariants, and approved starting Phase 2. The
approval covers offline, deterministic Phase 2 engineering work only,
beginning with the WP-10 deterministic options pricing, Greeks, and implied
volatility engine.

A live market-data connection and any broker-facing capability remain a
SEPARATE pending owner decision and are NOT granted by this approval.

CI/test evidence does not approve Phase 2; this section records the explicit
owner decision that does, within the scope above.

No signature or live authorization is prefilled. The owner-confirmed date
records when this scoped approval was given.

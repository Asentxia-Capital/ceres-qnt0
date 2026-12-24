# Moomoo admission milestone

Status: engineering review candidate; live activation and order execution blocked.
No real market data was written to storage. Active rights, timestamp contracts,
provider configuration and original worktrees are unchanged.

## Implemented

- One CERES quote-context lease owns process-global SDK authentication. Concurrent
  gateways refuse before touching credentials. Requests and closure on the same
  gateway are serialized. An unmanaged existing SDK token refuses without reuse,
  overwrite or clearing. Initialization failures attempt cleanup. Failed context
  closure or token clearing quarantines the process until restart.
- The constructor uses asynchronous connection, with the SDK query-connect wait
  configured afterward. This is not a proven universal deadline for SDK shutdown
  or every internal operation. Use a dedicated process; unrelated SDK users can
  bypass a Python-local lease. Never run provider diagnostics inside a UI server.
- SDK history accepts only its documented local datetime string shape. Epoch
  seconds, epoch milliseconds and cloud timestamp formats cannot enter through
  this decoder. America/New_York handles DST; no fixed UTC offset is used.
- Bounded pagination, completed/forming separation, exact deduplication, conflicting
  duplicate refusal, committed-provenance replay and prior writer protections
  are preserved from the unfinished adapter work.
- Ordinary decoded bars retain a frozen Moomoo origin. A writer source argument
  cannot relabel them. Real-provider writes and this adapter's real-provider
  publishing refuse before storage/replay access, even with permissive fixture
  rights. Synthetic origins and spot scalars remain trusted test fixture inputs;
  this helper is not a security sandbox against arbitrary in-process Python.
- A pure cloud permission parser requires explicit, recent US index and US option
  evidence. It emits no account identifier or raw error. It grants no legal usage
  rights, desktop account binding, delivery guarantee or canonical admission.
- `python -m ceres_feed_moomoo.readiness` reports configured blockers offline and
  always refuses activation. It cannot modify rights or open a provider session.
- `scripts/diagnose_moomoo_desktop.py --diagnostic-opt-in` runs only in a private
  native Windows terminal. Hidden App Key input stays out of argv, env and files.
  One bounded HTTP page is held in memory. Output is clocks/counts/types only;
  it contains no prices, opaque page keys, raw licensed payloads or credentials.

## Observed transport evidence

Both native loopback listeners, 11111 and 22222, belong to the same
OpenAPIHost.exe process. The desktop history route returned HTTP 401 without a
key. Standalone OpenD was not started. An authenticated native run is pending.
A connected MCP diagnostic identified US..SPX as IDX and returned one sampled
2026-12-21 09:35:00 bar with epoch seconds and a continuation key; no licensed
prices or raw payload were persisted. MCP availability does not establish that
its session/account matches the local desktop SDK.

Opening External Access regenerated local official docs for desktop 16.44.28008:
`openapi_docs_KMYSIG.html`, generated 2026/12/17, manifest
`sha1:da2a5c5ca4c7acef3bfff2917edc206b4bfca010`. The history route is POST
`/api/history-kline`; Bearer App Key; 5-minute enum 6; no adjustment enum 0;
RTH enum 1; success requires ret_type 0 plus s2c. Epoch timestamps are seconds.
This desktop catalog has no dedicated market-permissions route. Do not guess a
cloud endpoint or reuse the desktop key with a cloud service.

## Remaining external admission gates

| Gate | Evidence needed before activation |
| --- | --- |
| Session/account binding | Fresh authenticated SDK and desktop HTTP results from the same identified session; reconnect and account-change invalidation policy. MCP identity is separate. |
| Product permissions | Explicit SPX cash-index and SPXW option API entitlement evidence. General US stock, login, trading access or a successful quote cannot substitute. |
| Actual delivery | Post-open dual polls at least 12 seconds apart, timestamps vs local UTC, delay/status flags and clock origin, separately for cash SPX and options. A pre-open prior cash close is not a failed live feed. |
| Legal usage | Evidence covering this application's display, normalization, storage, retention duration, derived analysis and assistant use; redistribution remains denied. Current storage/display rights are unknown, retention denied. |
| Canonical clocks | Approved mappings for event, provider publication, local receipt and availability for SPX, SPXW, bar and index-level records. A bar-end label is not publication time; a historical fetch cannot backdate availability. |
| Cash session | Approved cash-index instrument/calendar mapping, regular/holiday/early-close evidence. The existing SPX options registry uses an options session; do not reuse its 16:15 close for cash bars. Never assume 78 bars on every session. |
| History semantics | Same bar compared in memory across authenticated SDK and desktop HTTP, explicit end stamping, DST and early-close checks, pagination completion and separate live/history schema evidence. |
| Recovery | Approved provider corrections/revisions and recovery for separately committed bar/spot batches. Current retries and corrections refuse; no automatic replacement. |
| Analysis and activation | Applicable PurposeGrants, authoritative committed provenance, Sentinel and Final Verifier approval, then separate owner approval for live activation. |

The prior native sample of 78 ordered Dec 21 bars from 09:35 through 16:00 is
sample evidence for end stamping on that session, not a universal contract.
The current diagnostic intentionally does not infer an end-stamp contract from
one clock or infer realtime delivery from a permission level.

## Official references

- [Cloud permission response](https://open.moomoo.com/api/quote/basic-data/permissions):
  explicit product items, cache age and API grant state; distinct from local HTTP.
- [Permission dictionary](https://open.moomoo.com/api/quote/naming-dictionary):
  us_index and us_option are distinct from us_stock.
- [Cloud historical candles](https://open.moomoo.com/api/quote/basic-data/history-kline):
  its millisecond clock is a different contract from desktop epoch seconds.
- [Cboe SPX specifications](https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications):
  options sessions must not silently determine a cash-index session.

No new rights have been inferred from these documents. No push, PR state change,
merge, live feed or canonical Moomoo write is authorized by this report.

## Verification receipt

- Full backend regression: 2,939 passed; four dependency deprecation warnings.
- Independent review: PASS_WITH_WARNINGS, no blocking finding; 163 focused tests
  independently passed. Limits and external gates are listed above.
- Ruff lint and format, SQLite guard, schema drift, whitespace and local Markdown
  checks passed. Windows CI and remote CI have not run for this unpublished diff.
- Original backend HEAD, status and every previously modified/untracked file hash
  match the preservation manifest. No frontend changes were made.
- Native listeners still show only Listen after the unauthenticated HTTP check;
  no standalone OpenD, authenticated SDK call, live ingestion or activation ran.

# R1 registry and calendar prerequisites

Owner-confirmed (2026-12-15): implement R1, publish a Draft PR, mark it ready,
and request Codex review. Merge approval remains separate and specific to the head.

## Verified sources

Checked 2026-12-15. Registry JSON uses `verified` and a source citation for
VERIFIED facts, and `todo-verify` with a note for TODO: verify facts. Citation
`quote` fields prefixed `VERIFIED:` summarize the source rather than reproducing it.

| Fact | Status and official source |
| --- | --- |
| SPY core session | VERIFIED: NYSE Arca core hours and 2026/2027 holiday/early-close table, [NYSE](https://www.nyse.com/trade/hours-calendars). SPY listing identity cross-check: [State Street](https://www.ssga.com/us/en/individual/etfs/state-street-spdr-sp-500-etf-trust-spy). |
| QQQ core session | VERIFIED: Nasdaq US session and 2026/2027 holiday/early-close table, [Nasdaq](https://www.nasdaq.com/market-activity/stock-market-holiday-schedule). |
| CME holiday dates | VERIFIED: complete published Globex holiday date ranges within the new bounded coverage, [CME](https://www.cmegroup.com/trading-hours). This verifies the date inventory; it does not verify product-specific hours on those dates. |
| CME intraday ambiguity | TODO: verify: [overview](https://www.cmegroup.com/markets/equities/sp-500-and-nasdaq-100-futures.html) and [month-end FAQ](https://www.cmegroup.com/trading/equity-index/fairvaluefaq.html) disagree on an intraday halt. The new Globex windows use only the common open intervals and exclude the disputed interval. The gap is a conservative refusal, not an assertion of exchange closure. |
| VX identity, multiplier, normal RTH/extended sessions | VERIFIED: [CFE VX specifications](https://www.cboe.com/tradable_products/vix/vix_futures/specifications). The calendar describes a generic, non-expiring series. |
| CFE holidays and RTH half days | VERIFIED: [CFE 2026/2027 table](https://www.cboe.com/about/hours/us-futures/). Holiday extended-hour boundaries are withheld, including the preceding civil evening. |
| VIX, VIX9D, VIX1D, VIX3M index identities | VERIFIED: [Cboe index-family explanation](https://www.cboe.com/insights/posts/what-the-vix-and-vix-1-d-indices-attempt-to-measure-and-how-they-differ). These are index-level records, not derivative contracts. |

## Coverage and behavior

PROPOSAL implemented: new revisions begin on the verification date, 2026-12-15;
calendar coverage ends exclusively on 2028-01-01. Prior CME and SPY/QQQ revisions
retain their old facts and are linked to their successors. No historical backfill
is granted, including before the old CME start of 2026-12-11.

PROPOSAL implemented: `session_exceptions` carry cited civil-date overrides for
any existing session kind, including weekends. They suppress only the affected
civil-date portion of a weekly interval, preserving neighboring fragments.
Unresolved exceptions raise `UnverifiedFactError`; shortened RTH windows must
carry the early-close flag. Duplicate dates, missing citations, absent session
kinds, and windows outside their civil date are rejected. Legacy Cboe holiday
resolution remains intact. No public contract or schema is changed.

VERIFIED by regression tests: SPY/QQQ resolve their core RTH sessions, with
holidays and exact half-day cutoffs. CFE regular and extended sessions remain
distinct. DST changes affect UTC offsets while preserving local session clocks.
The public unresolved-fact inventory includes exception bodies and historical
revisions, so an old unresolved fact ID can remain listed after its successor
becomes verified.

## TODO: verify and excluded work

- TODO: verify CME product-specific holiday clocks against its downloadable
  schedule. The retrieved official page exposes date ranges but not those rows;
  a direct retrieval also returned HTTP 403. Every affected date fails closed.
  Do not substitute clearing, settlement, messaging-efficiency, or floor calendars.
- TODO: verify the CME intraday discrepancy and an appropriate RTH definition.
  Explicit RTH requests still refuse. Globex classification does not establish
  an ES/NQ dated-contract cutoff or resolve all expiry adjustments.
- TODO: verify CFE holiday extended-session civil-date boundaries against notices.
  Known RTH remains usable; unknown extended periods refuse. VX expiration and
  last-trading resolution remain unavailable. A generic VX record must not be
  used as a dated expiring contract or an automatic roll rule.
- TODO: verify VIX-family dissemination schedules, not option-session schedules.
  Index session resolution refuses; multiplier/tick/settlement/expiry facts are
  intentionally unavailable. No VIX-family index is given derivative terms.
- TODO: verify ETF non-core sessions and remaining ETF facts separately.
  SPY/QQQ core calendars do not claim extended-session completeness. Explicit
  non-core requests refuse; classification outside known core hours means outside
  the encoded core session, not an exchange-wide closure claim.
- PROPOSAL deferred: SPX index-level identity, SPY/QQQ option series, historical
  backfill and any new provider capability. Protected files and dependencies stay
  unchanged. No market payloads or licensed quote fixtures are included.

VERIFIED sources provide the schedule facts only. They do not establish data
rights, feed availability or live acceptance. R1 enables only the verified subset;
downstream features must retain insufficient-data behavior for the TODO items.

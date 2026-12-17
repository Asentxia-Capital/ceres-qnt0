# Daily movers

**PROPOSAL** — `ceres_ranking` ranks completed SPY and QQQ sessions. It does
not place, stage, or transmit anything. `join_price_and_flow` scores in-memory
Unusual Whales alerts with the U1 scorer and joins that view to the price rank.

The universe is the existing registry symbols `QQQ` and `SPY`. No registry
row is added. Thresholds are the versioned config in `data/defaults.json`:
Wilder ATR 14 and a 20-session volume median. The current session is outside
both baselines.

Abstain rules are the WP-11h precedence table and the novelty gate. A stale
or missing completed bar, a closed or unknown session, an extreme move, or a
short history publishes an explicit reason and no number. Missing volume or
price is not replaced with zero.

Inputs are in-memory records: a ThetaData free end-of-day stock bar, a stored
record whose value body carries that bar, or a `SessionBar`. The ranker does
not open a connection. Each bar's availability is recomputed with the ThetaData
free-plan rule. A caller stamp can only delay that time. Option bars are
refused and their strike and right are not copied. One refused record does not
discard the rest of that symbol's stock history.

The snapshot is frozen. Its id is the checksum of the ranked rows, the config
checksum, and the injected `as_of_utc`.

## Flow join

Flow is off in `data/defaults.json` (`flow_enabled`). While it is off, every
ticker's flow side is `no-view` with reason `FLOW_DISABLED`. The price
snapshot from `rank_daily_movers` is unchanged.

Every non-abstained joined row is `degraded` with reason `DELAYED_SOURCE`.
The price is a prior session's delayed end-of-day print, so the join is
never `active`.

`price_direction` is `up` or `down` only when the price trend is that state.
`unchanged`, `mixed`, and a missing trend are `flat`. U1 `bullish-tagged`
maps to flow `up` and `bearish-tagged` maps to flow `down`. Mixed,
unclassified, insufficient, disabled, not admitted, missing, and
malformed-heavy pages are `no-view` with a named reason. Votes are not
weighted by premium.

Agreement, from those two sides:

| Price | Flow | Agreement |
| --- | --- | --- |
| `up`/`up` or `down`/`down` | same | `confirmed` |
| directional | `no-view` | `price-only` |
| `flat` | directional | `flow-only` |
| `up`/`down` or `down`/`up` | opposite | `conflict` |
| `flat` | `no-view` | `none` |

`conflict` stays on the list. Flow does not remove a price-ranked ticker.
Rank order is the tier `confirmed`, then `price-only`, then `conflict` and
`flow-only` as one tier, then `none`. Inside a tier the order is absolute
move versus ATR, then relative volume, then ticker. A row the price side
abstains on keeps that abstention and is not given a rank.

An alert is left out when its vendor time is missing, unparseable, after
`as_of_utc`, outside the ranked session, or still inside the injected
availability delay. A mapping that holds a float or Decimal, or any other
unreadable value, still counts for the ticker named by its exact string
`ticker` when that ticker is QQQ or SPY. That row is malformed. Malformed
rows that outnumber bullish, bearish, and unclassified tags make the page
`FLOW_MALFORMED_HEAVY`. One valid bullish SPY alert beside two SPY alerts
with float or Decimal premiums is malformed-heavy, `no-view`, and
`price-only`. The unreadable value is hashed as tagged text so the
checksum stays stable. Tickers other than QQQ and SPY are ignored.
`include_outside_universe: true` is rejected so a flow alert cannot add a
row. `flow_enabled` and `include_outside_universe` are strict booleans:
`"true"` and `1` are rejected.

`flow_admitted` is a strict bool. `"true"` and `1` raise `RankingError`.
When flow is on and `flow_admitted` is true, each universe ticker is
checked with the offline Unusual Whales admission rules (enabled flag,
role, delivery mode, display right, and the timestamp contract) against
`governance_dir`. The caller delay must equal that contract delay. A delay
of zero is refused unless the contract permits zero. The checked-in
Unusual Whales row is `enabled: false` and has no timestamp contract, so
the repository `config/` does not admit flow: the join stays
`FLOW_NOT_ADMITTED`, `no-view`, and `price-only`, and the price ranking
remains `degraded`.

When flow is on and the injected Sentinel state is RED or UNKNOWN, the join
abstains under WP-11h `SENTINEL_RED_OR_UNKNOWN`. Amber keeps the agreement
and records `SENTINEL_AMBER`. Sentinel is not applied while flow is off.
`inputs_sha256` covers the flow config, the injected delay, the admission
flag, the sentinel state, and the alert payload, including the tagged form
of an unreadable alert.

## Advisory plans

`build_advisory_plans` reads the joined rows and may attach one unsized
plan. The output contract is `docs/signal-desk-ranking-contract.md`. A plan
exists only for a non-abstained `confirmed`, `price-only`, or `flow-only`
row while Sentinel is GREEN or AMBER. `conflict`, `none`, abstentions, and
RED or UNKNOWN publish `plan=None`. There is no forced pick count:
`no_trade` is true when every plan is absent.

The horizon is `intraday` unless agreement is `confirmed` and both the
5-session and 20-session structures match that direction. Contract
selection uses the option end-of-day bar from the ranked session, inside
the DTE window, at or above `min_option_volume`, whose absolute delta from
`ceres_quant` sits in `delta_band`. The option expiry clock must be after
`as_of_utc`. Premium and implied volatility come from the American lattice.
Delta comes from the European Greek function at that volatility. A bar that
is not yet available at `as_of_utc` is left out. One bar that fails the
free-plan clock is skipped. Spreads are refused. `size_state` is
`not-sized`. The stop sits strictly outside the ranked session's low/high
band. `target_session` is the ISO date of the next open session whose
registry RTH end is after `as_of_utc`, including holidays and early closes.
`session_lag_trading_days` counts those open sessions. A same-day SPXW
0DTE plan uses `0`. Friday to Monday is
`1`. Monday to Wednesday under the Tuesday 17:15 ET release is `2`. The
versioned cap is `max_target_session_lag_days` (default `1`, the next
session only). A lag of `2`, including a Tuesday 17:15 ET release, is
`PLAN_STALE_TARGET` unless the caller raises the cap. A calendar or registry failure is
`PLAN_CALENDAR_UNAVAILABLE`. An end that is not after `as_of_utc` is
`PLAN_EXPIRED`. `quant_values` is required on a plan. `no_trade` stays true
while every plan is absent. Every non-abstained row stays `degraded` with
`DELAYED_SOURCE`.

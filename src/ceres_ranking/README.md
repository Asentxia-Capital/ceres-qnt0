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
availability delay. Malformed rows that outnumber bullish, bearish, and
unclassified tags make the page `FLOW_MALFORMED_HEAVY`. Tickers other than
QQQ and SPY are ignored. `include_outside_universe: true` is rejected so a
flow alert cannot add a row.

When flow is on and the injected Sentinel state is RED or UNKNOWN, the join
abstains under WP-11h `SENTINEL_RED_OR_UNKNOWN`. Amber keeps the agreement
and records `SENTINEL_AMBER`. Sentinel is not applied while flow is off.
`inputs_sha256` covers the flow config, the injected delay, the sentinel
state, and the alert payload.

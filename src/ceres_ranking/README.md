# Daily movers

**PROPOSAL** — `ceres_ranking` ranks completed SPY and QQQ sessions. It does
not place, stage, or transmit anything, and it does not score flow.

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

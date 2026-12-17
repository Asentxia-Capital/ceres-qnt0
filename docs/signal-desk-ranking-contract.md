# Signal Desk ranking contract

`build_advisory_plans` in `ceres_ranking` publishes one desk page for QQQ
and SPY. It is advisory text. The ranking pipeline does not submit, stage,
or transmit anything. It does not size a position, and the owner enters
every trade by hand.

## Page

`AdvisorySnapshot` carries `inputs_sha256`, the price snapshot checksum, the
config checksum, `as_of_utc`, the correlation id, the sentinel state, and
`no_trade`. `no_trade` is true when every row has `plan=None`. That includes
a page whose rows are `PLAN_EXPIRED`, `PLAN_STALE_TARGET`,
`PLAN_CALENDAR_UNAVAILABLE`, or otherwise unplanned. `no_trade`
false cannot appear beside a page of absent plans: a published plan must
have `expires_at_utc` strictly after `as_of_utc`, and a solved contract must
have its expiry clock strictly after `as_of_utc`. The page does not force a
pick count.

The snapshot lists QQQ then SPY. Each row carries `rank` from the join.
A consumer that presents a desk list orders by `rank`. A non-abstained row
is `degraded` / `DEGRADED` with `DELAYED_SOURCE`. An abstained row stays
abstained and has no plan.

Timestamps on the page are nanoseconds since the Unix epoch, UTC. Decimal
fields are canonical decimal strings in JSON, not binary floats. Underlying
prices use the session print's units. Premium on `quant_values` is USD per
share: the option contract price per share. The standard equity option
multiplier is 100. This page does not apply that multiplier and does not
emit a contract count. `quant_values` is required on every plan.

`inputs_sha256` covers the joined flow inputs, every supplied option
end-of-day bar, the plan config, and the quant inputs (rate, lattice steps,
model names, and the no-dividend assumption). The canonical JSON is
identical under `PYTHONHASHSEED=0` and `PYTHONHASHSEED=7`.

## When a plan exists

A plan is attached only when all of these hold:

- Sentinel is GREEN or AMBER.
- The joined row is not abstained.
- Agreement is `confirmed`, `price-only`, or `flow-only`.
- `conflict` and `none` publish `PLAN_AGREEMENT_REFUSED`.
- RED, UNKNOWN, and `SENTINEL_RED_OR_UNKNOWN` publish `PLAN_SENTINEL`.
- `target_session` resolves, its RTH end is strictly after `as_of_utc`, and
  `session_lag_trading_days` is from 1 through `max_target_session_lag_days`
  (default `1`, the next open session only). A larger lag is
  `PLAN_STALE_TARGET`. An evening delayed end-of-day run whose target is
  two sessions ahead fails closed unless the caller raises the cap. An end
  that is not after `as_of_utc` is `PLAN_EXPIRED`. A calendar or registry
  lookup failure, including missing coverage, is `PLAN_CALENDAR_UNAVAILABLE`.

Direction is the price direction, except `flow-only`, which uses the flow
direction. Up selects a call. Down selects a put.

Horizon is `intraday` by default. It is `swing` only when agreement is
`confirmed` and both the 5-session and the 20-session high/low/close
structures match that direction. Anything shorter, mixed, or not confirmed
stays intraday. DTE is calendar days from `target_session` to the option
expiry. Intraday uses `intraday_dte` `[0, 1]`. Swing uses `swing_dte`
`[2, 7]`.

## Contract, levels, and clocks

`target_session` is an ISO date (`YYYY-MM-DD`): the next registry session
strictly after the ranked session whose RTH end is strictly after
`as_of_utc`. `session_lag_trading_days` counts the open registry sessions
after the ranked session through `target_session`, inclusive. Friday to
Monday is `1`. Monday to Wednesday, when the Tuesday 17:15 ET free-plan
release is already past Tuesday's close, is `2`. The default cap is `1`,
so that Monday release fails closed with `PLAN_STALE_TARGET` unless the
caller sets `max_target_session_lag_days` to at least `2`. The builder
copies that cap onto `AdvisoryPlan`, which rejects a lag outside
`1 <= session_lag_trading_days <= max_target_session_lag_days`.
`expires_at_utc` is that session's verified RTH end, and its
`America/New_York` civil date must equal `target_session`. A holiday is
skipped. An early close uses that day's shorter end. No clock hour is
hardcoded.

For both horizons, `expires_at_utc` is the end of `target_session`. A swing
plan may name a contract with two to seven calendar days of life, but the
idea expires at that session end. It is not a multi-day hold expiry.

The candidate set is the option end-of-day bar from the ranked session
itself (`session_date` equals the ranked session) for each root, right,
expiry, and strike. An older session is not priced against the newer spot.
Effective availability is `max(rule, caller_available_utc)`: the later of
the ThetaData free-plan clock and the caller stamp. An earlier caller stamp
cannot admit a bar before that rule. A later caller stamp holds the bar
back until that later time. The option expiry clock must be strictly after
both the ranked session's valuation time and `as_of_utc`. Volume must be at
least `min_option_volume`. One bar that fails the clock is skipped. The
rest of the page still publishes.

Premium and implied volatility are the American Cox-Ross-Rubinstein results
from `ceres_quant` (`crr_price`, `solve_iv_american`), with no dividend and
the caller-supplied rate. Delta is the Black-76 European delta from
`greeks_european` at that implied volatility. The lattice call returns a
price and not a Greek, so the desk does not invent a lattice delta. If the
solve fails, that contract is skipped. If none remain inside `delta_band`
`[0.30, 0.60]`, the row is `PLAN_NO_CONTRACT` or `PLAN_QUANT_FAILED` and
`plan` is `None`. `quant_values` is required on every `AdvisoryPlan` and
is absent only when `plan` itself is `None`. Tie-break is absolute delta closest
to the band midpoint, then highest volume, then nearest expiry, then strike
ascending.

The entry band is the ranked session low and high. For a call, the stop is
`entry low - 0.5 * ATR-14`, strictly below the band, and the targets are
`entry high + 1.0 * ATR-14` and `entry high + 2.0 * ATR-14`, strictly above
the band and strictly increasing. For a put, the stop is
`entry high + 0.5 * ATR-14`, strictly above the band, and the targets are
`entry low - 1.0 * ATR-14` and `entry low - 2.0 * ATR-14`, strictly below
the band and strictly decreasing. ATR includes the ranked session's true
range. `premium_stop_pct` defaults to `0.50`. That is 50 percent of the
entry premium, a fraction in `(0, 1]`, not an underlying price and not a
premium the page has priced.

## Honest limits

- The universe is QQQ and SPY only.
- Prices are prior-session delayed end-of-day prints, so the row is
  `degraded` with `DELAYED_SOURCE`.
- Signal Desk runs its own checks before anyone acts on a row: a live
  quote-hygiene check, a 0DTE time stop, and catalyst, ex-dividend, and
  assignment checks. This page does not perform those checks.
- Liquidity is end-of-day volume only. The bars do not carry a bid or ask.
- `size_state` is `not-sized`. The page has no contract count.
- `allow_spreads` defaults to false. Setting it true raises
  `RankingError("spreads-refused")`. Long calls and long puts only.
- `allow_spreads` is a strict boolean. `"true"` and `1` fail validation.
- Quant values are present only when `ceres_quant` solved them, and each
  value names its model (`crr-american` or `black76-european`) and
  `formula_version` `quant:1`.
- Actionability is `suggestion-owner-manual`.

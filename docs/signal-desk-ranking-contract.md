# Signal Desk ranking contract

**PROPOSAL** — `build_advisory_plans` in `ceres_ranking` publishes one desk
page for QQQ and SPY. It is advisory text. It does not size a position and
it does not submit, stage, or transmit anything. The owner enters every
trade by hand.

## Page

`AdvisorySnapshot` carries `inputs_sha256`, the price snapshot checksum, the
config checksum, `as_of_utc`, the correlation id, the sentinel state, and
`no_trade`. `no_trade` is true when every row has `plan=None`. The page does
not force a pick count. Rows stay in ticker order, QQQ then SPY. A
non-abstained row is `degraded` / `DEGRADED` with `DELAYED_SOURCE`. An
abstained row stays abstained and has no plan.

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

Direction is the price direction, except `flow-only`, which uses the flow
direction. Up selects a call. Down selects a put.

Horizon is `intraday` by default. It is `swing` only when agreement is
`confirmed` and both the 5-session and the 20-session high/low/close
structures match that direction. Anything shorter, mixed, or not confirmed
stays intraday. DTE is calendar days from the next registry session date to
the option expiry. Intraday uses `intraday_dte` `[0, 1]`. Swing uses
`swing_dte` `[2, 7]`.

## Contract, levels, and clocks

The candidate set is the latest available option end-of-day bar for each
root, right, expiry, and strike. Effective availability is
`max(rule, caller_available_utc)`: the later of the ThetaData free-plan
clock and the caller stamp. An earlier caller stamp cannot admit a bar
before that rule. A later caller stamp holds the bar back until that later
time. A bar from a session after the ranked session is left out. Volume
must be at least `min_option_volume`.

Premium and implied volatility are the American Cox-Ross-Rubinstein results
from `ceres_quant` (`crr_price`, `solve_iv_american`), with no dividend and
the caller-supplied rate. Delta is the Black-76 European delta from
`greeks_european` at that implied volatility. The lattice call returns a
price and not a Greek, so the desk does not invent a lattice delta. If the
solve fails, that contract is skipped. If none remain inside `delta_band`
`[0.30, 0.60]`, the row is `PLAN_NO_CONTRACT` or `PLAN_QUANT_FAILED` and
`quant_values` is omitted with the plan. Tie-break is absolute delta closest
to the band midpoint, then highest volume, then nearest expiry, then strike
ascending.

The entry band is the ranked session low and high. The stop is `0.5` ATR-14
against the direction. The target ladder is `1.0` and `2.0` ATR in the
direction. ATR includes the ranked session's true range. `premium_stop_pct`
defaults to `0.50` and is copied onto the plan. It is not a priced premium.

`expires_at_utc` is the verified RTH end of the next session after the
ranked session, from `ceres_registry`. A holiday is skipped. An early close
uses that day's shorter end. No clock hour is hardcoded.

## Honest limits

- The universe is QQQ and SPY only.
- Prices are prior-session delayed end-of-day prints, so the row is
  `degraded` with `DELAYED_SOURCE`.
- Liquidity is end-of-day volume only. The bars do not carry a bid or ask.
- `size_state` is `not-sized`. The page has no contract count.
- `allow_spreads` defaults to false. Setting it true raises
  `RankingError("spreads-refused")`. Long calls and long puts only.
- `allow_spreads` is a strict boolean. `"true"` and `1` fail validation.
- Quant values are present only when `ceres_quant` solved them, and each
  value names its model (`crr-american` or `black76-european`) and
  `formula_version` `quant:1`.
- Actionability is `suggestion-owner-manual`.

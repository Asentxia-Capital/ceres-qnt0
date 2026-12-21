# Local read-only cockpit bridge

**PROPOSAL** — `ceres_bridge` serves a loopback read API for one process.
Startup calls `ceres_contracts.authority.assert_authority_boundary` on the
process environment. Bind hosts other than `127.0.0.1`, `localhost`, and
`::1` are refused. The same allowlist is applied to the ASGI server address
and to the `Host` and `Origin` headers before a route runs.

**PROPOSAL** — Routes are `GET /v1/health`, `GET /v1/spx/state`,
`GET /v1/spxw/ladder`, `GET /v1/spxw/plan`, and `WS /v1/stream`. There is
no write route. SPX frames copy swings, opening range, prior-session OHLC,
breakout codes, flow, novelty, and `MarketState` from the feature packages.
SPXW prices, implied volatility, and greeks come from `ceres_quant`.
Sentinel is its own state: a non-green value stays in force when a later
payload is stored, and every plan, ladder, state, and stream read checks it.
Quote time is compared with `datetime.now(UTC)` on each read. A same-day
SPXW plan uses session lag 0 and the registry last-trade clock. Plans stay
unsized.

**PROPOSAL** — The bridge does not open a ThetaData client and does not
read vendor IV or greeks. Callers publish completed inputs into
`BridgeStore`.

## Provider data authorization

At startup, pass the trusted `EntitlementRegistry` and approved in-memory
`PurposePolicyExtension` to `BridgeStore`. Publishers supply an immutable tuple
of `SourceInput(source, instrument)` entries covering every contributor,
including upstream inputs to precomputed frames. The bridge trusts its
in-process publisher to report complete and accurate lineage. A store without
configured rights or a publication without lineage refuses provider data.

Frame reads and stream delivery require derived-use and display rights.
Ladder and plan builds also require local-compute rights for the inputs, as
does composing a frame inside the store. Every contributor must be eligible
for live use. This includes any reference inputs supplied to these live views.
The bridge checks rights at the server's current time. Apply policy changes
by creating the store with the new snapshot and restarting the serving process.

### Verified SPXW plan inputs

The trusted in-process publisher stages `PlanEvidence` with
`BridgeStore.set_plan_evidence`. Pass original committed records from the
storage reader and the admitted observations derived from those records.
The records use the same order as `PlanEvidence.observations()`: call, put,
SPX spot, USD rate, then the ordered SPX bars. The bridge checks identity,
revision, clocks, entitlement policy and value-body digest at read time.
A legacy `set_plan` submission produces a provenance refusal.

The plan uses same-source, same-strike 0DTE option mids to infer the forward
by put-call parity. The quote pair and spot must be fresh and within one
second of each other. The rate must be an annualized continuous ACT/365F
decimal marked `annual-continuous-act-365f`, at most seven days old.
Levels and Wilder ATR(14) use consecutive completed five-minute SPX bars
from the verified regular-session open. The first ATR needs 15 bars.
Provider rights are checked for every input, including the historical rate.
The publisher must supply the current admitted revisions from trusted
storage. The bridge exposes no write route for this snapshot.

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

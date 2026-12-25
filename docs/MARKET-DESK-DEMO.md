# Market Desk demo

The Market Desk uses Vela's built-in symbol search, timeframe menu and drawing
toolbar. The demo is advisory-only and uses deterministic synthetic candles.
The displayed time describes the fixture, so the demo can be exercised on any day.

| Symbol | Product | Demo intervals |
| --- | --- | --- |
| AAPL | Stock | 1m, 5m, 15m, 1h, 1D |
| SPY | ETF | 1m, 5m, 15m, 1h, 1D |
| SPX | Cash index | 5m |

The demo uses the regular trading session. Its fixtures include the New York
daylight saving transition, a holiday and a 13:00 ET early close. It includes
a forming candle at a fixed simulated as-of time. Volume and extended sessions
are unavailable in this fixture.

## Open locally

1. From the cockpit checkout, install the locked dependencies with `npm ci`
   and run `npm run dev` on the default loopback origin.
2. From the backend checkout, start the demo in a separate terminal.

   ```text
   uv run --locked python -B scripts/demo_market_desk.py
   ```

3. Open the one-time link printed in that terminal. A new demo launch supplies
   a new link if the previous one was consumed or expired.

The demo uses the default backend port 8765. For a separate instance, set
`--port` on the demo and point the frontend's `VITE_CERES_BRIDGE_URL` to the same
loopback port before starting Vite. If Vite uses a different port, pass its
exact origin as `--allowed-origin`.

## Data boundary

The catalog and candle endpoints are enabled only on the explicit demo runner
and require loopback session authentication. They serve synthetic data from
memory under the same-origin Vite proxy. The browser sends no provider
requests. Market candles are withheld on disconnect or loss of authentication.
The Vela chart and its drawing preferences do not persist browser storage.

Live stock or ETF support requires a separately approved feed, symbol rights and
interval contracts. The existing [private SPX preview](SPX-NO-STORAGE-PREVIEW.md)
keeps its own authorization and source checks. Live activation remains gated.

# Private SPX preview

The private preview shows Moomoo cash-index candles and the sampled SPX price
in the existing Vela cockpit. It lives at `/spx-preview` and uses the existing
one-time loopback sign-in. The visible quote age compares the provider-reported update timestamp with
the local clock.

## Guardrails

- The preview keeps licensed candles and quotes in memory, with no price or
  credential persistence by CERES. Its browser requests and responses disable
  caching. The shared SDK request limiter still keeps request timing metadata
  and a lock on disk. The pinned SDK can create its log directory, with file
  logging suppressed before import. Normal OS and browser memory management
  remain outside the application boundary.
- The preview displays provider OHLC and the sampled index level. Analytical
  outputs and saved replay use the separate governed path. There is no
  synthetic fallback on a failed preview and no chart publication into the
  canonical bridge. Canonical Sentinel and Final Verifier keep their existing
  authority and this preview cannot set either to an approved state.
- Only native Windows desktop TCP `127.0.0.1:11111`, pinned SDK 10.12.7208,
  and the cash index `US..SPX` are supported. The private terminal supplies the
  key in memory. CERES uses no trading APIs for the preview.
- Startup needs a cash session, completed history that agrees with the live
  cache, and two acceptable advancing quote samples at least 12 seconds
  apart. On fresh opens the startup check needs a completed candle to compare.
  Stale quotes, changed approval, session rollover, SDK errors, and shutdown
  withhold prices. Terminal invalidation requires a new private launch.

## Before activation

Run the configuration check from the native Windows backend checkout. The
current draft is expected to refuse at `spx-sdk-permission-binding-unverified`.
The check opens no provider session and never prompts for an App Key.

```powershell
uv run --locked python -B -m ceres_feed_moomoo.preview_runner --check-only --config-root config/spx-runtime-candidate
```

After the owner's separate activation approval, point the same runner at a
reviewed preview-only bundle. The bundle uses the existing file formats and
needs an effective desktop SPX permission binding, a normalized display grant,
reviewed live/history timestamp semantics and a reviewed sampling profile.
The entitlement denies storage, retention, redistribution and raw payload
export. Both preview timestamp contracts stay ineligible for strict replay.
Pass the reviewed bundle's separate path and replace `--check-only` with
`--preview-live-opt-in`. Start the usual Vite frontend locally first. The runner
will prompt in your own terminal and print a private link using that origin.
Opt-in still rechecks the reviewed scope before prompting or connecting.

The candidate files and canonical configuration remain gated. Browser and
backend verification use synthetic inputs, marked accordingly.

# Offline macro and regime inputs

These features accept public calendar facts or data that CERES has already admitted. They add no market connection, rights grant, canonical store write, or order capability. The current live gates remain in force.

## Owner Desk projection

Open **Regime & calendar** below the setup card in normal or Focus Mode. The public calendar is a versioned copy of the observed Fed/BLS snapshot. It shows upcoming releases and today's events in New York time. A day outside coverage has an unknown event status. The display does not configure a stand-down policy or grant strategy eligibility.

The opening gap is an optional, expiring value on the matched committed cash-SPX 5m view. Volatility is a separate optional v2 projection from already admitted index-level records. The bridge checks the committed source window for newer evidence, verifies local-compute and display grants, and includes the volatility evidence cutoff, digest, and sources. A stale or refused volatility read leaves the authorized SPX view available.

The gated SPX publisher accepts pre-admitted volatility inputs. The live provider adapter does not yet supply those inputs. Keep the ratio cells unavailable until the provider records, rights, clocks, and synchronized delivery can be verified.

## Macro stand-down

`config/macro-calendar-2027.json` is a checked-in snapshot of 2027 U.S. CPI, Employment Situation, and scheduled FOMC policy release dates. It contains 12 CPI releases, 12 jobs releases, and seven Fed decision days. The October 26–27 meeting is strategy-only in the revised Fed schedule. The decision-day time follows the Fed's published regular 14:00 ET convention. BLS times come from the official calendars. The snapshot's observation time reflects the current verification, including for historical replay.

[BLS CPI](https://www.bls.gov/schedule/news_release/cpi.htm) · [BLS Employment Situation](https://www.bls.gov/schedule/news_release/empsit.htm) · [Fed revised schedule](https://www.federalreserve.gov/newsevents/pressreleases/monetary20261112a.htm) · [Fed release-time convention](https://www.federalreserve.gov/newsevents/pressreleases/monetary20250905a.htm)

Load the snapshot explicitly with `load_macro_schedule` and call `evaluate_macro_stand_down` with an as-of UTC clock and a policy specifying the before/after windows and maximum schedule age. Preserve each subsequent complete revision with its actual observation time and stable event IDs. A cancellation appears as a removed ID in a later revision. Earlier evaluations still use the original schedule. A stale, missing, ambiguous, or out-of-coverage result has an unknown stand-down state. An available schedule can report either an active window or none. The repository does not automatically ingest schedule revisions or route trading decisions.

## VIX inputs

`VolatilityNode` and `evaluate_volatility` now expose `vol.vix1d_vix_ratio` and `vol.vix9d_vix_ratio`. The raw ratios use positive synchronized index-level observations through the existing capability, watermark, freshness, session, and Sentinel checks. The normalized VIX9D/VIX series remains a distinct feature. Calculations are independent of GEX. Current live volatility entitlements and session coverage are pending. The 252-session IVP baseline remains separate.

## Cash-SPX opening gap

`price.spx_opening_gap_pct` is computed by the existing price-structure evaluator and DAG from the prior scheduled cash-RTH closing bar and current cash-RTH opening bar. It requires the staged `us-cash-equities` calendar and matching boundary revision. It uses `100 × (open / prior close − 1)`. It withholds the gap before the first committed opening bar is available, when the previous closing boundary is missing, when the admitted stream is stale, and at cash close. On a five-minute stream the first available result may follow 09:35 ET. Earlier availability requires a separately admitted cash-open observation with its verified availability timestamp.

## Monday OPRA comparison

The local Moomoo probe records top-of-book coverage and quote clocks. It can assess the ±150-point band and protective wings independently of this comparison. It discards prices after observing the books.

- The connected Massive options quote endpoint returned `NOT_ENTITLED`. The connected Alpaca endpoint returned HTTP 403 for explicit OPRA. Current CERES settings list ThetaData as free historical EOD and Databento as disabled. No independent live OPRA subscription is verified.
- ThetaData Options Standard documents a live OPRA quote stream for SPXW contracts through the local Theta Terminal. Massive's individual Options Advanced documents real-time quotes. Databento documents the consolidated OPRA book in its OPRA.PILLAR dataset. Verify the chosen account and applicable use rights before opening the reference stream. [ThetaData quote stream](https://www.thetadata.net/docs/Streaming/US-Options/Quote-Stream.html) · [Massive quotes](https://massive.com/docs/rest/options/trades-quotes/quotes) · [Databento OPRA](https://databento.com/docs/datasets/opra-pillar)
- With an authorized reference, sample the same PM SPXW expiry, right and strike at the same time on both connections. Include selected shorts and their wings. Use per-side vendor clocks and actual receipt clocks, and choose documented freshness and skew bounds. If only a SIP timestamp is supplied, treat it as the reference clock for the consolidated book observation. Record missing, stale, or asynchronous samples explicitly.
- Pass the two simultaneous in-memory books to `compare_spxw_quotes`. It joins normalized symbols and returns match, mismatch, or unverified with price/size match flags. Discard both quote objects after the comparison. A match corroborates the sampled quotes within declared bounds. It cannot certify the whole feed. The scheduled Windows task remains the Moomoo-only probe until an independently authorized source can be captured alongside it.

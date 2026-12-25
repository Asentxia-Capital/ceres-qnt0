# SPX runtime configuration for review

This isolated bundle targets the Moomoo desktop SDK's cash index `US..SPX`.
It is a configuration draft with no live rights or approved PurposeGrants.
The draft date fields do not establish any provider entitlement validity period.

## Offline check from the backend checkout

```powershell
$spxConfig = 'config/spx-runtime-candidate'
$spxCheckRoot = Join-Path $env:TEMP ('ceres-spx-check-' + [guid]::NewGuid())
& .\.venv\Scripts\python.exe -B scripts/run_spx_stream.py --check-only `
  --config-root $spxConfig `
  --purpose-policy "$spxConfig/purposes.yaml" `
  --runtime-review "$spxConfig/runtime-review.yaml" `
  --registry-root "$spxConfig/registry" `
  --storage-root $spxCheckRoot
```

Expected exit code is 2 with `spx-sdk-permission-binding-unverified`.
The check asks for no key and opens no provider session, storage or server.

## Evidence to record before approval

- Record the delivery classification for `US..SPX` on this desktop SDK connection,
  with a non-secret entitlement reference and its validity period. The
  December 24 observation showed advancing quotes and an SDK/HTTP completed
  bar match. It supplied no explicit real-time entitlement or delay flag.
- Record the exact local display, compute, derived-use and normalized retention
  scopes in the entitlement and PurposeGrants. Include the approved retention
  duration and validity dates. The runtime also requires evidence that desktop
  history and live bar schemas are consistent.
- Review both timestamp contracts. The proposed five-minute event clock is the
  Eastern bar end and the quote event clock is the Eastern SDK update time.
  Both convert using `America/New_York`. The proposed publication-clock
  surrogate is local receipt because no upstream publication clock was observed.
  Availability is recorded separately when the observation can be used.
  Keep both contracts out of strict replay until reviewed.
- Review the pinned desktop and SDK sampling scope and record evidence and
  validity for `sampled-snapshot`, the `adapter` watermark and `bar-end`
  cache labels. The runtime still requires startup reconciliation,
  committed provenance, Sentinel and Final Verifier.

## Cash session

The candidate registry maps only the cash index. It uses the NYSE core window
of 09:30–16:00 Eastern on regular days, plus documented holidays and 13:00
early closes from December 21, 2026 through December 31, 2027. Outside that
range the registry refuses session lookup. The existing options registry is
separate. Currency and contract metadata remain unverified and are unused by
the cash session resolver.

Sources include the [Moomoo snapshot fields](https://openapi.moomoo.com/moomoo-api-doc/en/quote/get-market-snapshot.html),
[Moomoo historical candle schema](https://openapi.moomoo.com/moomoo-api-doc/en/quote/request-history-kline.html),
and [NYSE hours and holidays](https://www.nyse.com/trade/hours-calendars).

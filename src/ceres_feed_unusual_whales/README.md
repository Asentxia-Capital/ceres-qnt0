# Unusual Whales flow evidence

**PROPOSAL** — This package is outside the scanned core. It is not registered
in the wheel list. Import it with `PYTHONPATH=src` until a later change adds
`src/ceres_feed_unusual_whales` to the hatch packages list. That edit is not
part of this slice.

**VERIFIED (implementation)** — The committed registry row stays disabled
(`enabled: false`, role `planned`, ingestion `not-wired`). Storage, display,
retention, redistribution, and provider-payload rights stay denied. Delivery
mode and live/history schema consistency stay `unknown`, and there is no
timestamp contract. The package flag `enabled: false` makes `read_alerts`
return `source-disabled`. A disabled registry row returns `source-not-enabled`.
Both happen before a credential is read and before a socket is opened. Tests
use the synthetic fixture in `data/fixtures/` only.

## What the read would call

**VERIFIED (with source link)** — One read-only route, and only after the owner
enables the source:

`GET https://api.unusualwhales.com/api/option-trades/flow-alerts`

The published operation is
`PublicApi.OptionTradeController.flow_alerts`. Its `limit` is min 1, default
100, max 200. `newer_than` and `older_than` accept Unix seconds, Unix
milliseconds, or an ISO date. This client sends milliseconds and does not send
opening, size-versus-interest, or volume-versus-interest filters.

Sources, accessed Dec 16, 2026:

- [API pricing](https://unusualwhales.com/public-api)
- [API conventions](https://api.unusualwhales.com/docs/conventions), page last
  modified December 4, 2026
- [OpenAPI document](https://api.unusualwhales.com/api/openapi)
- [Flow alerts operation](https://api.unusualwhales.com/docs#/operations/PublicApi.OptionTradeController.flow_alerts)

**VERIFIED** — API Basic is listed at $150/month, with two years of history, no
daily request cap, and 3 REST requests in flight. A request past that in-flight
limit returns HTTP 429 `concurrent_limit_exceeded`. WebSocket streaming is
Advanced. The full-tape route is Advanced. This package calls neither, and it
does not call greek or exposure routes.

## Direction score

**PROPOSAL** — `flow-direction:1` gives each accepted alert one vote:

| Right | Larger reported side premium | Sign | Label |
| --- | --- | --- | --- |
| call | ask | +1 | call-ask |
| call | bid | -1 | call-bid |
| put | ask | -1 | put-ask |
| put | bid | +1 | put-bid |
| either | equal premiums, or a multi-leg alert | 0 | unclassified |

Definition: the vote is the vendor's ask-side versus bid-side premium on one
flow alert, combined with call versus put. Inputs: ticker, right, both side
premiums, vendor `created_at`, multi-leg flag, option chain, and optional id.
`as_of_utc` and the availability delay are injected. The read path injects
that delay only after a timestamp contract maps `available_time_utc` to
`created_at` and states `availability_delay_seconds`. An alert votes only when
`created_at` plus that delay is at or before `as_of_utc`. A different ticker
does not vote. `created_at` must be UTC with a Z suffix. A time before the
epoch, or past the nanosecond range, is malformed and does not vote. The
published flow-alert example quotes side premiums as strings, and the property
schema is an untyped `ToBeDone` ref, so a JSON number is malformed. Warm-up:
none. Missing or unreadable fields increment `malformed_count` and cast no
vote. An empty page is `insufficient`. Cadence: one page per call; this package
does not loop. Version: `flow-direction:1`. Tests:
`tests/test_u1_unusual_whales.py`. Owner: the repository owner. Rationale:
plan sections 5.5 and 5.8 treat flow as evidence, not a veto, and forbid
open-versus-close inference from volume versus open interest and dealer-intent
inference from trade side. Limitations: the tag is not a probability, not a
weight by premium size, not positioning, and not an open or close label. It is
not a canonical feature record. SPX coverage on this route is unverified.

`veto`, `evidence_only`, `open_close`, and `dealer_intent` are fixed. Volume,
open interest, `volume_oi_ratio`, `all_opening_trades`, price, underlying
price, and greek fields are ignored.

## Local fixture

```text
PYTHONPATH=src uv run python -m ceres_feed_unusual_whales --fixture src/ceres_feed_unusual_whales/data/fixtures/flow_alerts.json --as-of-utc 1768489201000000000
```

`--read` loads `config/` and the package defaults. On this commit it exits 2
with `source-disabled` and does not open a socket. The local fixture injects
an availability delay of 0 so the sign table can be checked. That injection is
not a timestamp contract. The credential name is `UNUSUAL_WHALES_API_KEY`, in
the environment or in `~/.ceres/unusual-whales.env`. It is never printed.

## What the owner would need to approve

1. Set the `unusual-whales` registry row to an active role, `enabled: true`,
   and `ingestion: owner-api`, with feeds whose freshness and delay match a new
   timestamp contract. Today the role is `planned` and the row is disabled.
2. State timestamp semantics. `created_at` is not approved as a canonical event
   time. Conventions say execution time, report time, and availability time can
   differ. Strict replay stays off until that contract exists.
3. State storage, display, and provider-payload rights. All are denied.
   Unusual Whales says personal or internal retention is allowed and
   redistribution is not. Redistribution of raw data stays denied either way.
4. Set the package `enabled` flag, confirm the ticker allowlist, and set
   `history_max_window_ns` before any bounded lookback is sent. "Two years"
   has no vendor nanosecond cutoff. SPX on the flow-alert route is still
   **TODO: verify**.
5. Provide a working credential locally under `UNUSUAL_WHALES_API_KEY`. The
   owner's connection was returning HTTP 401 on Dec 16, 2026. Do not paste the
   value into chat.
6. Keep at most 3 REST requests in flight across every token on the account.
   Every reader in this process shares one gate of 3. A lock that also covers
   other processes is still an owner follow-up.
7. Leave WebSocket, full-tape, and greek or exposure routes unused.
8. Adding this package to the hatch wheel list is a separate decision. This
   slice does not edit `pyproject.toml`.
9. A feed-specific network scan, like the one used by the moomoo package, is
   a separate decision. This slice does not edit `tests/test_p1_auth.py`.

## TODO: verify

- Flow-alert coverage for SPX, and any SPXW contract-quote route.
- Whether the list payload includes `id`. The published example omits it.
  When `id` is absent the client derives one.
- The undated 40,000-request/day changelog claim. Current conventions say API
  Basic has no daily cap, and this config cannot store a daily cap.
- A cross-process in-flight lock. This process shares one gate of 3.
- Non-Z vendor timestamps. They are refused.
- Registering the package in the wheel list.

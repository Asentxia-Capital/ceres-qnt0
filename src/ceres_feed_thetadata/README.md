# ThetaData FREE end-of-day loader

**Owner-approved (Dec 16, 2026)** — This package reads end-of-day reports from
the owner's local Theta Terminal v3. It does not open a connection on import.
Tests inject a transport and do not use the network. Only this package builds
the loopback request. No model client connects to Theta Terminal.

**VERIFIED (official v3 docs, fetched Dec 16, 2026)** — FREE stock and option
history is the end-of-day report. The terminal samples are:

- `GET http://127.0.0.1:25503/v3/option/history/eod` ([option EOD](https://www.thetadata.net/docs/operations/option_history_eod.html))
- `GET http://127.0.0.1:25503/v3/stock/history/eod` ([stock EOD](https://www.thetadata.net/docs/operations/stock_history_eod.html))

[Subscriptions](https://www.thetadata.net/docs/Articles/Getting-Started/Subscriptions.html)
marks Quote, OHLC, trade, open interest, greeks, and implied volatility as not
included for FREE. The index table says FREE access is "NO ACCESS". Those
paths are refused. The loader asks for `format=json` and drops NBBO quote
fields (`bid`, `ask`, sizes, exchanges, and conditions). Raw response bytes
are not retained.

**VERIFIED (implementation)** — `available_time_utc` is the later of the next
America/New_York RTH open from the registry calendar and the versioned
`report_publication_local` on the timestamp contract plus the declared delay.
The publication clock is the documented end-of-day generation time. It is not
a constant in this package. The session close and the next open come from
verified registry windows, including holidays and early closes. An unresolved
window or a date outside calendar coverage fails closed. Availability is
never earlier than receipt. Event and provider times are the session date. `as_of_utc`
is injected and selects the registry revision.

**Owner-approved (Dec 16, 2026)** — At most four requests are in flight in the
process. Every loader shares that gate. The subscriptions page does not
publish a FREE concurrency integer: the prose says
20 requests per minute and the FREE table cell says 30 requests per minute,
while STANDARD lists 4 concurrent requests. The cap of 4 is the owner ceiling
for this loader.

History starts at the capability row's `history_start` (`2023-06-01`). The
same subscriptions page also says "1 year of free historical EOD" in prose.
That conflict is unresolved. Paid endpoints stay refused.
`require_registered_source("thetadata", ...)` runs before a request.

## Purge when the agreement ends

**VERIFIED (license text)** — The [subscriber agreement](https://www.thetadata.net/subscriber-agreement)
section 8(c) and 8(e) say that when the agreement expires or ends, the license
ends, use must stop, and every copy of the data, including derived works, must
be deleted, destroyed, or returned. Expungement is required within 30 days,
and the data cannot be redistributed before or after that end. The
[terms](https://www.thetadata.net/terms-and-conditions) section 12.2 says to
remove the service from the technical environment, destroy hard copies, and
certify that removal in writing within 30 days.

This loader does not write a store. Raw OPRA quotes are not kept in the
normalized bar. If the owner has copied a terminal response or a derived file
outside the process, those copies are still in scope of the license.

1. Stop every process that is running this loader.
2. Delete any local copy of a Theta Terminal response, normalized bar export,
   or file derived from that data, including backups the owner made.
3. Do not send those copies, or the NBBO fields the loader drops, to another
   person, service, or repository.
4. Within 30 days of the agreement ending, certify the deletion in writing to
   Theta Data, as the agreement requires.

Storage and display rights in `config/entitlements.yaml` stay unknown and are
fail closed. This package has no write path.

## Open item

**TODO: verify** — `pyproject.toml` is unchanged, so the package is not in the
hatch package list. Tests import it by adding `src` to `sys.path`. A locked
`uv run python -m ceres_feed_thetadata` entry point needs a package-list edit
that this change does not make.

**TODO: verify** — Owner-run acceptance against a logged-in local Theta
Terminal, the 20-versus-30 request prose, the "1 year" prose versus the
2023-06-01 table date, and the index endpoint marks.

# Local moomoo snapshot diagnostics

**Owner-confirmed (Dec 15, 2026)** — L1 is scoped to connectivity and freshness
diagnostics. Use local OpenD, quotes and snapshots only. Canonical events and
price output remain suppressed. No live process is enabled by installation.

**VERIFIED (implementation)** — `MoomooFeed` checks source registration,
effective dates, live feed declarations, and the snapshot capability before each
request. It checks the registry calendar for the current SPXW PM expiration and
refuses closed, expired, uncovered, or unresolved sessions. The ladder contains
both rights for each configured strike; center rounding is half up.

**VERIFIED (implementation)** — A supplied center needs one snapshot call for
the complete ladder plus index checks. Without a center, one initial SPX snapshot
provides an ephemeral anchor, then one request fetches the complete ladder.
Vendor Greeks and IV are ignored. No market values are returned or retained.

**VERIFIED (implementation)** — Diagnostics contain local receipt/availability,
counts, local reason codes, correlation and code version, and the existing
Sentinel gate. Vendor update times support epoch milliseconds and the documented
US Eastern datetime representation, including explicit offset forms. Ambiguous,
nonexistent, future, and unsupported times are refused. Recency counts describe
only the vendor update field; they do not establish exchange or per-side times.
`market_event`, event/provider times, and bid/ask times stay null. Replay
eligibility is false. The Sentinel receives no invented canonical observations,
so `quotes-missing` suppresses analysis even when a snapshot is recent.

**VERIFIED (implementation)** — Unknown/expired rights remain fail closed through
the existing entitlement checks. Granting rights alone does not unlock canonical
admission. Neither prices nor raw error bodies appear in the diagnostic result.
The pinned SDK's `FTFileLog` and `FTConsoleLog` loggers are disabled before SDK
import/connection, including their background output. This affects those SDK
loggers for the process lifetime, not other application loggers. The SDK may
create an empty log file on import; CERES does not write provider payloads there.

**VERIFIED (implementation)** — The shared budget keeps only request timestamps
in `~/.ceres/moomoo-snapshot-budget.json`, with a neighboring OS lock file.
Reservations are atomic, persist across CLI exits, and permit no more than
60 CERES snapshot attempts per 30 seconds. The next reservation must be strictly
more than 30 seconds after the oldest slot. Busy locks, corrupt metadata, write
failure, and inconsistent clocks refuse the request. This budget coordinates
CERES processes under the same OS user/profile; other OpenD clients and other
OS users must coordinate their own use of the provider's shared allowance.

**PROPOSAL** — Package-local `data/defaults.json` supplies the operating
configuration: five strikes on each side, strike increment 5, a five-second
vendor-recency window, and five-second connection wait. These are operating
settings, not measured performance or trading thresholds. Validated configuration
may be supplied with `--config`. The 400-code and 60-request upper bounds cannot
be raised by configuration. The SDK is pinned to `moomoo-api==10.12.7208`.

**VERIFIED (pinned SDK source)** — Async context creation avoids its unbounded
synchronous reconnect constructor. The configured connection wait bounds the
pre-request reconnect loop; its synchronous response event has a 20-second
fallback timeout. CERES adds no retry loop or subscription. The SDK close path
signals its executor and connection rather than joining indefinitely. These are
source-level and synthetic checks, not a measured live latency guarantee.

## Owner-run check

**PROPOSAL** — From the clean, audited repository checkout, with the owner's
already logged-in local OpenD, or the moomoo desktop app's built-in API, running
during an eligible RTH session:

```powershell
uv sync --locked
uv run python -m ceres_feed_moomoo --dry-run --code-version (git rev-parse HEAD)
```

**PROPOSAL** — Desktop-app API with an App Key. Keep the key in a local file
outside the repository, never in chat, logs, or commits. Either save it as
`%USERPROFILE%\.ceres\moomoo-app-key`, or pass the file explicitly,
for example the owner's env-style file that contains a `MOOMOO_APP_KEY=` line:

```powershell
uv run python -m ceres_feed_moomoo --dry-run --code-version (git rev-parse HEAD) --app-key-file "$env:USERPROFILE\.ceres\New Text Document.txt"
```

The file may be the bare key on one line, or env style: the value of
`MOOMOO_APP_KEY=` is used and `#` comment and blank lines are
ignored. The key must be 32 letters or digits. CERES passes it to
`SysConfig.set_token` before opening the quote context, clears it on close,
and never prints or stores it. Errors name the key file, never its contents.
Without a key file, no token is set. The desktop host does not answer
`get_global_state`; CERES does not use it. The host stays loopback only;
the port comes from `port` in the config (default 11111).

**VERIFIED (CLI behavior)** — This command makes real read-only snapshot calls;
`--dry-run` means diagnostics only. It is not an offline fixture run. It prints
one sanitized JSON diagnostic and closes the context. Exit 0 means a response was
received; the Sentinel still suppresses canonical analysis. Exit 2 means the
connection/configuration/session check was unavailable. No passwords or keys are
accepted on the command line or read by CERES; authentication stays in OpenD.

## Remaining work

**TODO: verify** — Owner-run live code acceptance, permissions for every optional
VIX-family code, live provider latency, and aggregate use by unrelated OpenD
clients. Unit tests use synthetic records only and are not live acceptance.

**TODO: verify** — Canonical admission needs a separately reviewed timestamp
contract or core representation that can honestly express absent event/provider
times, plus rights evidence before storage/display. This PR deliberately does
not change those core contracts, timestamp rows, or entitlement grants.

**PROPOSAL** — `admit_live_alerting_snapshot` is a separate opt-in helper.
The default client does not call it. With `opt_in=True` it accepts an SPX
or SPXW snapshot, keeps the vendor update time, and tags the quote
`source_unknown` / `live-alerting-only`. The vendor update time is the quote
source time and is checked against the process clock. Strict replay stays
ineligible and no canonical event is emitted. Vendor IV and greek fields
on the row are not copied.

**PROPOSAL** — Roll back by removing/disabling this optional package and stopping
the diagnostic client. No core schema or stored market-data migration exists.

**VERIFIED (source links)** — [Pinned SDK release](https://pypi.org/project/moomoo-api/10.12.7208/)
and [snapshot fields and request cap](https://openapi.moomoo.com/moomoo-api-doc/en/quote/get-market-snapshot.html).

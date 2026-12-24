# Desk structural projection

The coherent publisher and final store verifier derive the same completed-bar
context from committed, authorized observations and their trusted registry.
Configuration is fixed for this slice: five-minute bars, the first three RTH
bars for the opening range, two bars on either side of a confirmed pivot,
ATR(14), a 0.1 ATR breakout buffer and the existing three-bar reclaim rule.
Reclaim does not establish a verified retest or accepted continuation.

## Identity contract

Normalized CERES bars have historically used `instrument:<canonical-symbol>`
identifiers with the symbol in lowercase. This is a CERES normalization alias,
not a provider identifier or a claimed registry document revision. For this
projection, the final verifier accepts either the effective registry document's
instrument ID or that normalization alias constructed from the resolved SPX
document's canonical symbol. Caller-supplied instrument labels do not create
additional aliases. A stored SPY body labeled as an SPX record is refused even
if its stored bytes and checksum are valid. Observation identity, revision,
sequence, times, correlation and entitlement must also match the stored record.

## Availability and safety

Breakout freshness is five minutes. The opening range is a fixed reference
through its registered session end; it is not a fresh quote. Existing spot,
option, authorization, provenance, correction and Sentinel gates remain in force.
Nonpermitted, non-GREEN, zero-certainty or gapped bar observations are refused.
Bar validation finishes before publication progress is advanced. Newly added bar
storage verification runs outside the shared invalidation lock, with a snapshot
and rights fence before publication. The existing final bundle storage check
still uses its original locking behavior; end-to-end invalidation latency under
storage contention is not certified by this milestone.

The current registry describes SPX options with a 16:15 regular close. That is
not evidence for the cash-index `US..SPX` session. Its early-close exceptions
remain unresolved where source evidence conflicts. Production calendars are
unchanged; a synthetic calendar copy tests a definite early close. Cash-index
calendar mapping remains a live-admission gate.

Only today's complete admitted prefix is available to this publisher. Prior
OHLC and noise remain unavailable. Numeric ATR, session classification, trend
classification and a complete retest state machine are not supplied on the wire.
No new provider rights, live activation, trading or execution are enabled.

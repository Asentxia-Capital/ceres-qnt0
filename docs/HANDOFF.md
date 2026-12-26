# Handoff

- Scope: offline macro stand-downs, raw VIX ratios, and cash-SPX opening gap from admitted, completed bars.
- Safety: the existing data-use, admission, freshness and provider gates remain intact. No order paths or live activation were added.
- Data: the 2027 Fed/BLS schedule is an observed revision. The evaluator accepts explicit point-in-time windows and a maximum calendar age.
- Monday: Moomoo is scheduled, and the redacted SPXW comparison is tested offline. Connected Massive and Alpaca accounts refused OPRA access.
- Verified 3,117 backend tests and independent review. The [Milestone 2 offline inputs](MILESTONE-2-OFFLINE-INPUTS.md) document the comparison steps. Owner review precedes any push.

- Multi-symbol demo: Vela symbol search and supported timeframes for AAPL, SPY and SPX.
- Data: authenticated loopback fixture, bounded RTH candles and a fixed forming sample.
- Safety: startup serves only synthetic data. Live feed and order execution remain gated.
- Verified: 3,088 backend tests, 115 frontend tests, Chromium and independent review.
- Launch and scope: see [Market Desk demo](MARKET-DESK-DEMO.md).

- Scope: private Moomoo cash-SPX preview with loopback authentication and in-memory data.
- Safety: expiry and policy changes clear prices. Canonical verification and execution stay gated.
- Configuration: the draft is unapproved and must refuse before credential entry or network access.
- Verification: use synthetic fixtures for the preview, bridge and SDK gates.
- Follow-up: see [Private SPX preview](SPX-NO-STORAGE-PREVIEW.md) before any live activation.

## Canonical SPX transition handoff

- Scope: verified UNKNOWN capture, exact source assessments and recovery.
- Safety: commit receipts, replay, timestamps and Sentinel fencing required.
- Verified: 3,055 backend tests; 99 frontend; synthetic browser; review.
- Limits: live rights, provider clocks and sustained performance unverified.
- Next: owner approval before scoped PRs; live activation remains disabled.

## Milestone 1 SPX Desk handoff

- The verified bridge projects OR30, OR60, prior cash-session OHLC, daily 5-SMA, and 5m RSI14 from admitted completed bars.
- Range width uses the cash-session open. The 0.20% flag uses the unrounded ratio. Break and retest states follow observed closes and the ATR buffer.
- Prior OHLC needs a complete preceding session. Daily 5-SMA needs five complete scheduled sessions. RSI14 starts from the cash-session open.
- The Owner Desk consumes the matching authorized tape and clears actionable overlays on expiry or invalidation. Options eligibility is withheld and orders are disabled.
- Review the paired backend and frontend branches before pushing. The owner app and live activation stay outside this milestone.

## Milestone 2 Desk context handoff

- The Owner Desk shows the committed cash-SPX gap, separately gated VIX ratios, and the observed Federal Reserve and BLS calendar.
- Optional VIX publication checks current committed records, synchronization, expiry and its own contributor permissions and evidence digest.
- The current live adapter supplies SPX. Ratio inputs require separately admitted observations. Strategy eligibility and execution are disabled.
- Saturday's Moomoo snapshot verified Monday SPXW listing coverage. The scheduled regular-session check is needed for advancing two-sided books and sizes.
- Review the staged branches and browser evidence before pushing. Live activation is gated.

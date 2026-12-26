# Handoff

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

# Security policy

CERES (ceres-qnt0) is a local, advisory-only trading-analysis project. It does not place trades.

## Reporting a vulnerability

Please do **not** open a public issue for security problems.

Use GitHub's private vulnerability reporting:
<https://github.com/Asentxia-Capital/ceres-qnt0/security/advisories/new>

Include what you found, how to reproduce it, and the affected files or commit.

## Scope notes

- Never commit secrets, API keys, or broker credentials. Keys live only in local, gitignored `.env` files.
- Broker integration, if any, is read-only. Do not add order submission or automated trading.

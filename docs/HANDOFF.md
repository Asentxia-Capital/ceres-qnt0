Owner-confirmed (2026-12-15): L1 covers local quote-only connectivity and freshness diagnostics; canonical events, price output, and strict replay remain blocked.
Implementation branch: feat/l1-moomoo-live-feed, based on main 4037fbcc83f688f15515c52dfd387f1ffdd18b67; WP-11b PR #18 is separate.
Files: new src/ceres_feed_moomoo package and synthetic tests; approved pyproject.toml/uv.lock/test_p1_auth.py preview applied exactly; docs/data.md updated; no core schemas or rights grants changed.
VERIFIED: all six Linux gates pass, 2077 tests; wheel includes CLI/config; independent source audit PASS; live OpenD acceptance was not run.
Next: owner reviews the separate L1 Draft and runs its documented RTH diagnostic; a later timestamp/rights decision is needed for canonical data admission. No merge authorized; use a fresh thread for the next work package.

R4 stores an optional value body on the same StorageRecord and Arrow row as the record, with the body checksum committed in the same manifest transaction. No body side file. Bodyless canonical JSON matches the pre-R4 wire, including checkpoint and disposition dumps. A read-only open of a version-2 manifest treats the missing checksum column as null. SQLite user_version 3 adds that nullable column. Code from before R4 cannot open a version-3 database; rolling that code back requires restoring a backup taken before the upgrade.
TODO: verify blueprint §4 notes N16 and N20; that document is not in the repo at 84f89d8. Feature admission still takes bodies from its caller map.

R1 adds effective-dated core equity calendars, CFE/VX records and VIX-family index identities.
Changed paths: registry code/data, calendar tests and R1 docs; 2058 tests pass; protected files unchanged.
Decision: verify the holiday date inventory; withhold unresolved CME/CFE hours and index dissemination facts.
Independent source audit PASS; next verify CI/Codex, then owner review at the exact PR head; do not merge.
Use a fresh thread for the next work package; consult docs/r1-registry-calendar.md for remaining TODO items.

Owner-confirmed (2026-12-15): L1 covers local quote-only connectivity and freshness diagnostics; canonical events, price output, and strict replay remain blocked.
Implementation branch: feat/l1-moomoo-live-feed, based on main 4037fbcc83f688f15515c52dfd387f1ffdd18b67; WP-11b PR #18 is separate.
Files: new src/ceres_feed_moomoo package and synthetic tests; approved pyproject.toml/uv.lock/test_p1_auth.py preview applied exactly; docs/data.md updated; no core schemas or rights grants changed.
VERIFIED: all six Linux gates pass, 2077 tests; wheel includes CLI/config; independent source audit PASS; live OpenD acceptance was not run.
Next: owner reviews the separate L1 Draft and runs its documented RTH diagnostic; a later timestamp/rights decision is needed for canonical data admission. No merge authorized; use a fresh thread for the next work package.

"""Opt-in read-only live SPX cockpit runner (PAUSED BY DEFAULT).

Refuses to run unless ``--live-opt-in`` is explicitly supplied AND quote
permissions, entitlements, and timestamp contracts pass fail-closed checks.
Never writes MOOMOO_APP_KEY to disk, never logs raw tokens/config, and never
imports trade or order APIs.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from ceres_feed_moomoo import (
    FeedError,
    MoomooHistoryGateway,
    check_quote_permissions,
    load_config,
    redact_reason,
)
from ceres_feed_moomoo.app_key import resolve_app_key_file


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Opt-in read-only live SPX cockpit runner (paused by default)."
    )
    parser.add_argument(
        "--live-opt-in",
        action="store_true",
        help="Explicitly authorize loopback OpenD connection (127.0.0.1:11111).",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Optional FeedConfig JSON path (defaults to bundled loopback defaults).",
    )
    parser.add_argument(
        "--app-key-file",
        type=Path,
        default=None,
        help="Optional local App Key file path (prefer MOOMOO_APP_KEY env var).",
    )
    parser.add_argument(
        "--check-permissions-only",
        action="store_true",
        help="Run the fail-closed quote permission check and exit.",
    )
    args = parser.parse_args(argv)

    if not args.live_opt_in:
        print(
            json.dumps(
                {
                    "status": "refused",
                    "reason": "live-opt-in-required",
                    "detail": (
                        "Live SPX provider activation is paused pending owner "
                        "entitlement, timestamp-contract, and permission sign-off."
                    ),
                }
            )
        )
        return 2

    config = load_config(args.config)
    app_key_file = resolve_app_key_file(args.app_key_file)
    gateway = MoomooHistoryGateway(config, app_key_file=app_key_file)
    try:
        perm = check_quote_permissions(gateway, symbol="US..SPX")
        if not perm.allowed:
            print(
                json.dumps(
                    {
                        "status": "refused",
                        "reason": perm.reason,
                        "delivery_mode": perm.delivery_mode,
                        "symbol": perm.symbol,
                    }
                )
            )
            return 2
        if args.check_permissions_only:
            print(
                json.dumps(
                    {
                        "status": "ok",
                        "delivery_mode": perm.delivery_mode,
                        "symbol": perm.symbol,
                    }
                )
            )
            return 0
        print(
            json.dumps(
                {
                    "status": "refused",
                    "reason": "governance-activation-pending",
                    "detail": (
                        "Timestamp contracts, entitlements, and PurposeGrants are "
                        "not yet approved for live Silver ingestion."
                    ),
                }
            )
        )
        return 2
    except FeedError as error:
        print(json.dumps({"status": "unavailable", "reason": redact_reason(error)}))
        return 2
    finally:
        try:
            gateway.close()
        except FeedError as close_err:
            print(
                json.dumps({"status": "warning", "reason": redact_reason(close_err)}),
                file=sys.stderr,
            )


if __name__ == "__main__":
    raise SystemExit(main())

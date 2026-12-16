"""Owner-run one-shot freshness diagnostics through local OpenD."""

from __future__ import annotations

import argparse
from pathlib import Path
from uuid import uuid4

from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    SourceCapabilityMatrix,
    load_yaml_model,
)
from ceres_registry import load_registry

from .app_key import resolve_app_key_file
from .feed import MoomooFeed
from .models import FeedError, load_config


def main() -> int:
    parser = argparse.ArgumentParser(description="One-shot local snapshot diagnostics")
    parser.add_argument("--dry-run", action="store_true", required=True)
    parser.add_argument("--code-version", required=True)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--governance-dir", type=Path, default=Path("config"))
    parser.add_argument(
        "--app-key-file",
        type=Path,
        help="local Moomoo App Key file (default: ~/.ceres/moomoo-app-key if present)",
    )
    args = parser.parse_args()
    client = None
    try:
        client = MoomooFeed(
            config=load_config(args.config),
            capabilities=load_yaml_model(
                args.governance_dir / "source-capabilities.yaml", SourceCapabilityMatrix
            ),
            entitlements=load_yaml_model(
                args.governance_dir / "entitlements.yaml", EntitlementRegistry
            ),
            registry=load_registry(),
            code_version=args.code_version,
            app_key_file=resolve_app_key_file(args.app_key_file),
        )
        result = client.probe(correlation_id=f"moomoo:{uuid4().hex}")
        print(result.model_dump_json())
        return 0 if result.connection_state == "connected" else 2
    except (FeedError, ValueError, OSError):
        print('{"status":"unavailable","reason":"local-feed-failed"}')
        return 2
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())

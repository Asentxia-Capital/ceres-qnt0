"""Score a local fixture, or show that the live read is disabled."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    SourceCapabilityMatrix,
    TimestampContractRegistry,
    load_yaml_model,
)

from .client import FlowClient
from .errors import FlowError
from .models import load_config
from .score import score_flow_payload
from .secrets import resolve_credential_file


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Score a local flow fixture, or refuse a disabled read"
    )
    parser.add_argument("--fixture", type=Path)
    parser.add_argument("--read", action="store_true")
    parser.add_argument("--as-of-utc", type=int, required=True)
    parser.add_argument("--governance-dir", type=Path, default=Path("config"))
    parser.add_argument("--config", type=Path)
    parser.add_argument("--ticker", default="SPY")
    parser.add_argument("--credential-file", type=Path)
    args = parser.parse_args(argv)
    if args.fixture and args.read:
        return _fail("invalid-request")
    if args.fixture is not None:
        return _score_fixture(args.fixture, args.as_of_utc, args.ticker)
    try:
        config = load_config(args.config)
        root = args.governance_dir
        client = FlowClient(
            config=config,
            capabilities=load_yaml_model(
                root / "source-capabilities.yaml", SourceCapabilityMatrix
            ),
            entitlements=load_yaml_model(
                root / "entitlements.yaml", EntitlementRegistry
            ),
            timestamps=load_yaml_model(
                root / "timestamp-contracts.yaml", TimestampContractRegistry
            ),
        )
        if not args.read:
            return _fail("read-not-requested")
        score = client.read_alerts(
            as_of_utc=args.as_of_utc,
            ticker=args.ticker,
            environ=os.environ,
            credential_file=resolve_credential_file(args.credential_file),
        )
    except FlowError as error:
        return _fail(str(error))
    print(json.dumps(score.model_dump(mode="json"), sort_keys=True))
    return 0


def _score_fixture(path: Path, as_of_utc: int, ticker: str) -> int:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        # The fixture injects a zero delay. That is not a timestamp contract.
        score = score_flow_payload(
            payload,
            as_of_utc=as_of_utc,
            availability_delay_ns=0,
            requested_ticker=ticker,
        )
    except FlowError as error:
        return _fail(str(error))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return _fail("invalid-payload")
    print(json.dumps(score.model_dump(mode="json"), sort_keys=True))
    return 0


def _fail(reason: str) -> int:
    print(json.dumps({"network": False, "reason": reason}, sort_keys=True))
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

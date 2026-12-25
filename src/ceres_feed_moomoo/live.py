"""Opt-in SPX polling runtime: governed commit -> replay -> verified bridge.

No provider session is opened by importing this module. Keys are private-terminal
input only and are never copied to argv, environment variables or files.
"""

from __future__ import annotations

import argparse
import datetime as dt
import getpass
import hashlib
import json
import secrets
import sys
import threading
import time
import warnings
from pathlib import Path
from typing import Literal

import uvicorn
from pydantic import BaseModel, ConfigDict

from ceres_bridge import BridgeStore, LoopbackSessionConfig, create_app
from ceres_contracts import EntitlementRegistry, TimestampContractRegistry
from ceres_contracts.provider_governance import PurposePolicyExtension, load_yaml_model
from ceres_features.config import FeatureEngineConfig, StreamCapability
from ceres_features.models import StreamKey
from ceres_guardian.models import WatchdogConfig, WatchdogObservation
from ceres_registry import load_registry
from ceres_registry.timeutil import server_now_ns
from ceres_replay import ReplayCheckpointAuthenticator, ReplayEngine
from ceres_sentinel.models import RecoveryEvidence, SentinelConfiguration

from .canonical import GovernedSpxSink, PermissionBinding, SpxAuthority
from .canonical_admission import SpxCanonicalAdmission
from .commit_guard import CanonicalCommitGuard
from .live_sentinel import SpxSentinelFactory
from .models import FeedError, load_config
from .sdk import MoomooSpxStreamGateway
from .source_quality import SamplingReview, SpxSourceQuality
from .streaming import NY, run_spx_stream


class RuntimeReview(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    schema_version: Literal["1.0.0"]
    permission: PermissionBinding
    bar_sentinel: SentinelConfiguration
    quote_sentinel: SentinelConfiguration
    recovery_evidence: tuple[RecoveryEvidence, ...] = ()
    sampling_review: SamplingReview | None = None


class PolicyFiles:
    def __init__(
        self,
        config_root: Path,
        purposes: Path,
        review: Path,
        registry_root: Path | None,
    ):
        self.config_root = config_root
        self.purposes = purposes
        self.review = review
        self.registry = load_registry(registry_root)
        self._registry_digest = self._registry_signature(registry_root)
        self.registry_root = registry_root
        self._review = None

    def _registry_signature(self, root):
        if root is None:
            root = Path(__file__).resolve().parents[1] / "ceres_registry" / "data"
        return tuple(
            (str(p), hashlib.sha256(p.read_bytes()).hexdigest())
            for p in sorted(Path(root).rglob("*.json"))
        )

    def load(self):
        if self._registry_signature(self.registry_root) != self._registry_digest:
            raise FeedError("stream-registry-changed-restart-required")
        paths = (
            self.config_root / "entitlements.yaml",
            self.config_root / "timestamp-contracts.yaml",
            self.purposes,
            self.review,
        )
        bundle_before = tuple(
            hashlib.sha256(path.read_bytes()).digest() for path in paths
        )
        ents = load_yaml_model(
            self.config_root / "entitlements.yaml", EntitlementRegistry
        )
        contracts = load_yaml_model(
            self.config_root / "timestamp-contracts.yaml", TimestampContractRegistry
        )
        policy = load_yaml_model(self.purposes, PurposePolicyExtension)
        review = load_yaml_model(self.review, RuntimeReview)
        if self._review is not None and review != self._review:
            raise FeedError("stream-runtime-review-changed-restart-required")
        self._review = review
        rows = [c for c in contracts.contracts if c.source == "moomoo"]
        by_kind = {c.record_type: c for c in rows}
        if len(by_kind) != len(rows):
            raise FeedError("stream-contracts-ambiguous")
        if bundle_before != tuple(
            hashlib.sha256(path.read_bytes()).digest() for path in paths
        ):
            raise FeedError("stream-policy-files-changed-during-read")
        return SpxAuthority(ents, policy, by_kind, self.registry, review.permission)

    @property
    def review_model(self):
        if self._review is None:
            raise FeedError("stream-policy-not-loaded")
        return self._review


def source_code_version():
    root = Path(__file__).resolve().parent
    return hashlib.sha256(
        b"".join(p.read_bytes() for p in sorted(root.glob("*.py")))
    ).hexdigest()[:40]


def reviewed_scope(files, args, authority, now):
    """Validate configuration without provider, server or storage side effects."""
    today = dt.datetime.fromtimestamp(now / 1e9, dt.UTC).astimezone(NY).date()
    start = args.start_date or today
    end = args.end_date or today
    if start > end or (end - start).days > 7:
        raise FeedError("stream-date-range-invalid")
    review = files.review_model
    if review.sampling_review is None:
        raise FeedError("stream-sampling-review-required")
    quality = SpxSourceQuality(
        review.sampling_review,
        start,
        end,
        review.quote_sentinel.thresholds.quote_staleness_ns,
    )
    quality.require(authority, now)
    return start, end, quality


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-opt-in", action="store_true")
    parser.add_argument("--check-only", action="store_true")
    parser.add_argument("--config-root", type=Path, default=Path("config"))
    parser.add_argument("--purpose-policy", type=Path)
    parser.add_argument("--runtime-review", type=Path)
    parser.add_argument("--registry-root", type=Path)
    parser.add_argument("--storage-root", type=Path)
    parser.add_argument("--start-date", type=dt.date.fromisoformat)
    parser.add_argument("--end-date", type=dt.date.fromisoformat)
    parser.add_argument("--max-polls", type=int, default=7000)
    parser.add_argument("--interval-seconds", type=float, default=2)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--allowed-origin", default="http://127.0.0.1:5173")
    args = parser.parse_args(argv)
    if args.check_only and args.live_opt_in:
        print(json.dumps({"status": "refused", "reason": "stream-mode-conflict"}))
        return 2
    if not args.live_opt_in and not args.check_only:
        print(json.dumps({"status": "refused", "reason": "live-opt-in-required"}))
        return 2
    if not args.check_only and not sys.stdin.isatty():
        print(json.dumps({"status": "refused", "reason": "private-terminal-required"}))
        return 2
    if (
        not 1 <= args.max_polls <= 10000
        or not 2 <= args.interval_seconds <= 60
        or not 1 <= args.port <= 65535
    ):
        print(json.dumps({"status": "refused", "reason": "stream-bounds-invalid"}))
        return 2
    if any(
        path is None
        for path in (args.purpose_policy, args.runtime_review, args.storage_root)
    ):
        print(
            json.dumps(
                {"status": "refused", "reason": "approved-runtime-paths-required"}
            )
        )
        return 2
    gateway = None
    server = None
    thread = None
    key = None
    store = None
    sink = None
    try:
        files = PolicyFiles(
            args.config_root,
            args.purpose_policy,
            args.runtime_review,
            args.registry_root,
        )
        authority = files.load()
        authority.require(server_now_ns())
        if args.storage_root.exists() and any(args.storage_root.iterdir()):
            raise FeedError("stream-dedicated-empty-root-required")
        now = server_now_ns()
        start, end, quality = reviewed_scope(files, args, authority, now)
        if args.check_only:
            print(
                json.dumps(
                    {
                        "status": "preflight-passed",
                        "scope": "configuration-only",
                        "live_activation": False,
                        "execution_enabled": False,
                        "provider_connected": False,
                        "storage_opened": False,
                        "source_reconciliation": "required-at-startup",
                    }
                )
            )
            return 0
        version = source_code_version()
        store = BridgeStore(
            entitlements=authority.entitlements, purpose_policy=authority.purposes
        )
        store.set_registry(authority.registry)
        replay = ReplayEngine(
            code_version=version,
            registry=authority.registry,
            checkpoint_authenticator=ReplayCheckpointAuthenticator(
                secrets.token_bytes(32)
            ),
        )
        review = files.review_model
        sentinel = SpxSentinelFactory(
            authority.entitlements,
            review.bar_sentinel,
            review.quote_sentinel,
            review.recovery_evidence,
        )
        config = FeatureEngineConfig(
            max_retained_observations_per_stream=10000,
            reseed_after_observations=2,
            capabilities=tuple(
                sorted(
                    StreamCapability(
                        stream=StreamKey(
                            source="moomoo", canonical_symbol="SPX", record_type=kind
                        ),
                        max_age_ns=86400000000000 if kind == "bar" else 15000000000,
                    )
                    for kind in ("bar", "index-level")
                )
            ),
        )
        sink = GovernedSpxSink(
            args.storage_root, files.load, store, replay, sentinel, config
        )
        guard = CanonicalCommitGuard()
        sink.commit_guard = guard
        sink.admission = SpxCanonicalAdmission(
            quality, guard, sentinel, version, files.load, server_now_ns
        )
        sink.preflight(now)
        # No external App Key is loaded from env/file in this path.
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            key = getpass.getpass("Moomoo App Key (hidden, not saved): ")
        gateway = MoomooSpxStreamGateway(load_config(), app_key_provider=lambda: key)
        session = LoopbackSessionConfig(
            allowed_origin=args.allowed_origin,
            session_token=secrets.token_urlsafe(32),
            bootstrap_code=secrets.token_urlsafe(32),
            bootstrap_ttl_s=300,
            launch_redirect_path="/",
        )
        server = uvicorn.Server(
            uvicorn.Config(
                create_app(
                    {}, store=store, v2_session=session, v2_recheck_interval_s=0.05
                ),
                host="127.0.0.1",
                port=args.port,
                log_level="error",
                access_log=False,
            )
        )
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        until = time.monotonic() + 10
        while not server.started and thread.is_alive() and time.monotonic() < until:
            time.sleep(0.02)
        if not server.started:
            raise FeedError("stream-loopback-server-failed")
        # This private-terminal URL is printed only to the owner's own window.
        print(
            "Private CERES login: "
            + args.allowed_origin
            + "/v2/session/launch?code="
            + session.bootstrap_code,
            flush=True,
        )

        def consume(batch):
            current = sink.preflight(server_now_ns())
            sentinel.entitlements = current.entitlements
            sink.consume(batch)
            if batch.tick is not None:
                store.set_watchdog(
                    WatchdogObservation(
                        as_of_ts=batch.received_time_utc,
                        monitoring_available=True,
                        code_version=version,
                        alert_id="watchdog:moomoo-spx",
                    ),
                    WatchdogConfig(
                        heartbeat_stale_after_ns=10000000000,
                        heartbeat_dead_after_ns=20000000000,
                        feed_stale_after_ns=15000000000,
                    ),
                )

        result = run_spx_stream(
            gateway,
            start_date=start,
            end_date=end,
            session_for=lambda day, ts: files.load().session(day, ts),
            authorize=sink.preflight,
            consume=consume,
            max_polls=args.max_polls,
            interval_seconds=args.interval_seconds,
        )
        gateway = None
        print(json.dumps({"status": "stopped", **result}))
        return 0
    except KeyboardInterrupt:
        print(json.dumps({"status": "stopped", "reason": "owner-cancelled"}))
        return 130
    except FeedError as error:
        known = {
            "stream-source-quality-unverified",
            "stream-sampling-review-required",
            "stream-adapter-baseline-review-required",
            "stream-commit-assessment-required",
            "spx-sdk-permission-binding-unverified",
            "cash-index-registry-mapping-unapproved",
            "cash-index-calendar-hours-unapproved",
            "stream-timestamp-contract-unverified",
            "stream-live-history-contract-unverified",
            "stream-runtime-restart-required",
            "stream-cleanup-unconfirmed",
            "stream-bootstrap-history-gap",
            "stream-current-history-gap",
        }
        reason = (
            str(error) if str(error) in known else "stream-governance-or-input-refused"
        )
        print(json.dumps({"status": "refused", "reason": reason}))
        return 2
    except (PermissionError, ValueError, OSError):
        # Config/validation/SDK exceptions can embed secrets or licensed values.
        print(
            json.dumps(
                {"status": "refused", "reason": "stream-governance-or-input-refused"}
            )
        )
        return 2
    except Exception:
        print(json.dumps({"status": "unavailable", "reason": "stream-runtime-failed"}))
        return 2
    finally:
        if store is not None:
            store.set_sentinel("RED")
        if sink is not None and sink.admission is not None:
            sink.admission.fail()
        if gateway is not None:
            try:
                gateway.close()
            except Exception:
                print(
                    json.dumps(
                        {"status": "warning", "reason": "stream-cleanup-unconfirmed"}
                    ),
                    file=sys.stderr,
                )
        if server is not None:
            server.should_exit = True
        if thread is not None:
            thread.join(5)
        key = None


if __name__ == "__main__":
    raise SystemExit(main())

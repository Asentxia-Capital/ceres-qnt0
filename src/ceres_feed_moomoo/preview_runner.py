"""Explicit opt-in runner for the private, process-memory SPX chart."""

from __future__ import annotations

import argparse
import datetime as dt
import getpass
import json
import os
import secrets
import sys
import threading
import time
import warnings
from pathlib import Path

import uvicorn

from ceres_bridge import LoopbackSessionConfig, create_app
from ceres_registry.timeutil import server_now_ns

from .app_key import APP_KEY_VARIABLE
from .live import PolicyFiles
from .models import FeedError, load_config
from .preview import QUOTE_AGE_NS, PreviewAuthority, PreviewBuffer, check_source_labels
from .sdk import MoomooSpxStreamGateway, initialize_preview_sdk
from .source_quality import SpxSourceQuality
from .streaming import NY, run_spx_stream

_PREVIEW_PATH = "/spx-preview"


def _reviewed_inputs(root: Path, now: int):
    files = PolicyFiles(
        root, root / "purposes.yaml", root / "runtime-review.yaml", root / "registry"
    )

    def load():
        return PreviewAuthority(files.load())

    authority = load()
    authority.require(now)
    review = files.review_model.sampling_review
    if review is None:
        raise FeedError("spx-preview-sampling-review-required")
    day = dt.datetime.fromtimestamp(now / 1e9, dt.UTC).astimezone(NY).date()
    session = authority.session(day, now)
    if session is None or not session.opens <= now < session.closes:
        raise FeedError("spx-preview-cash-session-closed")
    quality = SpxSourceQuality(review, day, day, QUOTE_AGE_NS)

    def authorize(ts: int) -> int:
        current = load()
        quality.require(current, ts)
        return min(
            current.display_deadline(ts),
            review.expires_at_utc,
            session.closes + QUOTE_AGE_NS,
        )

    authorize(now)
    return authority, session, quality, authorize


def run_preview_feed(
    gateway,
    authority,
    session,
    quality,
    view,
    *,
    clock=server_now_ns,
    sleep=time.sleep,
    max_polls=8200,
):
    """Reconcile source inputs and project them to memory through a single reader."""

    def consume(batch):
        ts = clock()
        view.require(ts)
        check_source_labels(batch)
        prepared = quality.prepare(batch, authority, ts)
        if prepared is not None:
            if prepared.tick is None:
                raise FeedError("spx-preview-quote-required")
            quality._tick(prepared.tick, ts)
            quality.receipt(authority, ts)
            view.consume(prepared, reconciled=True)

    try:
        return run_spx_stream(
            gateway,
            start_date=session.day,
            end_date=session.day,
            session_for=authority.session,
            authorize=view.require,
            consume=consume,
            max_polls=max_polls,
            interval_seconds=3,
            max_pages=3,
            clock=clock,
            sleep=sleep,
        )
    finally:
        view.close()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--check-only", action="store_true")
    modes.add_argument("--preview-live-opt-in", action="store_true")
    parser.add_argument("--config-root", required=True, type=Path)
    parser.add_argument("--allowed-origin", default="http://127.0.0.1:5173")
    parser.add_argument("--port", default=8765, type=int)
    args = parser.parse_args(argv)
    key = None
    view = None
    server = None
    thread = None
    try:
        if not 1 <= args.port <= 65535:
            raise FeedError("spx-preview-port-invalid")
        session_config = LoopbackSessionConfig(
            allowed_origin=args.allowed_origin,
            session_token=secrets.token_urlsafe(32),
            bootstrap_code=secrets.token_urlsafe(32),
            bootstrap_ttl_s=300,
            launch_redirect_path=_PREVIEW_PATH,
        )
        now = server_now_ns()
        authority, session, quality, authorize = _reviewed_inputs(args.config_root, now)
        if args.check_only:
            print(
                json.dumps(
                    {
                        "status": "preview-preflight-passed",
                        "scope": "configuration-only",
                    }
                )
            )
            return 0
        if sys.platform != "win32" or not sys.stdin.isatty():
            raise FeedError("spx-preview-private-windows-terminal-required")
        if APP_KEY_VARIABLE in os.environ:
            raise FeedError("gateway-credential-source-conflict")
        feed_config = load_config()
        if (feed_config.host, feed_config.port) != ("127.0.0.1", 11111):
            raise FeedError("spx-preview-desktop-endpoint-required")
        initialize_preview_sdk()
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            key = getpass.getpass("Moomoo App Key (hidden, not saved): ")
        if not key or any(char.isspace() for char in key):
            raise FeedError("gateway-credential-invalid")

        view = PreviewBuffer(
            authorize,
            lifetime_ns=session.closes + QUOTE_AGE_NS - now,
        )
        server = uvicorn.Server(
            uvicorn.Config(
                create_app(v2_session=session_config, spx_preview=view.snapshot),
                host="127.0.0.1",
                port=args.port,
                log_level="error",
                access_log=False,
                proxy_headers=False,
            )
        )
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        deadline = time.monotonic() + 10
        while not server.started and thread.is_alive() and time.monotonic() < deadline:
            time.sleep(0.02)
        if not server.started:
            raise FeedError("spx-preview-server-unavailable")
        print(
            f"Private CERES login: {args.allowed_origin}/v2/session/launch?code="
            + session_config.bootstrap_code,
            flush=True,
        )
        gateway = MoomooSpxStreamGateway(feed_config, app_key_provider=lambda: key)

        run_preview_feed(gateway, authority, session, quality, view)
        print(json.dumps({"status": "preview-stopped"}))
        return 0
    except KeyboardInterrupt:
        return 130
    except Exception as error:
        known = {
            "spx-sdk-permission-binding-unverified",
            "spx-preview-display-only-policy-required",
            "spx-preview-timestamp-contract-required",
            "spx-preview-sampling-review-required",
            "spx-preview-cash-session-closed",
            "spx-preview-private-windows-terminal-required",
        }
        reason = (
            str(error)
            if isinstance(error, FeedError) and str(error) in known
            else "spx-preview-unavailable"
        )
        print(json.dumps({"status": "refused", "reason": reason}))
        return 2
    finally:
        if view is not None:
            view.close()
        if server is not None:
            server.should_exit = True
        if thread is not None:
            thread.join(5)
        key = None


if __name__ == "__main__":
    raise SystemExit(main())

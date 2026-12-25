"""Launch the local, synthetic CERES market desk with a one-time sign-in."""

import argparse
import secrets

import uvicorn

from ceres_bridge import LoopbackSessionConfig, create_app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--allowed-origin", default="http://127.0.0.1:5173")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    session = LoopbackSessionConfig(
        allowed_origin=args.allowed_origin,
        session_token=secrets.token_urlsafe(32),
        bootstrap_code=secrets.token_urlsafe(32),
        bootstrap_ttl_s=300,
        launch_redirect_path="/market-desk",
    )
    app = create_app(v2_session=session, market_desk_demo=True)
    print("CERES Market Desk · Synthetic data · Offline", flush=True)
    print(
        f"Private CERES login: {args.allowed_origin}/v2/session/launch?code="
        + session.bootstrap_code,
        flush=True,
    )
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=args.port,
        log_level="error",
        access_log=False,
        proxy_headers=False,
    )


if __name__ == "__main__":
    main()

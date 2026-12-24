"""Private, metadata-only observation of the actual SPX stream source.

No canonical consumer, data store, chart preview or policy grant is created.
Prints only clocks, counts, types and fixed classifications, never market prices.
"""

from __future__ import annotations

import argparse
import datetime as dt
import getpass
import json
import sys
import time

from ceres_registry.timeutil import server_now_ns

from .history import decode_spx_kline_bar, fetch_completed_spx_5m_bars
from .models import FeedError, load_config
from .samples import SpxCurrentSample
from .sdk import MoomooSpxStreamGateway
from .streaming import NY, CashSession, StreamBatch, decode_tick


def observe_samples(
    gateway,
    *,
    day,
    polls,
    interval_seconds,
    consume,
    clock=server_now_ns,
    sleep=time.sleep,
):
    """Observe raw cache-clock hypotheses without declaring canonical bars.

    History/cache agreement is what this diagnostic must establish; it cannot
    require that agreement as a precondition for showing sanitized clocks.
    """
    try:
        history = fetch_completed_spx_5m_bars(
            gateway,
            start_date=day,
            end_date=day,
            now_utc_ns=clock(),
            receipt_clock=clock,
            max_pages=10,
            page_size=100,
        )
        consume(
            StreamBatch(
                history.completed_bars,
                history.forming_bars,
                None,
                clock(),
                history.pages_fetched,
            )
        )
        for index in range(polls):
            sample = gateway.current()
            if (
                type(sample) is not SpxCurrentSample
                or sample.quote_received_time_utc > clock()
            ):
                raise FeedError("stream-response-receipts-invalid")
            rows, quotes = sample.bars, sample.quotes
            bar_received = sample.bar_received_time_utc
            received = sample.quote_received_time_utc
            if len(rows) > 1000:
                raise FeedError("stream-row-bound-exceeded")
            parsed = tuple(
                decode_spx_kline_bar(
                    row,
                    now_utc_ns=bar_received,
                    received_time_utc=bar_received,
                    stamp="bar-end",
                )
                for row in rows
            )
            latest = max(parsed, key=lambda bar: bar.end_time_utc) if parsed else None
            tick = decode_tick(quotes, received, 60000000000)
            consume(StreamBatch((), (), tick, received, 0, (), latest))
            if index + 1 < polls:
                sleep(interval_seconds)
    finally:
        try:
            gateway.close()
        except Exception:
            raise FeedError("stream-cleanup-unconfirmed") from None
    return {"polls": polls, "context_closed": True}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--diagnostic-opt-in", action="store_true")
    parser.add_argument("--day", type=dt.date.fromisoformat)
    parser.add_argument("--open-local", type=dt.time.fromisoformat, required=True)
    parser.add_argument("--close-local", type=dt.time.fromisoformat, required=True)
    parser.add_argument("--polls", type=int, default=2)
    parser.add_argument("--interval-seconds", type=float, default=15)
    args = parser.parse_args(argv)
    if not args.diagnostic_opt_in or not sys.stdin.isatty():
        print(
            json.dumps(
                {
                    "status": "refused",
                    "reason": "private-terminal-diagnostic-opt-in-required",
                }
            )
        )
        return 2
    if not 1 <= args.polls <= 4 or not 12 <= args.interval_seconds <= 30:
        print(json.dumps({"status": "refused", "reason": "diagnostic-bounds-invalid"}))
        return 2
    key = None
    gateway = None
    observed = []
    poll_receipts = []
    started = time.monotonic()
    now = dt.datetime.now(dt.UTC)
    day = args.day or now.astimezone(NY).date()
    opened = dt.datetime.combine(day, args.open_local, NY)
    closed = dt.datetime.combine(day, args.close_local, NY)
    session = CashSession(
        day,
        int(opened.timestamp()) * 1000000000,
        int(closed.timestamp()) * 1000000000,
        "diagnostic-request-only-not-calendar-approval",
    )
    try:
        key = getpass.getpass("Moomoo App Key (hidden, not saved): ")
        gateway = MoomooSpxStreamGateway(load_config(), app_key_provider=lambda: key)

        def consume(batch):
            if batch.tick is None:
                print(
                    json.dumps(
                        {
                            "scope": "diagnostic-only",
                            "historical_completed": len(batch.completed),
                            "historical_forming": len(batch.forming),
                            "pages": batch.pages,
                            "requested_session_slots": session.expected_bars,
                            "canonical_admission": "blocked",
                        }
                    )
                )
                return
            tick = batch.tick
            observed.append(tick.event_time_utc)
            poll_receipts.append(time.monotonic())
            cache = batch.latest_cache_bar
            status = tick.raw.get("stock_status")
            print(
                json.dumps(
                    {
                        "scope": "diagnostic-only",
                        "quote_time_utc": dt.datetime.fromtimestamp(
                            tick.event_time_utc / 1e9, dt.UTC
                        ).isoformat(),
                        "receipt_time_utc": dt.datetime.fromtimestamp(
                            tick.received_time_utc / 1e9, dt.UTC
                        ).isoformat(),
                        "quote_age_ms": (tick.received_time_utc - tick.event_time_utc)
                        // 1000000,
                        "timestamp_advanced": len(observed) > 1
                        and observed[-1] > observed[-2],
                        "status": status
                        if status in {"NORMAL", "HALT", "DELISTED"}
                        else "unavailable",
                        "supplied_is_delay": tick.raw.get("is_delay")
                        if type(tick.raw.get("is_delay")) is bool
                        else None,
                        "elapsed_since_prior_poll_seconds": round(
                            poll_receipts[-1] - poll_receipts[-2], 3
                        )
                        if len(poll_receipts) > 1
                        else None,
                        "cache_time_key": cache.time_key if cache else None,
                        "assumed_cache_stamp": "bar-end-unverified",
                        "decoded_cache_start_utc": dt.datetime.fromtimestamp(
                            cache.start_time_utc / 1e9, dt.UTC
                        ).isoformat()
                        if cache
                        else None,
                        "decoded_cache_end_utc": dt.datetime.fromtimestamp(
                            cache.end_time_utc / 1e9, dt.UTC
                        ).isoformat()
                        if cache
                        else None,
                        "new_completed": len(batch.completed),
                        "forming_under_end_stamp_assumption": len(batch.forming),
                        "canonical_admission": "blocked",
                    }
                ),
                flush=True,
            )

        summary = observe_samples(
            gateway,
            day=day,
            polls=args.polls,
            interval_seconds=args.interval_seconds,
            consume=consume,
        )
        gateway = None
        print(
            json.dumps(
                {
                    **summary,
                    "elapsed_seconds": round(time.monotonic() - started, 3),
                    "timestamps_advanced": len(set(observed)) > 1,
                    "canonical_admission": "blocked",
                    "legal_usage_granted": False,
                }
            )
        )
        return 0
    except KeyboardInterrupt:
        print(
            json.dumps(
                {
                    "status": "stopped",
                    "reason": "owner-cancelled",
                    "canonical_admission": "blocked",
                }
            )
        )
        return 130
    except FeedError as error:
        known = {
            "cash-session-not-open",
            "stream-quote-stale-or-future",
            "stream-bootstrap-history-gap",
            "stream-current-history-gap",
            "gateway-credential-source-conflict",
            "gateway-credential-invalid",
            "gateway-session-busy",
            "gateway-unmanaged-token",
        }
        reason = str(error) if str(error) in known else "spx-observation-failed"
        print(
            json.dumps(
                {
                    "status": "unavailable",
                    "reason": reason,
                    "canonical_admission": "blocked",
                }
            )
        )
        return 2
    except Exception:
        print(
            json.dumps(
                {
                    "status": "unavailable",
                    "reason": "spx-observation-failed",
                    "canonical_admission": "blocked",
                }
            )
        )
        return 2
    finally:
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
        key = None


if __name__ == "__main__":
    raise SystemExit(main())

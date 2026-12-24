"""Native Windows, read-only HTTP history probe; no SDK, storage or activation.

Run with --diagnostic-opt-in in your own terminal. The App Key is read through
getpass, never argv/env/file. Output contains clocks, counts and types only.
Local official 16.44.28008 docs: POST /api/history-kline, KLType.MINUTE5=6,
RehabType.NONE=0, Session.RTH=1. Cloud v1 endpoints are a different protocol.
"""

from __future__ import annotations

import argparse
import datetime as dt
import getpass
import http.client
import json
import math
import os
import sys
from zoneinfo import ZoneInfo


class ProbeError(ValueError):
    """Only fixed local reason codes may be printed."""


def history_request(key: str, body: dict[str, object]) -> dict[str, object]:
    connection = http.client.HTTPConnection("127.0.0.1", 22222, timeout=5)
    try:
        connection.request(
            "POST",
            "/api/history-kline",
            json.dumps(body),
            {
                "Authorization": "Bearer " + key,
                "Content-Type": "application/json",
            },
        )
        response = connection.getresponse()
        if response.status != 200:
            raise ProbeError("desktop-http-status-" + str(response.status))
        raw = response.read(1_048_577)
        if len(raw) > 1_048_576:
            raise ProbeError("desktop-response-too-large")
        payload = json.loads(raw)
        if (
            not isinstance(payload, dict)
            or type(payload.get("ret_type")) is not int
            or payload["ret_type"] != 0
        ):
            raise ProbeError("desktop-business-refusal")
        data = payload.get("s2c")
        if not isinstance(data, dict):
            raise ProbeError("desktop-response-invalid")
        security = data.get("security")
        if (
            not isinstance(security, dict)
            or security.get("code") != ".SPX"
            or security.get("market") != 11
        ):
            raise ProbeError("desktop-symbol-mismatch")
        return data
    finally:
        connection.close()


def summarize(data: dict[str, object]) -> dict[str, object]:
    rows = data.get("kl_list")
    if not isinstance(rows, list) or len(rows) > 100:
        raise ProbeError("desktop-row-count-invalid")
    clocks = []
    values = {}
    types = set()
    zone = ZoneInfo("America/New_York")
    for row in rows:
        if not isinstance(row, dict) or row.get("is_blank") is not False:
            raise ProbeError("desktop-row-invalid")
        wall, epoch = row.get("time"), row.get("timestamp")
        if (
            not isinstance(wall, str)
            or type(epoch) not in (int, float)
            or not math.isfinite(epoch)
        ):
            raise ProbeError("desktop-clock-invalid")
        try:
            local = dt.datetime.strptime(wall, "%Y-%m-%d %H:%M:%S")
            aware = local.replace(tzinfo=zone)
            if aware.astimezone(dt.UTC).astimezone(zone).replace(tzinfo=None) != local:
                raise ProbeError("desktop-clock-invalid")
            if abs(aware.timestamp() - epoch) > 0.000001:
                raise ProbeError("desktop-clock-unit-or-zone-mismatch")
        except (ValueError, OverflowError):
            raise ProbeError("desktop-clock-invalid") from None
        fields = tuple(
            row.get(name)
            for name in ("open_price", "high_price", "low_price", "close_price")
        )
        if any(
            type(value) not in (int, float) or not math.isfinite(value) or value <= 0
            for value in fields
        ):
            raise ProbeError("desktop-ohlc-type-invalid")
        op, hi, lo, cl = fields
        if lo > min(op, cl) or hi < max(op, cl):
            raise ProbeError("desktop-ohlc-invalid")
        if epoch in values and values[epoch] != fields:
            raise ProbeError("desktop-conflicting-duplicate")
        values[epoch] = fields
        clocks.append((epoch, wall))
        types.update(type(value).__name__ for value in fields)
    next_key = data.get("next_req_key")
    return {
        "row_count": len(rows),
        "unique_count": len(values),
        "ordered": clocks == sorted(clocks),
        "first_time": clocks[0][1] if clocks else None,
        "last_time": clocks[-1][1] if clocks else None,
        "epoch_unit": "seconds",
        "timezone": "America/New_York",
        "ohlc_types": sorted(types),
        "more_pages": bool(next_key),
        "stamp_convention": "requires-same-bar-sdk-cross-check",
        "canonical_admission": "blocked",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--diagnostic-opt-in", action="store_true")
    parser.add_argument(
        "--day", type=dt.date.fromisoformat, default=dt.date(2026, 12, 21)
    )
    args = parser.parse_args(argv)
    if not args.diagnostic_opt_in or os.name != "nt" or not sys.stdin.isatty():
        print(
            json.dumps(
                {
                    "status": "refused",
                    "reason": "native-private-terminal-opt-in-required",
                }
            )
        )
        return 2
    key = None
    try:
        key = getpass.getpass("Moomoo App Key (hidden, not saved): ")
        if not key or any(character.isspace() for character in key):
            raise ProbeError("app-key-invalid")
        data = history_request(
            key,
            {
                "symbol": "US..SPX",
                "kl_type": 6,
                "rehab_type": 0,
                "session": 1,
                "begin_time": args.day.isoformat(),
                "end_time": (args.day + dt.timedelta(days=1)).isoformat(),
                "max_ack_kl_num": 100,
            },
        )
        result = summarize(data)
        result["observed_utc"] = dt.datetime.now(dt.UTC).isoformat()
        result["transport"] = "desktop-http"
        print(json.dumps(result))
        return 0
    except ProbeError as error:
        print(json.dumps({"status": "unavailable", "reason": str(error)}))
        return 2
    except Exception:
        print(
            json.dumps({"status": "unavailable", "reason": "desktop-diagnostic-failed"})
        )
        return 2
    finally:
        del key


if __name__ == "__main__":
    raise SystemExit(main())

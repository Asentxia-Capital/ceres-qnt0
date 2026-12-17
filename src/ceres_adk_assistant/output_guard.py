"""Deterministic numeric guard for assistant prose.

Every number in a reply must appear in this turn's bridge payloads.
Harmless labels (``0DTE``, ``1m``, ``5m``, ``15m``, ``1h``, ``127.0.0.1``,
and schema versions) are ignored. A percent is never treated as verified.
When a number, a chart command, or fail-closed wording is wrong, the reply
is replaced with a plain-English summary of the tool payloads.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

_ALLOWLIST = re.compile(
    r"127\.0\.0\.1"
    r"|\b0[Dd][Tt][Ee]\b"
    r"|\b15m\b"
    r"|\b5m\b"
    r"|\b1m\b"
    r"|\b1h\b"
    r"|\bv?\d+\.\d+\.\d+\b"
)
_NUMBER = re.compile(r"(?<![\w.])[+-]?(?:\d+(?:\.\d+)?)(?:[eE][+-]?\d+)?%?")
_PHRASE = "no reliable conclusion"
_CLOSED_STATUS = frozenset({"abstain", "refused"})


@dataclass(frozen=True)
class GuardResult:
    text: str
    guard_triggered: bool


def apply_output_guard(
    reply: str,
    payloads: Sequence[Mapping[str, object]],
    commands: Sequence[Mapping[str, object]] = (),
) -> GuardResult:
    """Pass verified prose through. Replace anything else."""
    verified = _verified_numbers(payloads)
    closed = _fail_closed(payloads)
    if (
        _numbers_ok(reply, verified)
        and not (closed and _PHRASE not in reply.lower())
        and not _forged_command(reply, commands)
    ):
        return GuardResult(text=reply, guard_triggered=False)
    return GuardResult(
        text=_checked_summary(payloads, closed, verified), guard_triggered=True
    )


def forced_summary(payloads: Sequence[Mapping[str, object]]) -> GuardResult:
    """Summary used when the model does not finish a turn."""
    closed = _fail_closed(payloads)
    return GuardResult(
        text=_checked_summary(payloads, closed, _verified_numbers(payloads)),
        guard_triggered=True,
    )


def _checked_summary(
    payloads: Sequence[Mapping[str, object]],
    closed: bool,
    verified: set[Decimal],
) -> str:
    text = _summary(payloads, closed)
    if _numbers_ok(text, verified) and not (closed and _PHRASE not in text.lower()):
        return text
    if closed:
        return "No reliable conclusion."
    return "Verified bridge context."


def _fail_closed(payloads: Sequence[Mapping[str, object]]) -> bool:
    for payload in payloads:
        sentinel = payload.get("sentinel")
        if isinstance(sentinel, str) and sentinel != "GREEN":
            return True
        if payload.get("status") in _CLOSED_STATUS:
            return True
    return False


def _verified_numbers(payloads: Sequence[Mapping[str, object]]) -> set[Decimal]:
    found: set[Decimal] = set()
    for payload in payloads:
        raw = json.dumps(payload, separators=(",", ":"), sort_keys=True)
        for token in _tokens(_ALLOWLIST.sub(" ", raw)):
            if token.endswith("%"):
                continue
            try:
                found.add(Decimal(token))
            except InvalidOperation:
                continue
    return found


def _numbers_ok(text: str, verified: set[Decimal]) -> bool:
    for token in _tokens(_ALLOWLIST.sub(" ", text)):
        if token.endswith("%"):
            return False
        try:
            value = Decimal(token)
        except InvalidOperation:
            return False
        if value not in verified:
            return False
    return True


def _tokens(text: str) -> list[str]:
    return [match.group(0) for match in _NUMBER.finditer(text)]


def _summary(payloads: Sequence[Mapping[str, object]], closed: bool) -> str:
    lead = "No reliable conclusion." if closed else "Verified bridge context."
    lines = [lead]
    for payload in payloads:
        lines.extend(_digest(payload))
    return " ".join(lines)


def _digest(payload: Mapping[str, object]) -> list[str]:
    lines: list[str] = []
    sentinel = payload.get("sentinel")
    if isinstance(sentinel, str):
        lines.append(f"Sentinel is {sentinel}.")
    status = payload.get("status")
    if isinstance(status, str):
        lines.append(f"Status is {status}.")
    reason = payload.get("reason")
    if isinstance(reason, str) and reason:
        lines.append(f"Reason is {reason}.")
    price = payload.get("spx_price")
    if isinstance(price, str):
        lines.append(f"SPX price is {price}.")
    breakout = payload.get("breakout_state")
    if isinstance(breakout, int) and not isinstance(breakout, bool):
        lines.append(f"Breakout state is {breakout}.")
    novelty = payload.get("ood_novelty")
    if isinstance(novelty, bool):
        word = "true" if novelty else "false"
        lines.append(f"Out-of-distribution novelty is {word}.")
    levels = payload.get("levels")
    if isinstance(levels, dict):
        for key in ("orb_high", "orb_low", "orb_width", "noise_upper", "noise_lower"):
            value = levels.get(key)
            if isinstance(value, str):
                lines.append(f"{key} is {value}.")
        prior = levels.get("prior_day")
        if isinstance(prior, dict):
            for key in ("open", "high", "low", "close", "previous_close"):
                value = prior.get(key)
                if isinstance(value, str):
                    lines.append(f"prior day {key} is {value}.")
        swings = levels.get("swings")
        if isinstance(swings, list):
            for swing in swings:
                if not isinstance(swing, dict):
                    continue
                value = swing.get("value")
                side = swing.get("side")
                if isinstance(value, str) and isinstance(side, str):
                    lines.append(f"{side} swing is {value}.")
    rungs = payload.get("rungs")
    if isinstance(rungs, list):
        for rung in rungs:
            if not isinstance(rung, dict):
                continue
            strike = rung.get("strike")
            market = rung.get("market_price")
            right = rung.get("right")
            if (
                isinstance(strike, str)
                and isinstance(market, str)
                and isinstance(right, str)
            ):
                lines.append(
                    f"{right} strike is {strike} and market price is {market}."
                )
    plan = payload.get("plan")
    if isinstance(plan, dict):
        stop = plan.get("stop_underlying")
        if isinstance(stop, str):
            lines.append(f"Stop underlying is {stop}.")
        band = plan.get("entry_band_underlying")
        if isinstance(band, dict):
            low = band.get("low")
            high = band.get("high")
            if isinstance(low, str) and isinstance(high, str):
                lines.append(f"Entry band is {low} to {high}.")
    return lines


def _forged_command(text: str, commands: Sequence[Mapping[str, object]]) -> bool:
    expected = [dict(item) for item in commands]
    return any(_command_mismatch(obj, expected) for obj in _json_objects(text))


def _command_mismatch(node: object, expected: list[dict[str, object]]) -> bool:
    if isinstance(node, dict):
        if "command" in node and node not in expected:
            return True
        return any(_command_mismatch(value, expected) for value in node.values())
    if isinstance(node, list):
        return any(_command_mismatch(item, expected) for item in node)
    return False


def _json_objects(text: str) -> list[object]:
    found: list[object] = []
    index = 0
    length = len(text)
    while index < length:
        if text[index] != "{":
            index += 1
            continue
        end = _object_end(text, index)
        if end is None:
            break
        try:
            found.append(json.loads(text[index : end + 1]))
        except json.JSONDecodeError:
            pass
        index = end + 1
    return found


def _object_end(text: str, start: int) -> int | None:
    depth = 0
    in_string = False
    escape = False
    for cursor in range(start, len(text)):
        char = text[cursor]
        if in_string:
            if escape:
                escape = False
            elif char == "\\":
                escape = True
            elif char == '"':
                in_string = False
            continue
        if char == '"':
            in_string = True
        elif char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return cursor
    return None

"""Read-only bridge tools and verified chart commands.

Chart JSON matches the cockpit command shape: ``draw_level`` carries a
decimal string and a label, and ``clear_drawings`` carries only its name.
A mark is refused unless the price was returned by a bridge tool in this
turn, the sentinel values seen this turn are GREEN, and novelty was read
as not out of distribution.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from decimal import Decimal
from typing import Protocol

from ceres_bridge.models import (
    HealthResponse,
    SpxStateFrame,
    SpxwLadderResponse,
    SpxwPlanResponse,
)
from ceres_contracts.authority import assert_authority_boundary
from ceres_contracts.contracts import parse_exact_decimal

from .bridge_client import BridgeClientError

_PRICE_KEYS = frozenset(
    {
        "spx_price",
        "orb_high",
        "orb_low",
        "orb_width",
        "noise_upper",
        "noise_lower",
        "open",
        "high",
        "low",
        "close",
        "previous_close",
        "strike",
        "bid",
        "ask",
        "market_price",
        "stop_underlying",
        "premium",
        "spot",
        "forward",
    }
)
_LABEL_NUMBER = re.compile(r"\d+(?:\.\d+)?")


class AssistantError(ValueError):
    """A chart command or tool argument was refused."""


class BridgeReader(Protocol):
    def get_health(self) -> HealthResponse: ...

    def get_spx_state(self) -> SpxStateFrame | None: ...

    def get_ladder(self) -> SpxwLadderResponse: ...

    def get_plan(self) -> SpxwPlanResponse: ...


class ToolSession:
    """One turn of read-only tools. Call ``reset`` before the next question."""

    def __init__(
        self,
        client: BridgeReader,
        environment: Mapping[str, str],
    ) -> None:
        assert_authority_boundary(environment)
        self._client = client
        self.payloads: list[dict[str, object]] = []
        self.commands: list[dict[str, str]] = []
        self._prices: set[Decimal] = set()
        self._price_text: dict[Decimal, str] = {}
        self._sentinels: list[str] = []
        self._saw_novelty = False
        self._ood = False
        self._frame_loaded = False
        self._frame: SpxStateFrame | None = None
        self._reads: dict[str, Callable[[], dict[str, object]]] = {
            "get_data_health": self.get_data_health,
            "get_spx_state": self.get_spx_state,
            "get_levels": self.get_levels,
            "get_breakout_state": self.get_breakout_state,
            "get_spxw_ladder": self.get_spxw_ladder,
            "get_spxw_plan": self.get_spxw_plan,
        }

    def reset(self) -> None:
        self.payloads.clear()
        self.commands.clear()
        self._prices.clear()
        self._price_text.clear()
        self._sentinels.clear()
        self._saw_novelty = False
        self._ood = False
        self._frame_loaded = False
        self._frame = None

    def tool_list(self) -> list[Callable[..., dict[str, object]]]:
        return [
            self.get_data_health,
            self.get_spx_state,
            self.get_levels,
            self.get_breakout_state,
            self.get_spxw_ladder,
            self.get_spxw_plan,
            self.draw_level,
            self.clear_drawings,
        ]

    def get_data_health(self) -> dict[str, object]:
        """Read bridge liveness, sentinel, and watchdog."""
        body = self._client.get_health().model_dump(mode="json")
        return self._record(body)

    def get_spx_state(self) -> dict[str, object]:
        """Read the latest SPX frame from the bridge."""
        frame = self._load_frame()
        if frame is None:
            return self._record({"status": "unavailable"})
        return self._record(frame.model_dump(mode="json"))

    def get_levels(self) -> dict[str, object]:
        """Read verified SPX levels from the bridge frame."""
        frame = self._load_frame()
        if frame is None:
            return self._record({"status": "unavailable"})
        dumped = frame.model_dump(mode="json")
        return self._record(
            {
                "sentinel": dumped["sentinel"],
                "ood_novelty": dumped["ood_novelty"],
                "spx_price": dumped["spx_price"],
                "levels": dumped["levels"],
            }
        )

    def get_breakout_state(self) -> dict[str, object]:
        """Read the breakout code from the bridge frame."""
        frame = self._load_frame()
        if frame is None:
            return self._record({"status": "unavailable"})
        dumped = frame.model_dump(mode="json")
        return self._record(
            {
                "sentinel": dumped["sentinel"],
                "ood_novelty": dumped["ood_novelty"],
                "breakout_state": dumped["breakout_state"],
            }
        )

    def get_spxw_ladder(self) -> dict[str, object]:
        """Read the SPXW ladder from the bridge."""
        body = self._client.get_ladder().model_dump(mode="json")
        return self._record(body)

    def get_spxw_plan(self) -> dict[str, object]:
        """Read the SPXW plan from the bridge."""
        body = self._client.get_plan().model_dump(mode="json")
        return self._record(body)

    def draw_level(self, price: str, label: str | None = None) -> dict[str, str]:
        """Return a draw_level command for one verified bridge price."""
        if not isinstance(price, str):
            raise AssistantError("unverified price")
        try:
            parsed = parse_exact_decimal(price)
        except ValueError as exc:
            raise AssistantError("unverified price") from exc
        blocked = self._chart_block()
        if blocked is not None:
            raise AssistantError(blocked)
        if parsed not in self._prices:
            raise AssistantError("unverified price")
        label_text = self._label(label)
        command = {
            "command": "draw_level",
            "price": self._price_text[parsed],
            "label": label_text,
        }
        self.commands.append(dict(command))
        return command

    def clear_drawings(self) -> dict[str, str]:
        """Return a clear_drawings command. This does not call a broker."""
        command = {"command": "clear_drawings"}
        self.commands.append(dict(command))
        return command

    def dispatch(self, name: str, arguments: Mapping[str, object]) -> dict[str, object]:
        """Run one allowlisted tool. A refusal becomes an error object."""
        try:
            if name == "draw_level":
                raw_price = arguments.get("price")
                raw_label = arguments.get("label")
                if not isinstance(raw_price, str):
                    raise AssistantError("unverified price")
                if raw_label is not None and not isinstance(raw_label, str):
                    raise AssistantError("label is not usable")
                return self.draw_level(raw_price, raw_label)
            if name == "clear_drawings":
                if arguments:
                    raise AssistantError("clear_drawings takes no arguments")
                return self.clear_drawings()
            reader = self._reads.get(name)
            if reader is None:
                return {"error": "unknown tool"}
            if arguments:
                raise AssistantError("this tool takes no arguments")
            return reader()
        except AssistantError as exc:
            return {"error": str(exc)}
        except BridgeClientError:
            return {"error": "bridge read failed"}

    def _load_frame(self) -> SpxStateFrame | None:
        if not self._frame_loaded:
            self._frame = self._client.get_spx_state()
            self._frame_loaded = True
        return self._frame

    def _record(self, payload: dict[str, object]) -> dict[str, object]:
        self.payloads.append(payload)
        sentinel = payload.get("sentinel")
        if isinstance(sentinel, str):
            self._sentinels.append(sentinel)
        novelty = payload.get("ood_novelty")
        if isinstance(novelty, bool):
            self._saw_novelty = True
            self._ood = self._ood or novelty
        self._collect_prices(payload)
        return payload

    def _collect_prices(self, node: object) -> None:
        if isinstance(node, dict):
            swing = node.get("side") in {"high", "low"} and "value" in node
            for key, value in node.items():
                if key in _PRICE_KEYS or (key == "value" and swing):
                    self._remember_price(value)
                if key == "target_ladder_underlying" and isinstance(value, list):
                    for item in value:
                        self._remember_price(item)
                self._collect_prices(value)
        elif isinstance(node, list):
            for item in node:
                self._collect_prices(item)

    def _remember_price(self, value: object) -> None:
        if isinstance(value, bool) or not isinstance(value, str):
            return
        try:
            parsed = parse_exact_decimal(value)
        except ValueError:
            return
        self._prices.add(parsed)
        self._price_text.setdefault(parsed, value)

    def _chart_block(self) -> str | None:
        if not self._sentinels or any(item != "GREEN" for item in self._sentinels):
            return "sentinel is not GREEN"
        if self._ood or not self._saw_novelty:
            return "out-of-distribution novelty"
        return None

    def _label(self, label: str | None) -> str:
        if label is None:
            return ""
        if len(label) > 80 or any(ord(char) < 32 for char in label):
            raise AssistantError("label is not usable")
        for match in _LABEL_NUMBER.finditer(label):
            try:
                parsed = parse_exact_decimal(match.group(0))
            except ValueError as exc:
                raise AssistantError("unverified price") from exc
            if parsed not in self._prices:
                raise AssistantError("unverified price")
        return label

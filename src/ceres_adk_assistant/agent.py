"""ADK factory and local OpenAI-compatible fallback.

Importing this module does not import ``google.adk``. The ADK class is loaded
inside ``build_adk_agent``. Both entry points call ``assert_authority_boundary``
before any tool runs. Vertex AI is selected by ADK when
``GOOGLE_GENAI_USE_ENTERPRISE`` is true. A variable whose name contains KEY,
including ``GOOGLE_API_KEY``, fails that same authority check.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass

from ceres_contracts.authority import assert_authority_boundary

from .bridge_client import (
    DEFAULT_BRIDGE_URL,
    BridgeClient,
    BridgeClientError,
    _positive_timeout,
    transfer,
    validate_llm_url,
)
from .output_guard import apply_output_guard, forced_summary
from .tools import BridgeReader, ToolSession

SYSTEM_INSTRUCTION = """
You are the CERES read-only quant assistant for SPX zero-day context.
Describe only numbers returned by the bridge tools in this turn.
Do not estimate a price, an implied volatility, a Greek, or a contract size.
Do not prepare, submit, send, change, or cancel a broker instruction.
Do not invent a chart price. Chart marks come only from draw_level and clear_drawings.
When a tool reports a sentinel other than GREEN, or a status of abstain or refused,
answer with the sentence "No reliable conclusion" and do not recommend an action.
""".strip()

_MAX_ROUNDS = 8
_MAX_QUESTION = 8_000
LlmTransport = Callable[[str, bytes, float], tuple[int, bytes]]


@dataclass(frozen=True)
class AssistantReply:
    text: str
    guard_triggered: bool
    commands: tuple[dict[str, str], ...]


def _agent_class() -> type:
    try:
        from google.adk.agents import Agent
    except ImportError as exc:
        raise RuntimeError(
            "google-adk is not installed; use LocalLlmAssistant or install google-adk"
        ) from exc
    return Agent


def build_adk_agent(
    *,
    bridge_url: str = DEFAULT_BRIDGE_URL,
    model: str = "gemini-2.5-flash",
    name: str = "ceres_quant_assistant",
    environment: Mapping[str, str] | None = None,
    client: BridgeReader | None = None,
    timeout: float = 5.0,
) -> object:
    """Build a Google ADK agent wired to the read-only bridge tools."""
    env = os.environ if environment is None else environment
    assert_authority_boundary(env)
    reader = client
    if reader is None:
        reader = BridgeClient(bridge_url, timeout=timeout, environment=env)
    session = ToolSession(reader, env)
    agent_cls = _agent_class()
    return agent_cls(
        name=name,
        model=model,
        description="Read-only explainer of verified SPX zero-day bridge numbers.",
        instruction=SYSTEM_INSTRUCTION,
        tools=session.tool_list(),
    )


def root_agent(
    *,
    bridge_url: str = DEFAULT_BRIDGE_URL,
    model: str = "gemini-2.5-flash",
    name: str = "ceres_quant_assistant",
    environment: Mapping[str, str] | None = None,
    client: BridgeReader | None = None,
    timeout: float = 5.0,
) -> object:
    """Factory alias used by ADK loaders that ask for ``root_agent``."""
    return build_adk_agent(
        bridge_url=bridge_url,
        model=model,
        name=name,
        environment=environment,
        client=client,
        timeout=timeout,
    )


def _tool_schema(
    name: str,
    description: str,
    properties: dict[str, object],
    required: list[str],
) -> dict[str, object]:
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            "parameters": {
                "type": "object",
                "properties": properties,
                "additionalProperties": False,
                "required": required,
            },
        },
    }


_STRING = {"type": "string"}
_TOOL_SCHEMAS = (
    _tool_schema("get_data_health", "Read bridge liveness and sentinel.", {}, []),
    _tool_schema("get_spx_state", "Read the SPX frame.", {}, []),
    _tool_schema("get_levels", "Read SPX levels from the bridge frame.", {}, []),
    _tool_schema(
        "get_breakout_state", "Read the breakout code from the bridge frame.", {}, []
    ),
    _tool_schema("get_spxw_ladder", "Read the SPXW ladder from the bridge.", {}, []),
    _tool_schema("get_spxw_plan", "Read the SPXW plan from the bridge.", {}, []),
    _tool_schema(
        "draw_level",
        "Return a chart mark for one verified price.",
        {"price": _STRING, "label": _STRING},
        ["price"],
    ),
    _tool_schema(
        "clear_drawings",
        "Return a chart mark that clears drawings.",
        {},
        [],
    ),
)


class LocalLlmAssistant:
    """OpenAI-compatible local model using the same tools and output guard."""

    def __init__(
        self,
        *,
        bridge_url: str = DEFAULT_BRIDGE_URL,
        llm_url: str | None = None,
        environment: Mapping[str, str] | None = None,
        client: BridgeReader | None = None,
        llm_transport: LlmTransport | None = None,
        model: str = "local",
        timeout: float = 30.0,
        bridge_timeout: float = 5.0,
    ) -> None:
        env = os.environ if environment is None else environment
        assert_authority_boundary(env)
        configured = llm_url if llm_url is not None else env.get("CERES_LOCAL_LLM_URL")
        if not isinstance(configured, str) or not configured:
            raise ValueError("CERES_LOCAL_LLM_URL is required for the local assistant")
        self._llm_url = validate_llm_url(configured)
        self._model = model
        self._timeout = _positive_timeout(timeout)
        self._llm_transport = llm_transport
        reader = client
        if reader is None:
            reader = BridgeClient(bridge_url, timeout=bridge_timeout, environment=env)
        self._session = ToolSession(reader, env)

    def ask(self, question: str) -> AssistantReply:
        if not isinstance(question, str) or not question.strip():
            raise ValueError("question is empty")
        if len(question) > _MAX_QUESTION:
            raise ValueError("question is too long")
        self._session.reset()
        messages: list[dict[str, object]] = [
            {"role": "system", "content": SYSTEM_INSTRUCTION},
            {"role": "user", "content": question},
        ]
        try:
            for _ in range(_MAX_ROUNDS):
                message = self._complete(messages)
                calls = message.get("tool_calls")
                if calls is None:
                    calls = []
                if not isinstance(calls, list):
                    raise BridgeClientError("local model reply was unusable")
                if not calls:
                    content = message.get("content")
                    text = content if isinstance(content, str) else ""
                    guarded = apply_output_guard(
                        text, self._session.payloads, self._session.commands
                    )
                    if guarded.guard_triggered:
                        commands: tuple[dict[str, str], ...] = ()
                    else:
                        commands = tuple(dict(item) for item in self._session.commands)
                    return AssistantReply(
                        text=guarded.text,
                        guard_triggered=guarded.guard_triggered,
                        commands=commands,
                    )
                messages.append(_assistant_message(message))
                for call in calls:
                    if not isinstance(call, dict):
                        raise BridgeClientError("local model reply was unusable")
                    messages.append(self._tool_message(call))
        except BridgeClientError:
            return AssistantReply(
                text="No reliable conclusion.",
                guard_triggered=True,
                commands=(),
            )
        fallback = forced_summary(self._session.payloads)
        return AssistantReply(text=fallback.text, guard_triggered=True, commands=())

    def _complete(self, messages: list[dict[str, object]]) -> dict[str, object]:
        body = json.dumps(
            {
                "model": self._model,
                "messages": messages,
                "tools": list(_TOOL_SCHEMAS),
            }
        ).encode("utf-8")
        url = self._llm_url + "/chat/completions"
        status, raw = self._post(url, body)
        if status != 200:
            raise BridgeClientError("local model request failed")
        try:
            parsed = json.loads(raw)
            message = parsed["choices"][0]["message"]
        except (KeyError, IndexError, TypeError, json.JSONDecodeError) as exc:
            raise BridgeClientError("local model reply was unusable") from exc
        if not isinstance(message, dict):
            raise BridgeClientError("local model reply was unusable")
        return message

    def _post(self, url: str, body: bytes) -> tuple[int, bytes]:
        if self._llm_transport is not None:
            return self._llm_transport(url, body, self._timeout)
        return transfer("POST", url, self._timeout, body)

    def _tool_message(self, call: Mapping[str, object]) -> dict[str, object]:
        function = call.get("function")
        if not isinstance(function, dict):
            payload: dict[str, object] = {"error": "unknown tool"}
        else:
            raw_name = function.get("name")
            name = raw_name if isinstance(raw_name, str) else ""
            raw_args = function.get("arguments", "{}")
            arguments = _arguments(raw_args)
            if arguments is None or not name:
                payload = {"error": "tool arguments were unusable"}
            else:
                payload = self._session.dispatch(name, arguments)
        call_id = call.get("id")
        return {
            "role": "tool",
            "tool_call_id": call_id if isinstance(call_id, str) else "",
            "content": json.dumps(payload),
        }


def _arguments(raw: object) -> dict[str, object] | None:
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str):
        return None
    try:
        parsed = json.loads(raw) if raw else {}
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict):
        return None
    return parsed


def _assistant_message(message: Mapping[str, object]) -> dict[str, object]:
    copied = dict(message)
    copied.setdefault("role", "assistant")
    return copied

# Read-only quant assistant

**PROPOSAL** — `ceres_adk_assistant` explains live SPX 0DTE context. Every
number it publishes comes from the local `ceres_bridge` at
`http://127.0.0.1:8765`. It does not compute option prices, implied
volatility, Greeks, or size. It does not submit, stage, or transmit a
broker instruction, and it never sets `transmit=True`.

Startup calls `ceres_contracts.authority.assert_authority_boundary` on the
process environment, the same check the bridge uses. A credential-like
name fails that check. `GOOGLE_API_KEY` contains `KEY`, so it is refused.
Use Vertex AI application default credentials instead.

This package does not listen. It only sends `GET` to the bridge. The bridge
already binds loopback and applies `LoopbackMiddleware` plus
`assert_loopback_host`. A bridge URL is accepted only for `http` or `https`
on `127.0.0.1`, `localhost`, or `::1`. `0.0.0.0`, LAN addresses, external
hosts, and port `25503` (ThetaTerminal) are refused.

## Setup

Install the locked environment:

```bash
uv sync --locked
```

`google-adk` is not in the lock. Install it only on a machine that will run
the ADK factory. Importing this package does not import `google.adk`.

Vertex AI:

```bash
export GOOGLE_GENAI_USE_ENTERPRISE=TRUE
```

Then use application default credentials. Do not put an API key in the
environment.

Local OpenAI-compatible fallback (Unsloth or another LAN server):

```bash
export CERES_LOCAL_LLM_URL=http://192.168.173.101:8888/v1
```

```python
from ceres_adk_assistant import LocalLlmAssistant

assistant = LocalLlmAssistant()
reply = assistant.ask("What is the verified SPX context?")
```

The local client runs the same read-only tools, chart-command checks, and
output guard. The model URL may be a LAN host. It may not be ThetaTerminal
or the bridge.

ADK:

```python
from ceres_adk_assistant import build_adk_agent, root_agent

agent = build_adk_agent()
# root_agent() is the same factory.
```

## Output guard

The guard keeps a reply only when every number in it appears in this turn's
bridge payloads. `0DTE`, `1m`, `5m`, `15m`, `1h`, `127.0.0.1`, and schema
versions such as `1.0.0` are ignored. A percent is never accepted, so a
confidence percentage cannot pass. Any other invented price, IV, or Greek
is replaced with a plain-English summary of the tool payloads and
`guard_triggered` is set. If the sentinel is not `GREEN`, or a tool status
is `abstain` or `refused`, the reply must say `No reliable conclusion`.

## Chart commands

`draw_level` returns this object only for a price the bridge returned in
the current turn, and only when every sentinel seen in the turn is `GREEN`
and out-of-distribution novelty was read as false:

```json
{"command": "draw_level", "price": "5812.25", "label": "spot"}
```

`price` is the bridge's decimal string. An omitted label is an empty string.

```json
{"command": "clear_drawings"}
```

A guarded reply carries no chart commands.

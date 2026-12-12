"""Generate or verify the checked-in JSON Schema."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pydantic.json_schema import models_json_schema

from ceres_quant.models import QUANT_MODELS
from ceres_replay.models import REPLAY_MODELS
from ceres_sentinel.models import SENTINEL_MODELS

from .contracts import MODEL_TYPES
from .provider_boundary import PROVIDER_ADAPTER_MODELS
from .provider_governance import PROVIDER_GOVERNANCE_MODELS
from .storage_contracts import STORAGE_MODELS

SCHEMA_PATH = (
    Path(__file__).resolve().parents[2] / "schemas" / "ceres-contracts.schema.json"
)


def render_schema() -> str:
    """Render the canonical contract JSON Schema."""
    _, schema = models_json_schema(
        [
            (model, "validation")
            for model in (
                MODEL_TYPES
                + PROVIDER_GOVERNANCE_MODELS
                + PROVIDER_ADAPTER_MODELS
                + STORAGE_MODELS
                + SENTINEL_MODELS
                + REPLAY_MODELS
                + QUANT_MODELS
            )
        ],
        ref_template="#/$defs/{model}",
    )
    schema["$schema"] = "https://json-schema.org/draft/2020-12/schema"
    schema["title"] = (
        "CERES contracts, governance, adapter, storage, Sentinel, replay, "
        "and quant records"
    )
    return json.dumps(schema, indent=2, sort_keys=True) + "\n"


def _main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    rendered = render_schema()
    if args.check:
        if (
            not SCHEMA_PATH.exists()
            or SCHEMA_PATH.read_text(encoding="utf-8") != rendered
        ):
            print(f"Schema drift: {SCHEMA_PATH}")
            return 1
        print(f"Schema is current: {SCHEMA_PATH}")
        return 0
    SCHEMA_PATH.parent.mkdir(parents=True, exist_ok=True)
    SCHEMA_PATH.write_text(rendered, encoding="utf-8")
    print(f"Wrote schema: {SCHEMA_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())

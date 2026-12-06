"""market.ticks.v1 is registered BACKWARD-compatible (P04 step 1). Needs the core stack."""

import json
import os
from pathlib import Path
from typing import Any

import httpx
import pytest

REGISTRY = os.environ.get("TESSERA_SCHEMA_REGISTRY_URL", "http://localhost:8081")
SUBJECT = "market.ticks.v1-value"
AVSC = Path(__file__).resolve().parents[3] / "contracts" / "avro" / "market" / "tick.v1.avsc"


def _up() -> bool:
    try:
        return httpx.get(f"{REGISTRY}/subjects", timeout=3).status_code == 200
    except httpx.HTTPError:
        return False


pytestmark = pytest.mark.skipif(not _up(), reason=f"schema registry not running at {REGISTRY}")


def _compatible(schema: dict[str, Any]) -> bool:
    response = httpx.post(
        f"{REGISTRY}/compatibility/subjects/{SUBJECT}/versions/latest",
        json={"schema": json.dumps(schema)},
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        timeout=10,
    )
    response.raise_for_status()
    return bool(response.json()["is_compatible"])


def test_registered_schema_is_the_contract() -> None:
    latest = httpx.get(f"{REGISTRY}/subjects/{SUBJECT}/versions/latest", timeout=10).json()

    assert json.loads(latest["schema"]) == json.loads(AVSC.read_text())


def test_new_field_with_default_is_compatible_without_default_is_not() -> None:
    schema = json.loads(AVSC.read_text())
    with_default = schema | {
        "fields": [*schema["fields"], {"name": "venue", "type": "string", "default": ""}]
    }
    without = schema | {"fields": [*schema["fields"], {"name": "venue", "type": "string"}]}

    assert _compatible(with_default) is True
    assert _compatible(without) is False  # old records could not be read with the new schema

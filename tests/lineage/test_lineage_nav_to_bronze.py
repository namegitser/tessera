"""P06 step 16: column-level lineage reaches from the NAV mart back to bronze (blueprint §7.5).

Needs Marquez (obs profile) holding the lineage of at least one full eod_close run with Spark
emitting OpenLineage (TESSERA_OPENLINEAGE_URL): `TESSERA_MARQUEZ_URL=http://localhost:5000 uv run
pytest tests/lineage`. Skipped otherwise. Dataset names come from the Spark agent (storage paths or
catalog names), so nodes are matched by table name.
"""

import os
from urllib.parse import quote

import httpx
import pytest

MARQUEZ = os.environ.get("TESSERA_MARQUEZ_URL")
pytestmark = pytest.mark.skipif(not MARQUEZ, reason="needs Marquez with a close's lineage")


def _dataset_node(name: str) -> str:
    """The node id of the first dataset whose name contains `name`. Search is off locally, so walk
    the namespaces (Iceberg tables live under s3://warehouse, e.g. ops_mart/fact_nav_daily)."""
    namespaces = httpx.get(f"{MARQUEZ}/api/v1/namespaces", timeout=30).json()["namespaces"]
    for ns in namespaces:
        listed = httpx.get(
            f"{MARQUEZ}/api/v1/namespaces/{quote(ns['name'], safe='')}/datasets",
            params={"limit": 1000},
            timeout=30,
        ).json()["datasets"]
        for dataset in listed:
            if name in dataset["name"]:
                return f"dataset:{ns['name']}:{dataset['name']}"
    raise AssertionError(f"{name} is not in Marquez: run a close with lineage enabled first")


def test_nav_mart_is_downstream_of_vendor_prices_and_trades() -> None:
    graph = httpx.get(
        f"{MARQUEZ}/api/v1/lineage",
        params={"nodeId": _dataset_node("fact_nav_daily"), "depth": 30},
        timeout=60,
    ).json()["graph"]
    names = " ".join(node["id"] for node in graph)
    assert "vendor_prices_us" in names
    assert "trades_raw" in names

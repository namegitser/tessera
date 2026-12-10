"""Superset dashboards obey entitlements (P12 step 6). Live: needs Superset + Trino; skipped in CI.

Runs the same chart query as Meera, then Sara, then Daniel. Also the regression for the leak found
on 2026-12-07: a shared results cache served Meera's cached rows to Sara (now: no data cache).
"""

import socket
from typing import Any

import httpx
import pytest
from dotenv import dotenv_values


def _up(port: int) -> bool:
    try:
        socket.create_connection(("localhost", port), timeout=0.5).close()
        return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(
    not (_up(8088) and _up(8085)), reason="needs Superset (:8088) and Trino (:8085)"
)


def count_as(user: str, table: str) -> Any:
    c = httpx.Client(base_url="http://localhost:8088", timeout=60)
    pw = dotenv_values(".env")["TESSERA_SUPERSET_ADMIN_PASSWORD"]
    c.headers["Authorization"] = (
        "Bearer "
        + c.post(
            "/api/v1/security/login", json={"username": user, "password": pw, "provider": "db"}
        ).json()["access_token"]
    )
    ds = {r["table_name"]: r["id"] for r in c.get("/api/v1/dataset/").json()["result"]}
    body = {
        "datasource": {"id": ds[table], "type": "table"},
        "result_format": "json",
        "result_type": "full",
        "queries": [
            {"metrics": [{"expressionType": "SQL", "sqlExpression": "count(*)", "label": "n"}]}
        ],
    }
    r = c.post("/api/v1/chart/data", json=body)
    r.raise_for_status()
    return r.json()["result"][0]["data"][0]["n"]


def test_superset_user_sees_only_entitled_books() -> None:
    meera = count_as("meera", "v_break_ageing")  # first: would warm a shared cache
    assert count_as("sara", "v_nav_control") == 0  # NAV is fund-level; Sara has one book
    assert count_as("daniel", "v_break_ageing") == 0  # no credit breaks
    assert count_as("meera", "v_break_ageing") == meera


@pytest.mark.parametrize(
    "table", ["v_pipeline_runs", "v_ai_ops_daily", "v_eval_scores", "v_review_outcomes"]
)
def test_operations_datasets_serve_entitled_users(table: str) -> None:
    """P12 leftovers: data and AI operations dashboards read live views through impersonation."""
    assert count_as("meera", table) > 0

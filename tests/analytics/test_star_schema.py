"""ops_mart is a clean star (P12 steps 1, 4, 6). Live: needs Trino (edge profile); skipped in CI.

PROFILES=core,edge make up && make dims && make trino-views && uv run pytest -q tests/analytics
"""

import socket
from decimal import Decimal
from typing import Any

import pytest


def _trino_up() -> bool:
    try:
        socket.create_connection(("localhost", 8085), timeout=0.5).close()
        return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(not _trino_up(), reason="needs Trino (edge profile) on :8085")
GRAIN = {  # table -> the columns one row is keyed by (P12 "The ops_mart star schema")
    "ops_mart.fact_nav_daily": ["business_date", "fund_id", "share_class_id"],
    "ops_mart.fact_position_daily": ["business_date", "book_id", "security_id"],
    "ops_mart.fact_break": ["business_date", "break_id"],
    "ops_mart.fact_unapplied_corp_actions": ["business_date", "ca_id", "book_id"],
    "ops_mart.dim_date": ["date_key"],
    "ops_mart.dim_book": ["book_id"],
    "ops_mart.dim_fund": ["fund_id"],
    "ops_mart.dim_share_class": ["share_class_id"],
    "ops_mart.dim_counterparty": ["counterparty_id"],
}


def q(user: str, sql: str) -> list[tuple[Any, ...]]:
    from tessera_core.queries.backend import TrinoBackend

    return [tuple(r) for r in TrinoBackend(user).select(sql)[1]]


@pytest.mark.parametrize(("table", "grain"), GRAIN.items())
def test_star_schema_grain(table: str, grain: list[str]) -> None:
    cols = ", ".join(grain)
    [(rows, distinct)] = q(
        "admin",
        f"SELECT count(*), (SELECT count(*) FROM (SELECT DISTINCT {cols} "  # noqa: S608
        f"FROM iceberg.{table})) FROM iceberg.{table}",
    )
    assert rows == distinct, f"{table}: {rows} rows but {distinct} distinct {grain}"


def test_dashboard_user_sees_only_entitled_books() -> None:
    """The view filters by current_user: what Superset's impersonated user gets."""
    daniel = {
        r[0] for r in q("daniel", "SELECT DISTINCT book_id FROM iceberg.risk_mart.v_exposure_daily")
    }
    assert daniel <= {"TSR-PCRD"}
    assert q("daniel", "SELECT count(*) FROM iceberg.ops_mart.v_nav_control") == [(0,)]
    assert q(
        "sara", "SELECT count(*) FROM iceberg.ops_mart.v_break_ageing WHERE book_id <> 'TSR-USLS'"
    ) == [(0,)]


def test_exposure_dashboard_golden_numbers() -> None:
    """Domain 22.7: equity gross = 138,000 + 23,905.33 + |-23,500| = 185,405.33, net 138,405.33."""
    rows = q(
        "admin",
        "SELECT sum(gross_mv_base), sum(market_value_base) FROM iceberg.risk_mart.v_exposure_daily"
        " WHERE business_date = DATE '2026-03-16' AND asset_class = 'EQUITY'",
    )
    if rows[0][0] is None:
        pytest.skip("golden day not loaded (make golden): no equity exposures on 2026-03-16")
    assert rows[0] == (Decimal("185405.33"), Decimal("138405.33"))

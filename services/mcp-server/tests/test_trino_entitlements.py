"""Entitlement matrix on the live Trino path (P11 step 1, SQL half). Skipped without Trino (CI).

    PROFILES=core,edge make up && make trino-views && make sync-roles && make mcp-test

Invariants rather than fixed counts (live data changes day to day): each user's rows stay inside
their grants, Meera (whole fund) sees exactly what the table holds, and base tables are denied.
"""

import socket
from datetime import date
from typing import Any

import pytest

from tessera_core.entitlements import Caller
from tessera_core.queries import list_breaks, run_stress_test
from tessera_core.queries.sql import query_data


def _trino_up() -> bool:
    try:
        socket.create_connection(("localhost", 8085), timeout=0.5).close()
        return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(not _trino_up(), reason="needs Trino (edge profile) on :8085")
MEERA = Caller("meera", frozenset({("TSR-MASTER", None)}))
SARA = Caller("sara", frozenset({("TSR-MASTER", "TSR-USLS")}))
DANIEL = Caller("daniel", frozenset({("TSR-MASTER", "TSR-PCRD")}))


def backend(user: str) -> Any:
    from tessera_core.queries.backend import TrinoBackend

    return TrinoBackend(user)


def admin_count(table: str, where: str = "TRUE") -> int:
    sql = f"SELECT count(*) FROM iceberg.{table} WHERE {where}"  # noqa: S608 (test constants)
    return int(backend("admin").select(sql)[1][0][0])


def test_users_cannot_read_base_tables() -> None:
    from trino.exceptions import TrinoUserError

    with pytest.raises(TrinoUserError, match="Access Denied"):
        backend("sara").select("SELECT count(*) FROM iceberg.recon.breaks")
    with pytest.raises(TrinoUserError, match="Access Denied"):
        backend("meera").select("SELECT * FROM postgresql.security.user_entitlements")


@pytest.mark.parametrize(("caller", "books"), [(SARA, {"TSR-USLS"}), (DANIEL, {"TSR-PCRD"})])
def test_view_rows_stay_inside_grants(caller: Caller, books: set[str]) -> None:
    rows = query_data(caller, backend(caller.sub), "SELECT book_id FROM agent_views.breaks")["rows"]
    assert {r["book_id"] for r in rows} <= books
    stress = query_data(
        caller, backend(caller.sub), "SELECT book_id FROM agent_views.stress_results"
    )
    assert {r["book_id"] for r in stress["rows"]} <= books  # FUND-level rows need a fund grant
    nav = query_data(caller, backend(caller.sub), "SELECT count(*) AS n FROM agent_views.nav_daily")
    assert nav["rows"] == [{"n": 0}]


def test_whole_fund_grant_sees_everything() -> None:
    n = query_data(MEERA, backend("meera"), "SELECT count(*) AS n FROM agent_views.breaks")["rows"]
    assert n == [{"n": admin_count("recon.breaks")}]
    assert list_breaks(MEERA, backend("meera"))["total_rows"] == admin_count(
        "recon.breaks", "business_date = (SELECT max(business_date) FROM iceberg.recon.breaks)"
    )


def test_service_layer_and_trino_agree_for_daniel() -> None:
    """Both enforcement points pass the same rows: Daniel's PCRD stress run via the tool."""
    out = run_stress_test(DANIEL, backend("daniel"), "TSR-PCRD", date(2026, 3, 17))
    assert out["total_rows"] == admin_count(
        "risk_mart.stress_results", "book_id = 'TSR-PCRD' AND business_date = DATE '2026-03-17'"
    )

"""query_data: caller-supplied SQL over allow-listed views (P11 deep dive §4).

1. The guard (sqlglot): exactly one statement, SELECT only, every table an allow-listed
   agent_views name; CTE names are resolved first (they are not tables). The query is wrapped
   in a LIMIT of MAX_ROWS + 1 so we know if it was truncated.
2. Containment: each view is materialised for THIS caller from its base table with only the
   rows the caller may see, inside a fresh in-memory DuckDB. Even a guard bypass can name only
   those views, and they only hold entitled rows. Session 1's Trino backend gives the same
   guarantee with row filters and SELECT-only grants on agent_views.
"""

from typing import Any

import duckdb
import pyarrow as pa  # type: ignore[import-untyped]  # no official stubs
import sqlglot
from sqlglot import exp

from tessera_core.entitlements import Caller
from tessera_core.queries import jsonable, row_allowed
from tessera_core.queries.backend import Backend
from tessera_core.telemetry import traced

MAX_ROWS = 1000
VIEWS = {  # agent_views name -> base table (the semantic catalog describes each)
    "agent_views.nav_daily": "ops_mart.fact_nav_daily",
    "agent_views.breaks": "recon.breaks",
    "agent_views.positions_daily": "risk_mart.exposures_daily",
    "agent_views.pnl_attribution": "accounting.pnl_attribution",
    "agent_views.var_results": "risk_mart.var_results",
    "agent_views.stress_results": "risk_mart.stress_results",
}


class SqlRejectedError(ValueError):
    pass


class QueryFailedError(ValueError):
    """The guarded SQL ran but the engine refused it (unknown column, type error, timeout).
    One error type whatever the engine (DuckDB locally, Trino live), so callers can repair or
    report it instead of crashing."""


def guard(sql: str, dialect: str = "duckdb") -> tuple[str, list[str]]:
    try:
        stmts = [s for s in sqlglot.parse(sql, read=dialect) if s is not None]
    except sqlglot.errors.ParseError as e:
        raise SqlRejectedError(f"not valid SQL: {str(e).splitlines()[0]}") from e
    if len(stmts) != 1:
        raise SqlRejectedError("exactly one statement")
    stmt = stmts[0]
    if not isinstance(stmt, exp.Select | exp.Union):
        raise SqlRejectedError("only SELECT")
    ctes = {c.alias_or_name.lower() for c in stmt.find_all(exp.CTE)}
    used = set()
    for t in stmt.find_all(exp.Table):
        name = f"{t.db}.{t.name}".lower() if t.db else t.name.lower()
        if name in ctes:
            continue
        if name not in VIEWS:
            raise SqlRejectedError(
                f"{name} is not an allow-listed view; use one of {', '.join(sorted(VIEWS))}"
            )
        used.add(name)
    inner = stmt.sql(dialect=dialect)  # re-rendered from the parsed tree, never the raw text
    return f"SELECT * FROM ({inner}) AS q LIMIT {MAX_ROWS + 1}", sorted(used)  # noqa: S608


@traced("queries.query_data")
def query_data(caller: Caller, b: Backend, sql: str) -> dict[str, Any]:
    if hasattr(b, "select"):  # TrinoBackend: the SQL runs in Trino as the user, over the real views
        wrapped, views = guard(sql, "trino")
        try:
            cols, raw = b.select(wrapped)
        except Exception as e:  # noqa: BLE001 (engine-specific errors, normalised)
            raise QueryFailedError(f"query failed: {str(e).splitlines()[0]}") from e
        rows = [dict(zip(cols, (jsonable(v) for v in r), strict=True)) for r in raw]
        return _out(rows, sql, views)
    wrapped, views = guard(sql)
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE SCHEMA agent_views")
        for view in views:
            base = b.arrow(VIEWS[view])
            keep = [i for i, r in enumerate(base.to_pylist()) if row_allowed(caller, r)]
            con.register("entitled_rows", base.take(pa.array(keep, type=pa.int64())))
            con.execute(f"CREATE TABLE {view} AS SELECT * FROM entitled_rows")  # noqa: S608 (allow-listed name)
            con.unregister("entitled_rows")
        con.execute(
            "SET enable_external_access = false"
        )  # no files, URLs or extensions from here on
        try:
            cur = con.execute(wrapped)
        except duckdb.Error as e:
            raise QueryFailedError(f"query failed: {str(e).splitlines()[0]}") from e
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, (jsonable(v) for v in r), strict=True)) for r in cur.fetchall()]
    finally:
        con.close()
    return _out(rows, sql, views)


def _out(rows: list[dict[str, Any]], sql: str, views: list[str]) -> dict[str, Any]:
    return {
        "rows": rows[:MAX_ROWS],
        "row_count": min(len(rows), MAX_ROWS),
        "truncated": len(rows) > MAX_ROWS,
        "sql": sql,
        "views": views,
    }

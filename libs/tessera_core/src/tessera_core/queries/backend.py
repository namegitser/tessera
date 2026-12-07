"""Where tessera_core.queries reads rows from (P11 deep dive §2).

IcebergBackend reads gold/silver tables through the Iceberg REST catalog with pyiceberg (local,
no query engine). Phase 11 session 1 swaps in a Trino backend that runs as the calling user over
the entitlement-filtered agent_views; the service layer above does not change. MemoryBackend
holds rows in dicts for specs.
"""

from typing import Any, Protocol

import pyarrow as pa  # type: ignore[import-untyped]  # no official stubs


class Backend(Protocol):
    def scan(self, table: str, **equals: Any) -> list[dict[str, Any]]: ...
    def arrow(self, table: str) -> pa.Table: ...


class MemoryBackend:
    def __init__(self, tables: dict[str, list[dict[str, Any]]]) -> None:
        self.tables = tables

    def scan(self, table: str, **equals: Any) -> list[dict[str, Any]]:
        rows = self.tables.get(table, [])
        return [r for r in rows if all(r.get(k) == v for k, v in equals.items())]

    def arrow(self, table: str) -> pa.Table:
        return pa.Table.from_pylist(self.tables.get(table, []))


class IcebergBackend:  # pragma: no cover (live catalog; exercised by `make mcp-smoke`)
    def __init__(self) -> None:
        from pyiceberg.catalog.rest import RestCatalog

        from tessera_core.settings import Settings

        s = Settings()
        self.catalog = RestCatalog(
            "tessera",
            uri=s.iceberg_rest_uri,
            **{
                "s3.endpoint": s.s3_endpoint,
                "s3.access-key-id": s.s3_access_key.get_secret_value(),
                "s3.secret-access-key": s.s3_secret_key.get_secret_value(),
                "s3.region": s.s3_region,
                "s3.path-style-access": "true",
            },
        )

    def scan(self, table: str, **equals: Any) -> list[dict[str, Any]]:
        from pyiceberg.exceptions import NoSuchTableError
        from pyiceberg.expressions import AlwaysTrue, And, EqualTo

        try:
            table_ = self.catalog.load_table(table)
        except NoSuchTableError:
            return []  # not created yet (e.g. credit tables before the first posting): no rows
        expr: Any = AlwaysTrue()
        for k, v in equals.items():
            expr = And(expr, EqualTo(term=k, value=v))
        rows: list[dict[str, Any]] = table_.scan(row_filter=expr).to_arrow().to_pylist()
        return rows

    def arrow(self, table: str) -> pa.Table:
        return self.catalog.load_table(table).scan().to_arrow()


# base table -> the agent_views view a user may read instead (infra/docker/trino/agent_views.sql)
VIEW_OF = {
    "ops_mart.fact_nav_daily": "nav_daily",
    "recon.breaks": "breaks",
    "risk_mart.exposures_daily": "positions_daily",
    "accounting.pnl_attribution": "pnl_attribution",
    "risk_mart.var_results": "var_results",
    "risk_mart.stress_results": "stress_results",
    "credit.loan_events": "loan_events",
    "credit.rate_resets": "rate_resets",
}


class TrinoBackend:  # live Trino; select() is specced with a fake connection
    """Reads as the calling user, through agent_views only. Trino enforces twice on its own:
    rules.json lets users SELECT only agent_views, and each view keeps only the rows the user's
    entitlements allow. Locally Trino is unauthenticated (laptop only), so `user` is trusted."""

    def __init__(self, user: str, host: str = "localhost", port: int = 8085) -> None:
        import trino

        self.conn = trino.dbapi.connect(  # type: ignore[no-untyped-call]
            host=host,
            port=port,
            user=user,
            catalog="iceberg",
            schema="agent_views",
            session_properties={"query_max_execution_time": "30s"},
        )

    def select(
        self, sql: str, params: list[Any] | None = None
    ) -> tuple[list[str], list[tuple[Any, ...]]]:
        """Run as the user; the span records Trino's query_id, the SQL carries the trace id."""
        from tessera_core.telemetry import tag_sql, tracer

        with tracer.start_as_current_span("trino.query") as span:
            span.set_attribute("db.system", "trino")
            cur = self.conn.cursor()
            cur.execute(tag_sql(sql), params or [])
            rows = cur.fetchall()
            span.set_attribute("trino.query_id", str(cur.query_id))
            span.set_attribute("db.rows", len(rows))
            return [d[0] for d in cur.description], rows

    def scan(self, table: str, **equals: Any) -> list[dict[str, Any]]:
        from trino.exceptions import TrinoUserError

        view = VIEW_OF[table]
        where = " AND ".join(f"{k} = ?" for k in equals) or "TRUE"
        try:
            cols, rows = self.select(
                f"SELECT * FROM agent_views.{view} WHERE {where}",  # noqa: S608
                list(equals.values()),
            )
        except TrinoUserError as e:
            if e.error_name == "TABLE_NOT_FOUND":
                return []  # base table not created yet, so its view was not either: no rows
            raise
        return [dict(zip(cols, r, strict=True)) for r in rows]

    def arrow(self, table: str) -> pa.Table:
        raise NotImplementedError("query_data runs its SQL in Trino directly (TrinoBackend.select)")

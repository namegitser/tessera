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

"""YAML contracts (contracts/tables, contracts/sources) and the Iceberg tables they define.

    make create-tables      # = uv run python -m spark_jobs.common.contracts (idempotent)

A table contract lists its columns; `layer: bronze` adds the bronze metadata columns and the
partition spec from docs/conventions.md, so those are written once, not per table.
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as func

# docs/conventions.md "Bronze tables" (decision #68: physical _ingest_date, identity partitions).
BRONZE_METADATA: tuple[tuple[str, str, bool, str], ...] = (
    ("_ingest_id", "string", False, "sha256(source | checksum): one per landed file"),
    ("_source", "string", False, "source system, e.g. fred.sofr"),
    ("_file_name", "string", True, "landing key, or topic/partition/offset for Kafka"),
    ("_received_at", "timestamp", False, "UTC: when the platform received it (knowledge time)"),
    ("_business_date", "date", False, "business date the data describes"),
    ("_schema_version", "int", False, "source contract layout version"),
    ("_ingest_date", "date", False, "UTC date of _received_at (tessera_core.bronze.ingest_date)"),
)
BRONZE_PARTITIONS = ("_source", "_ingest_date")
# Bronze is never targeted by row-level operations, so it never has delete files (alert if so).
BRONZE_PROPERTIES = {
    "write.delete.mode": "copy-on-write",
    "write.update.mode": "copy-on-write",
    "write.merge.mode": "copy-on-write",
}


@dataclass(frozen=True)
class SourceContract:
    """One inbound source: how its bytes are parsed and which bronze table they land in."""

    source: str
    schema_version: int
    format: str
    bronze_table: str
    columns: tuple[str, ...]
    required: tuple[str, ...]
    options: dict[str, str]  # format-specific settings, e.g. series_id, url, api_key_env


def load_source_contract(path: Path) -> SourceContract:
    raw: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    known = {"source", "schema_version", "format", "bronze_table", "columns", "required"}
    return SourceContract(
        source=raw["source"],
        schema_version=int(raw["schema_version"]),
        format=raw["format"],
        bronze_table=raw["bronze_table"],
        columns=tuple(raw["columns"]),
        required=tuple(raw.get("required", raw["columns"])),
        options={k: str(v) for k, v in raw.items() if k not in known},
    )


def contract_columns(contract: dict[str, Any]) -> list[tuple[str, str, bool, str]]:
    """(name, type, nullable, doc) of every column the table has, bronze metadata included."""
    columns = list(BRONZE_METADATA) if contract["layer"] == "bronze" else []
    for c in contract["columns"]:
        columns.append((c["name"], c["type"], bool(c.get("nullable", True)), str(c.get("doc", ""))))
    return columns


def frame_problems(df: DataFrame, contract: dict[str, Any]) -> list[str]:
    """The runtime half of the contract validator (P06 deep dive §10; the PUBLISH gate): the
    slice's columns, types, NOT NULL columns and `allowed` values against its contract."""
    expected = {name: (type_, nullable) for name, type_, nullable, _ in contract_columns(contract)}
    actual = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    problems = [f"missing column {c}" for c in expected if c not in actual]
    problems += [f"unexpected column {c}" for c in actual if c not in expected]
    for c, (type_, nullable) in expected.items():
        if c not in actual:
            continue
        if actual[c] != type_:
            problems.append(f"column {c}: type {actual[c]}, contract says {type_}")
        if not nullable and (nulls := df.where(func.col(c).isNull()).count()):
            problems.append(f"{c}: {nulls} null(s) in a NOT NULL column")
    for spec in contract["columns"]:
        if "allowed" in spec and spec["name"] in actual:
            outside = df.where(~func.col(spec["name"]).isin(*spec["allowed"]))
            if n := outside.count():
                values = outside.select(spec["name"]).limit(5).collect()
                sample = sorted({str(r[0]) for r in values})
                problems.append(f"{spec['name']}: {n} value(s) outside allowed, e.g. {sample}")
    return problems


def table_ddl(contract: dict[str, Any]) -> str:
    """CREATE TABLE IF NOT EXISTS statement for one table contract."""
    columns = contract_columns(contract)
    partitions: list[str] = list(contract.get("partitioned_by", []))
    properties = {"format-version": "2"}
    if contract["layer"] == "bronze":
        partitions = list(BRONZE_PARTITIONS)
        properties |= BRONZE_PROPERTIES
    properties |= {
        k: str(v) for k, v in contract.get("properties", {}).items()
    }  # e.g. merge-on-read
    cols = ",\n  ".join(
        f"{name} {type_}{'' if nullable else ' NOT NULL'}"
        + (f" COMMENT '{_quote(doc)}'" if doc else "")
        for name, type_, nullable, doc in columns
    )
    props = ", ".join(f"'{k}'='{v}'" for k, v in sorted(properties.items()))
    parts = f"\nPARTITIONED BY ({', '.join(partitions)})" if partitions else ""
    return (
        f"CREATE TABLE IF NOT EXISTS {contract['table']} (\n  {cols}\n) USING iceberg{parts}\n"
        f"TBLPROPERTIES ({props})"
    )


def add_missing_columns(spark: SparkSession, contract: dict[str, Any]) -> list[str]:
    """Additive evolution of a table created from an older contract: new NULLABLE columns are added
    (a non-breaking change); a new NOT NULL column is refused, because old rows would violate it
    (a breaking change bumps the major version and gets a new table)."""
    existing = {f.name for f in spark.table(contract["table"]).schema.fields}
    added = []
    for name, type_, nullable, doc in contract_columns(contract):
        if name in existing:
            continue
        if not nullable:
            raise ValueError(
                f"{contract['table']}.{name}: a new NOT NULL column is a breaking change"
            )
        spark.sql(
            f"ALTER TABLE {contract['table']} ADD COLUMNS ({name} {type_} COMMENT '{_quote(doc)}')"
        )
        added.append(name)
    return added


def create_tables(spark: SparkSession, tables_dir: Path) -> list[str]:
    """CREATE TABLE IF NOT EXISTS for every contract in `tables_dir`; returns the table names."""
    names = []
    for path in sorted(tables_dir.glob("*.yaml")):
        contract: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
        namespace = contract["table"].rsplit(".", 1)[0]
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        spark.sql(table_ddl(contract))
        add_missing_columns(spark, contract)
        if contract.get("properties"):  # also on tables created before the property existed
            props = ", ".join(f"'{k}'='{v}'" for k, v in sorted(contract["properties"].items()))
            spark.sql(f"ALTER TABLE {contract['table']} SET TBLPROPERTIES ({props})")
        if contract.get("sort_by"):  # blueprint §5.7; re-applying the same order is a no-op
            columns = ", ".join(contract["sort_by"])
            spark.sql(f"ALTER TABLE {contract['table']} WRITE ORDERED BY {columns}")
        names.append(contract["table"])
    return names


def _quote(text: str) -> str:
    return text.replace("\\", "\\\\").replace("'", "\\'")


def main() -> None:
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    spark = build_session(Settings(), "create_tables")
    repo = Path(__file__).resolve().parents[3]
    for name in create_tables(spark, repo / "contracts" / "tables"):
        print(f"ok  {name}")


if __name__ == "__main__":
    main()

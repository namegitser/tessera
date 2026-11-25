# 0002. Apache Iceberg over Delta Lake and Hudi

Status: Accepted · Date: 2026-11-25

## Context
The lakehouse stores everything from raw bronze to consumer-shaped gold. Four engines must
read and write the same tables: Spark (batch), Flink (streaming), Athena/Trino (SQL) and
Snowflake (investor sharing). Tables need snapshots for debugging, schema evolution without
rewrites, and safe concurrent writes (blueprint §5.1).

## Decision
We will use Apache Iceberg (format version 2) as the table format, with a REST catalog
locally (Apache's reference server backed by Postgres) and the AWS Glue Data Catalog in the
cloud. Code addresses tables as `tessera.<namespace>.<table>`; only catalog configuration
differs between environments.

## Alternatives considered
- **Delta Lake.** Mature and fast, with time travel, but strongest on Databricks. Athena and
  Snowflake read it through UniForm or connectors rather than natively, and partition
  evolution is limited. For a stack that is deliberately not Databricks, Iceberg needs fewer
  bridges.
- **Apache Hudi.** Good upsert and incremental-pull support on Spark and Flink, but weaker
  native support in Athena and Snowflake, and not named in the target employer's postings.
- **Plain Parquet folders (Hive-style).** No atomic commits: concurrent writers corrupt each
  other, readers can see half-written folders, and there is no snapshot history.

## Consequences
- Every engine reads the same table without conversion; snapshots give time travel for
  debugging, and the metadata tree lets queries skip files using partition and column
  bounds.
- Hidden partitioning (`months(trade_date)`) and partition evolution change layout without
  rewriting data (bronze uses an explicit `_ingest_date` column instead, decision #68).
- A catalog service is now critical infrastructure: its pointers must be durable (Postgres
  backend, restart-tested in P00).
- Maintenance is our job: compaction, snapshot expiry and orphan-file cleanup (weekly DAG,
  Phase 06).

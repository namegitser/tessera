# pipelines/: rules for coding agents

Python extractors, PySpark jobs, data-quality suites and (from Phase 06) Airflow DAG code.
Root `AGENTS.md` applies too.

## Contracts it must honour
- Table layouts in `contracts/tables/`, inbound sources in `contracts/sources/`; bronze metadata
  columns and partitioning in `docs/conventions.md` (`_ingest_date` only from
  `tessera_core.bronze.ingest_date`, decision #68).
- Bronze is append-only. Silver correctable facts are bitemporal
  (`valid_from/to`, `known_from/to`). The knowledge cut-off is k(D) = D+1 07:00 IST (ADR 0013).

## Rules
- **Every batch source has one shape:** fetch -> land raw bytes verbatim -> register in
  `meta.ingestion_manifest` -> load bronze -> validate structure (blueprint §4.4). Extractors only
  fetch and land; the Spark loader owns the manifest.
- **Bronze writes are insert-only `MERGE` on `_ingest_id`** (`WHEN NOT MATCHED THEN INSERT` only).
  Never `UPDATE`, `DELETE`, `MERGE … WHEN MATCHED`, or a partition overwrite against `bronze.*`:
  a re-run must insert nothing, and nothing in bronze is ever removed.
- `_ingest_id = sha256(source | checksum)`: the same bytes always get the same id.
- Bronze stores source values **as strings**, by explicit column name from the source contract;
  silver casts. Never infer schemas.
- **Silver writes are `MERGE`s keyed on the business key and version**; a correction closes the
  old version's `known_to` instead of overwriting it. Derived snapshot tables (gold, from P03)
  may overwrite only their own `business_date` partition.
- **Never use `current_timestamp()` or the wall clock for `known_from`**: it comes from bronze
  `_received_at`, so re-runs produce identical rows.
- Money columns are `DECIMAL(38,10)`; never cast to double, never `float()` in Python.
- Spark runs on JDK 17 (`make` targets and CI set `JAVA_HOME`); code stays Python
  3.11-compatible (decision #121).
- Airflow never enters the uv workspace: DAGs only trigger jobs (decision #27).
- Logic lives in testable Python functions; Spark entry points stay thin.

## Commands
`make hello-iceberg` · `make create-tables` · `make ingest SOURCE=fred.sofr DATE=2026-03-16` ·
`make test` (sets JAVA_HOME for the Spark specs) · `uv run mypy libs`

## Definition of done
Root definition, plus: the job is re-run for the same date in a test and produces identical
output (bronze row counts, manifest rows, silver versions).

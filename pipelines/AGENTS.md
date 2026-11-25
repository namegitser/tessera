# pipelines/: rules for coding agents

PySpark jobs, data-quality suites and (from Phase 06) Airflow DAG code. Root `AGENTS.md`
applies too.

## Contracts it must honour
- Table layouts in `contracts/`; bronze metadata columns and partitioning in
  `docs/conventions.md` (`_ingest_date` only from `tessera_core.bronze.ingest_date`).
- Bronze is append-only. Silver correctable facts are bitemporal
  (`valid_from/to`, `known_from/to`).

## Rules
- Every job takes `--business-date` and overwrites **only that partition**
  (`.overwrite(business_date = d)`, never dynamic `overwritePartitions()`), so re-runs and
  backfills are safe.
- Money columns are `DECIMAL(38,10)`; never cast to double, never `float()` in Python.
- Spark runs on JDK 17 (`make` targets set `JAVA_HOME`); code stays Python 3.11-compatible.
- Airflow never enters the uv workspace: DAGs only trigger jobs (decision #27).
- Logic lives in testable Python functions; Spark entry points stay thin.

## Commands
`make hello-iceberg` · `uv run pytest tests/unit` · `uv run mypy libs`

## Definition of done
Root definition, plus: the job is re-run for the same date in a test and produces identical
output.

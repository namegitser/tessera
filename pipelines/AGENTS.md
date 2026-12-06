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
- `_ingest_id = sha256(source | checksum)`: the same bytes always get the same id. Kafka is the
  exception: one row per record, keyed on (topic, partition, offset), `_ingest_id` = sha256 of
  those; start offsets come from the bronze table itself (`kafka_trades_to_bronze.py`).
- **A large file never sits in memory whole** (N-PORT): stream it (lxml `iterparse`, clear each
  element), write rows to a temporary Parquet file in batches, and pass `load_bronze.load_file`
  a `parse` that returns a frame over it. Small vendor files may use `load_landed_file`.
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
- **Watch SQL NULL logic in boolean columns**: `False OR NULL` is NULL and `NOT NULL` is NULL, so a
  left-join flag must be `coalesce(flag, false)` before it feeds a CASE (a real P02 bug).
- **Freeze a staged batch before MERGEs that change its inputs** (`localCheckpoint(eager=True)`):
  a DataFrame re-reads its source tables each time it is used.
- Trades: consumers must filter on knowledge time (`is_current` or `bitemporal.as_of`), never sum
  all versions (ADR 0005). Contract changes: `tessera_core.contracts_compat` runs in CI.
- **A module with a Python UDF must not run its job as `__main__`**: Spark pickles the UDF's
  helpers by module name, and a worker cannot import `__main__.x`. Its `if __name__ ==
  "__main__":` block imports the module by its real name and calls `main()` from there. Workers
  find modules through `PYTHONPATH` (the Makefile and the test `spark` fixture set it).

## Airflow (P06, ADR 0006)
- **Airflow orchestrates, it does not compute.** A DAG task runs ONE job module through
  `common.spark_task.JobOperator` / `spark_task()` in Tessera's own venv; no business logic,
  pandas or Spark in DAG files. Top-level DAG code is parsed every minute: no DB, HTTP or Spark at
  import time (reading a few repo YAML files is fine).
- **Exit codes are the failure class:** 0 success; **2 = data failure** (gate block, published-date
  guard, contract) → `AirflowFailException`, never retried; anything else is transient → 3 retries
  with exponential backoff. A job that knows the data is wrong must `sys.exit(2)`.
- **Quality gates never retry** (`retries=0`) and write `meta.dq_results` before deciding. Severity:
  BLOCK when continuing would produce a wrong official number, WARN when a human should look.
  New checks go in `pipelines/quality/checks.yaml` (suite, SQL or contract), never inline in a DAG.
- **Incidents:** SEV1 NAV at risk, SEV2 SLO / file late, SEV3 warning digest. Always through
  `spark_jobs.common.incidents.raise_incident` (deterministic id + outbox row in one transaction);
  never insert into `ops.incidents` or produce to `ops.incidents.v1` directly.
- **Business date** comes from `common.business_date` (conf > logical date > run_after, in the
  schedule's time zone), never `datetime.now()`. Dates that depend on each other run in order
  (`max_active_runs=1`, no `.expand()` over dates).
- Sensors use `mode="reschedule"` and a cut-off computed from the business date; `conf.replay`
  skips the wall-clock cut-off for history, `conf.cutoff_at` sets it for drills.

## Commands
`make hello-iceberg` · `make create-tables` · `make ingest SOURCE=fred.sofr DATE=2026-03-16` ·
`make conform DATE=…` · `make kafka-trades` · `make nport DATE=2025-12-31` ·
`make filings DATE=2026-03-16` · `make conform-trades [CUTOFF=…]` · `make maintenance` ·
`make test` (sets JAVA_HOME for the Spark specs) · `uv run mypy libs` · `make dag-test` (DAG specs,
throwaway Airflow env) · `make gate GATE=GATE_1 DATE=…` · `make incident-relay ONCE=1`

## Definition of done
Root definition, plus: the job is re-run for the same date in a test and produces identical
output (bronze row counts, manifest rows, silver versions).

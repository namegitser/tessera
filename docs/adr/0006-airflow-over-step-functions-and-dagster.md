# 0006. Airflow 3.3 orchestrates the close (over Step Functions and Dagster)

Status: Accepted · Date: 2026-12-06 (P06) · Closes open question #27 (Airflow version)

## Context
The daily close (blueprint §7.2-7.3) is a 13-node DAG with two quality gates, cut-off sensors, a
human sign-off and ordered backfills; it runs locally and must move to AWS (MWAA) unchanged.
The phase docs were written against Airflow 2; Airflow 2 reached end of life on 2026-04-22
(final patch 2.11.2), and Amazon MWAA supports Airflow 3.3.1.

## Decision
- **Apache Airflow 3.3.1**, the newest version MWAA supports, so local and AWS run the same.
  Airflow never enters the shared `uv.lock`: it is installed from `infra/docker/airflow/` with the
  official constraints file, and Tessera's job dependencies live in a separate venv
  (`/opt/tessera-venv`, built by `airflow-init` with `uv sync --frozen`).
- **Airflow only orchestrates.** Every task runs one job module (`JobOperator`) in its own process
  with Spark in local mode; the same factory becomes a Glue job run in AWS. Exit code 2 = data
  failure (`AirflowFailException`, no retry); anything else non-zero = transient (3 retries,
  exponential backoff, capped at 10 minutes). Gates have 0 retries.
- **Business date:** Airflow 3 cron schedules use `CronTriggerTimetable`, so the logical date is
  the trigger time in fund time (Asia/Kolkata): the Monday 18:30 run closes Monday.
  `dag_run.conf["business_date"]` overrides (manual, backfill, restatement); a manual run without
  a logical date uses `run_after`. Never `ds`.
- **Sensors wait in reschedule mode** and fail hard at a cut-off computed from the business date
  (21:00 fund time), not from a timeout that would move with a late start. A replay of history
  (`conf {"replay": true}`) waits for the data but enforces no wall-clock cut-off.
- **The NAV residual check is the last step of node 10** (gate `NAV_RESIDUAL`): the residual only
  exists after attribution, which runs after Gate 2.
- `max_active_runs=1`: D's books start from D-1's, so dates run in order. A signed-off date is
  never overwritten by a normal run (published-date guard, exit 2); corrections go through the
  restatement DAG.

## Alternatives considered
- **Airflow 2.10/2.11.** Matches the phase docs' API names, but is end-of-life: no security fixes.
- **AWS Step Functions.** Managed and cheap, but state machines in JSON/YAML, no local runner of
  the same thing, weak backfill story, and no sensors/pools vocabulary for a cut-off-driven close.
- **Dagster.** Excellent asset model and testing; but MWAA has no Dagster equivalent, and the
  blueprint (and most fund ops teams interviewed for) speak Airflow.

## Consequences
- Airflow 3 vocabulary replaces the docs' Airflow 2 names: Assets (not Datasets), `/api/v2`,
  `airflow backfill create`, a separate dag-processor, the Task SDK (`airflow.sdk`).
- **Time-zone limitation:** an 18:30 IST close cannot include the same day's US prices (the US
  closes at 01:30/02:30 IST the next day). Node 1 waits for both markets' manifests; locally the
  simulators replay history so both exist. A real deployment needs a separate US close or a
  next-morning fund close.
- Each poke of an Iceberg-backed sensor starts a short Spark job (seconds); a lightweight Iceberg
  reader (pyiceberg) can replace it if pokes become frequent.

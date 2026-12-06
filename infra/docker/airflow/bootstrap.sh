#!/usr/bin/env bash
# airflow-init (P06 step 2-3): migrate the metadata DB, build Tessera's job venv, create pools.
# Idempotent: every command converges, so re-running after a uv.lock change is safe.
set -euo pipefail

airflow db migrate

# Tessera's jobs run in their own venv (decision #27), built from the mounted repo's uv.lock.
cd /opt/tessera
UV_PROJECT_ENVIRONMENT=/opt/tessera-venv UV_CACHE_DIR=/opt/uv-cache \
  uv sync --frozen --no-dev --package tessera-pipelines --python "$(command -v python3)"

airflow pools set spark 2 "Spark jobs in local mode: at most two at once on the laptop"
airflow pools set maintenance 1 "Iceberg maintenance: one table at a time"
airflow pools list

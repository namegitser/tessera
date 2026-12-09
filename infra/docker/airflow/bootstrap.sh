#!/usr/bin/env bash
# airflow-init (P06 step 2-3): migrate the metadata DB, build Tessera's job venv, create pools.
# Idempotent: every command converges, so re-running after a uv.lock change is safe.
set -euo pipefail

airflow db migrate

# Tessera's jobs run in their own venv (decision #27), built from the mounted repo's uv.lock.
cd /opt/tessera
UV_PROJECT_ENVIRONMENT=/opt/tessera-venv UV_CACHE_DIR=/opt/uv-cache \
  uv sync --frozen --no-dev --package tessera-pipelines --python "$(command -v python3)"

# Feast gets its own venv too (ADR 0019): Feast 0.69 needs pandas < 3, the jobs run pandas 3.
UV_CACHE_DIR=/opt/uv-cache uv venv --allow-existing /opt/feast-venv --python "$(command -v python3)"
UV_CACHE_DIR=/opt/uv-cache uv pip install --python /opt/feast-venv/bin/python \
  "feast[redis]==0.69.0" -e /opt/tessera/libs/tessera_core -e /opt/tessera/ml/features

airflow pools set spark 2 "Spark jobs in local mode: at most two at once on the laptop"
airflow pools set maintenance 1 "Iceberg maintenance: one table at a time"
airflow pools set llm 2 "LLM jobs (extraction backfill): two at once protects the rate limit and the budget"
airflow pools list

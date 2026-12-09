#!/usr/bin/env bash
# Runs once, on the first start of an empty data volume (docker-entrypoint-initdb.d).
# One database and one owning role per concern, so each component can only touch its own data:
#   iceberg_catalog  Iceberg REST catalog pointers
#   secmaster        security master (Phase 01)
#   sim              simulator fault log; the platform never gets credentials to it (decision #7)
#   sim_eval         read-only role for tests and evaluations of the fault log (P05)
#   ops              operational store: ops.incidents (P05; Phase 06 adds the outbox)
#   airflow          Airflow metadata (P06)
#   marquez          OpenLineage lineage store (P06, obs profile)
#   mlflow           MLflow tracking + model registry (P08, ai profile)
#   superset         Superset dashboards, charts, users (P12, edge profile)
set -euo pipefail

create_db() {
  local db="$1" role="$2" password="$3"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
       -v role="$role" -v password="$password" -v db="$db" <<'SQL'
CREATE ROLE :"role" LOGIN PASSWORD :'password';
CREATE DATABASE :"db" OWNER :"role";
REVOKE ALL ON DATABASE :"db" FROM PUBLIC;
SQL
}

create_db iceberg_catalog iceberg "$TESSERA_PG_ICEBERG_PASSWORD"
create_db secmaster secmaster "$TESSERA_PG_SECMASTER_PASSWORD"
create_db sim sim "$TESSERA_PG_SIM_PASSWORD"
create_db ops ops "$TESSERA_PG_OPS_PASSWORD"
create_db airflow airflow "$TESSERA_PG_AIRFLOW_PASSWORD"
create_db marquez marquez "$TESSERA_PG_MARQUEZ_PASSWORD"
create_db mlflow mlflow "$TESSERA_PG_MLFLOW_PASSWORD"
create_db superset superset "$TESSERA_PG_SUPERSET_PASSWORD"  # P12: Superset metadata
create_db langfuse langfuse "$TESSERA_PG_LANGFUSE_PASSWORD"  # P10: Langfuse metadata

# Evaluations read the fault log (P05): a login role with CONNECT on `sim` only. Its SELECT grant is
# given by the sim migrations (V2), which own the table.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
     -v password="$TESSERA_PG_SIM_EVAL_PASSWORD" <<'SQL'
CREATE ROLE sim_eval LOGIN PASSWORD :'password';
GRANT CONNECT ON DATABASE sim TO sim_eval;
SQL

# pgvector for agent_knowledge.chunk_embeddings (P11). Creating an extension needs a superuser;
# on an existing volume run once: make pg-vector
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname ops -c "CREATE EXTENSION IF NOT EXISTS vector;"

# Superset 5.0 + the Trino and Postgres drivers (P12 §2) + Authlib for the Keycloak OIDC sign-in
# (Flask-AppBuilder's OAuth needs it). The official image ships few drivers.
FROM apache/superset:5.0.0
USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache "trino[sqlalchemy]==0.340.0" "psycopg2-binary==2.9.10" "Authlib==1.9.11" \
 || /app/.venv/bin/pip install --no-cache-dir "trino[sqlalchemy]==0.340.0" "psycopg2-binary==2.9.10" "Authlib==1.9.11"
USER superset

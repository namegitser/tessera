"""Superset configuration (P12 §2): metadata in the core Postgres (database `superset`), results
cache in the core Redis (db 2), synchronous queries only (no Celery workers on a laptop).
Dashboards read Trino with "impersonate the logged-in user", so Trino applies the same
entitlement-filtered views as the MCP tools. Secrets come from the environment (.env)."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = f"postgresql+psycopg2://superset:{os.environ['TESSERA_PG_SUPERSET_PASSWORD']}@postgres:5432/superset"
CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_KEY_PREFIX": "superset_",
    "CACHE_REDIS_URL": "redis://redis:6379/2",
}
# NO shared results cache: with "impersonate the logged-in user", a cached chart result fetched
# as Meera was served to Sara and Daniel (found live on 2026-12-07: Trino saw only Meera's query).
# A results cache must be scoped by entitlements (P13 §5); until it is, results are not cached.
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
FEATURE_FLAGS = {"DASHBOARD_RBAC": True}
WTF_CSRF_ENABLED = True
WTF_CSRF_EXEMPT_LIST = ["superset.views.core.log", "superset.charts.data.api.data"]
SQLLAB_TIMEOUT = 30
ROW_LIMIT = 5000
FAB_ADD_SECURITY_API = True  # the bootstrap script creates the demo users through the API

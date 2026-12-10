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

# Sign-in with Keycloak (P12 §2; the identity provider from P11). The browser is sent to Keycloak's
# public URL; Superset's own calls (token, keys, userinfo) go to it inside the Docker network. The
# issuer is the public URL either way (KC_HOSTNAME), so tokens validate. A Keycloak username IS the
# Trino user Superset impersonates, so sign-in and row filters name the same person.
from flask_appbuilder.security.manager import AUTH_OAUTH  # noqa: E402

AUTH_TYPE = AUTH_OAUTH
AUTH_USER_REGISTRATION = True  # first sign-in creates the Superset user ...
AUTH_USER_REGISTRATION_ROLE = "Alpha"  # ... who may open dashboards; Trino decides the ROWS
_KC_PUBLIC = "http://localhost:8180/realms/tessera/protocol/openid-connect"
_KC_INTERNAL = "http://keycloak:8080/realms/tessera/protocol/"
OAUTH_PROVIDERS = [
    {
        "name": "keycloak",  # FAB reads userinfo from <api_base_url>openid-connect/userinfo
        "icon": "fa-key",
        "token_key": "access_token",
        "remote_app": {
            "client_id": "tessera-superset",
            "client_secret": os.environ["TESSERA_KC_SUPERSET_SECRET"],
            "api_base_url": _KC_INTERNAL,
            "authorize_url": f"{_KC_PUBLIC}/auth",
            "access_token_url": f"{_KC_INTERNAL}openid-connect/token",
            "jwks_uri": f"{_KC_INTERNAL}openid-connect/certs",
            "client_kwargs": {"scope": "openid", "code_challenge_method": "S256"},
        },
    }
]

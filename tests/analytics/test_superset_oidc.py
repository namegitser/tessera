"""Superset sign-in through Keycloak (P12 §2, step 5). Live: needs Superset (:8088) and Keycloak
(:8180); skipped otherwise. Walks the authorization-code flow the way a browser does: Superset ->
Keycloak login form -> back to Superset with a code -> a session for the Keycloak user, whose
chart queries Trino then runs AS that user."""

import re
import socket
from html import unescape

import httpx
import pytest
from dotenv import dotenv_values


def _up(port: int) -> bool:
    try:
        socket.create_connection(("localhost", port), timeout=0.5).close()
        return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(
    not (_up(8088) and _up(8180)), reason="needs Superset (:8088) and Keycloak (:8180)"
)


def kc_cookies(c: httpx.Client) -> dict[str, str]:
    """Keycloak marks its login cookies Secure. Browsers still send them to http://localhost (a
    "potentially trustworthy" origin); httpx does not, so the spec forwards them like a browser."""
    return {
        "Cookie": "; ".join(
            f"{k.name}={k.value}"
            for k in c.cookies.jar
            if k.port in (None, "8180") and k.name.startswith(("AUTH_SESSION", "KC_"))
        )
    }


def sign_in(user: str) -> httpx.Client:
    c = httpx.Client(timeout=60, follow_redirects=True)
    page = c.get("http://localhost:8088/login/keycloak")  # -> Keycloak's login page
    assert "localhost:8180" in str(page.url)
    action = unescape(re.search(r'action="([^"]+)"', page.text).group(1))  # type: ignore[union-attr]
    password = dotenv_values(".env")["TESSERA_KC_DEMO_PASSWORD"]
    done = c.post(action, data={"username": user, "password": password}, headers=kc_cookies(c))
    assert str(done.url).startswith("http://localhost:8088"), done.url  # back with a session
    return c


def test_keycloak_user_signs_in_and_queries_as_themselves() -> None:
    c = sign_in("sara")
    me = c.get("http://localhost:8088/api/v1/me/").json()["result"]
    assert me["username"] == "sara"
    datasets = c.get("http://localhost:8088/api/v1/dataset/").json()["result"]
    nav = next(d["id"] for d in datasets if d["table_name"] == "v_nav_control")
    body = {
        "datasource": {"id": nav, "type": "table"},
        "result_format": "json",
        "result_type": "full",
        "queries": [
            {"metrics": [{"expressionType": "SQL", "sqlExpression": "count(*)", "label": "n"}]}
        ],
    }
    r = c.post("http://localhost:8088/api/v1/chart/data", json=body)
    assert r.status_code == 200, r.text
    assert r.json()["result"][0]["data"][0]["n"] == 0  # fund-level NAV: Sara holds one book


def test_wrong_password_never_reaches_superset() -> None:
    c = httpx.Client(timeout=60, follow_redirects=True)
    page = c.get("http://localhost:8088/login/keycloak")
    action = unescape(re.search(r'action="([^"]+)"', page.text).group(1))  # type: ignore[union-attr]
    back = c.post(action, data={"username": "sara", "password": "wrong"}, headers=kc_cookies(c))
    assert "localhost:8180" in str(back.url)  # still on Keycloak's page
    assert c.get("http://localhost:8088/api/v1/me/").status_code == 401

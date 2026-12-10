"""Streamable HTTP + OAuth specs (P11 step 9; deep dive §7), without a running Keycloak.

- KeycloakVerifier against tokens signed by a local RSA key: good token accepted; wrong audience,
  wrong issuer, expired, or a foreign key rejected.
- The HTTP app: no token -> 401 whose WWW-Authenticate names the protected-resource metadata;
  the metadata names the authorization server; with a token, tools/call answers as THAT user,
  and a tool whose scope the token lacks is an isError result.
"""

import time
from datetime import date
from typing import Any

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.auth.provider import AccessToken
from mcp.server.auth.settings import AuthSettings
from starlette.testclient import TestClient

from tessera_core.entitlements import Caller
from tessera_core.queries.backend import MemoryBackend
from tessera_mcp.server import KeycloakVerifier, build

ISS = "http://localhost:8180/realms/tessera"
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
OTHER = rsa.generate_private_key(public_exponent=65537, key_size=2048)
USERS = {
    "meera": Caller("meera", frozenset({("TSR-MASTER", None)})),
    "sara": Caller("sara", frozenset({("TSR-MASTER", "TSR-USLS")})),
}
NAV = {
    "ops_mart.fact_nav_daily": [
        {"business_date": date(2026, 3, 16), "fund_id": "TSR-MASTER", "share_class_id": "A",
         "nav": 1, "shares_outstanding": 1, "nav_per_share": 1, "nav_status": "DRAFT",
         "nav_version": 1, "daily_return": 0},
    ]
}  # fmt: skip


def token(key: Any = KEY, **over: Any) -> str:
    claims = {
        "iss": ISS,
        "aud": ["tessera-mcp", "account"],
        "sub": "u-1",
        "azp": "tessera-cli",
        "preferred_username": "meera",
        "scope": "openid read:data",
        "exp": int(time.time()) + 300,
    }
    return jwt.encode(claims | over, key, algorithm="RS256", headers={"kid": "k1"})


class _Key:
    def __init__(self, k: Any) -> None:
        self.key = k


def verifier() -> KeycloakVerifier:
    v = KeycloakVerifier(ISS)
    fake = type("J", (), {"get_signing_key_from_jwt": lambda self, t: _Key(KEY.public_key())})
    v.jwks = fake()
    return v


async def _verify(t: str) -> AccessToken | None:
    return await verifier().verify_token(t)


@pytest.mark.parametrize(
    ("over", "ok"),
    [
        ({}, True),
        ({"aud": "account"}, False),  # minted for another API
        ({"iss": "http://evil/realms/tessera"}, False),
        ({"exp": -10}, False),  # expired (seconds relative to now)
        ({"key": OTHER}, False),  # signed by someone else's key
    ],
)
def test_keycloak_verifier(over: dict[str, Any], ok: bool) -> None:
    """Tokens are minted inside the test: minted at import, a 5-minute token expires before a
    20-minute suite reaches it (that was CI's failure)."""
    import asyncio

    if "exp" in over:
        over = over | {"exp": int(time.time()) + over["exp"]}
    tok = token(**over)

    got = asyncio.run(_verify(tok))
    assert (got is not None) == ok
    if got:
        assert got.claims is not None
        assert got.scopes == ["openid", "read:data"] and got.claims["preferred_username"] == "meera"


def app() -> Any:
    def identity() -> tuple[Caller, Any, frozenset[str] | None]:
        t = get_access_token()
        assert t is not None and t.claims is not None
        return USERS[t.claims["preferred_username"]], MemoryBackend(NAV), frozenset(t.scopes)

    auth = AuthSettings(issuer_url=ISS, resource_server_url="http://localhost:8000/mcp",
                        required_scopes=["read:data"], validate_token_resource=False)  # fmt: skip
    server = build(None, None, transport="http", identity=identity, auth=(verifier(), auth))
    return server.streamable_http_app(stateless_http=True, json_response=True)


HEADERS = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}


def rpc(c: TestClient, tok: str | None, method: str, params: dict[str, Any]) -> Any:
    h = HEADERS | ({"Authorization": f"Bearer {tok}"} if tok else {})
    return c.post(
        "/mcp", headers=h, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    )


NAV_ARGS = {"fund_id": "TSR-MASTER", "start_date": "2026-03-16", "end_date": "2026-03-16"}


def test_http_requires_token_and_publishes_metadata() -> None:
    with TestClient(app(), base_url="http://localhost:8000") as c:
        r = rpc(c, None, "tools/list", {})
        assert r.status_code == 401
        assert "resource_metadata=" in r.headers["www-authenticate"]
        meta = c.get("/.well-known/oauth-protected-resource/mcp").json()
        assert (
            meta["authorization_servers"] == [ISS]
            and meta["resource"] == "http://localhost:8000/mcp"
        )
        assert rpc(c, token(aud="account"), "tools/list", {}).status_code == 401


def test_http_answers_as_the_token_user_and_checks_scopes() -> None:
    with TestClient(app(), base_url="http://localhost:8000") as c:
        meera = rpc(c, token(), "tools/call", {"name": "get_nav", "arguments": NAV_ARGS}).json()
        assert meera["result"]["isError"] is False
        sara = rpc(c, token(preferred_username="sara"), "tools/call",
                   {"name": "get_nav", "arguments": NAV_ARGS}).json()  # fmt: skip
        assert (
            sara["result"]["isError"] is True
            and "not entitled" in sara["result"]["content"][0]["text"]
        )
        q = rpc(
            c, token(), "tools/call", {"name": "query_data", "arguments": {"sql": "SELECT 1"}}
        ).json()
        assert (
            q["result"]["isError"] is True
            and "scope query:data" in q["result"]["content"][0]["text"]
        )

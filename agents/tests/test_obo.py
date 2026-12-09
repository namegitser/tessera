"""P13 S2 step 12: the RFC 8693 exchange request, its cache, and refusals that echo no token."""

from typing import Any

import pytest

from tessera_agents.identity.obo import ACCESS_TOKEN, GRANT, TokenExchanger


class Reply:
    def __init__(self, status: int, body: dict[str, Any]) -> None:
        self.status_code, self.body = status, body

    def json(self) -> dict[str, Any]:
        return self.body


class Http:
    def __init__(self, reply: Reply) -> None:
        self.reply = reply
        self.calls: list[dict[str, Any]] = []

    def post(self, url: str, **kw: Any) -> Reply:
        self.calls.append({"url": url, **kw})
        return self.reply


def test_exchange_request_and_cache() -> None:
    http = Http(Reply(200, {"access_token": "obo", "expires_in": 300, "scope": "read:data"}))
    ex = TokenExchanger("https://kc/token", "tessera-copilot", "s3cret", http=http)
    tok = ex.exchange("user-token", "read:data")
    assert tok.access_token == "obo" and tok.scope == "read:data"  # noqa: S105 (a test value)
    form = http.calls[0]["data"]
    assert form["grant_type"] == GRANT and form["subject_token_type"] == ACCESS_TOKEN
    assert form["audience"] == "tessera-mcp" and form["scope"] == "read:data"
    assert http.calls[0]["auth"] == ("tessera-copilot", "s3cret")  # a confidential client
    ex.exchange("user-token", "read:data")
    assert len(http.calls) == 1  # cached until 30 s before expiry
    ex.exchange("user-token", "query:data")
    assert len(http.calls) == 2  # another scope is another token


def test_refusal_names_the_error_not_the_token() -> None:
    http = Http(Reply(400, {"error": "invalid_request", "error_description": "aud"}))
    ex = TokenExchanger("https://kc/token", "tessera-copilot", "s3cret", http=http)
    with pytest.raises(PermissionError) as e:
        ex.exchange("user-token-secret-value", "read:data")
    assert "invalid_request" in str(e.value) and "user-token-secret-value" not in str(e.value)

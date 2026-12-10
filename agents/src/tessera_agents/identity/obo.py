"""On-behalf-of tokens: RFC 8693 token exchange (P13 deep dive §8; blueprint §9.9.7).

The copilot never calls tools with a shared service account. It exchanges the user's access token
(aud includes tessera-copilot) at Keycloak for a short-lived, down-scoped token for ONE audience:

    sub = the user, aud = tessera-mcp only, scope = what this call needs, exp = 5 minutes

so every MCP call is authorised as the person who asked; a leaked token is useless elsewhere and
soon. Entitlements are NOT in the token: the MCP service layer looks them up by sub, so revoking
a grant takes effect at once. Scheduled agents (no user) keep the agent_service account.
"""

import hashlib
import time
from dataclasses import dataclass
from typing import Any

GRANT = "urn:ietf:params:oauth:grant-type:token-exchange"
ACCESS_TOKEN = "urn:ietf:params:oauth:token-type:access_token"  # noqa: S105 (a URN, not a secret)
EARLY_S = 30  # refresh this long before expiry, so a token never dies mid-call


@dataclass(frozen=True)
class OboToken:
    access_token: str
    expires_at: float
    scope: str


class TokenExchanger:
    def __init__(
        self,
        token_url: str,
        client_id: str,
        client_secret: str,
        audience: str = "tessera-mcp",
        http: Any = None,
    ) -> None:
        self.url, self.client_id, self.secret, self.audience = (
            token_url,
            client_id,
            client_secret,
            audience,
        )
        self.http = http
        self._cache: dict[tuple[str, str], OboToken] = {}

    def exchange(self, subject_token: str, scope: str) -> OboToken:
        """One cached OBO token per (user token, scope) until shortly before it expires."""
        key = (hashlib.sha256(subject_token.encode()).hexdigest(), scope)
        cached = self._cache.get(key)
        if cached and cached.expires_at - EARLY_S > time.time():
            return cached
        import httpx

        response = (self.http or httpx).post(
            self.url,
            data={
                "grant_type": GRANT,
                "subject_token": subject_token,
                "subject_token_type": ACCESS_TOKEN,
                "requested_token_type": ACCESS_TOKEN,
                "audience": self.audience,
                "scope": scope,
            },
            auth=(self.client_id, self.secret),  # a confidential client: the exchange is audited
            timeout=10,
        )
        if response.status_code != 200:  # never echo tokens; Keycloak's error code is enough
            raise PermissionError(f"token exchange refused: {response.json().get('error')}")
        body = response.json()
        token = OboToken(
            body["access_token"], time.time() + int(body["expires_in"]), body.get("scope", "")
        )
        self._cache[key] = token
        return token


def from_env() -> TokenExchanger:  # pragma: no cover (reads .env settings)
    import os

    base = os.environ.get("TESSERA_KC_URL", "http://localhost:8180")
    return TokenExchanger(
        f"{base}/realms/tessera/protocol/openid-connect/token",
        "tessera-copilot",
        os.environ["TESSERA_KC_COPILOT_SECRET"],
    )

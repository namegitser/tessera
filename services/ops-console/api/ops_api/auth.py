"""Dev OIDC stub (P10 deep dive §11): seeded users, HS256-signed JWTs. Phase 11 replaces it with
Keycloak without changing the API, which only reads `sub` and `roles` from a validated token.
Maker-checker is only as strong as the identity behind it: this stub is for local work only.
"""

import os
from dataclasses import dataclass

import jwt
from fastapi import Header, HTTPException

USERS = {
    "arjun": ["accountant"],
    "finance_lead": ["finance_lead"],
    "priya": ["ops_analyst"],
    "daniel": ["credit_ops"],
}


def _secret() -> str:
    return os.environ.get("TESSERA_DEV_JWT_SECRET", "dev-only-not-a-secret")


@dataclass(frozen=True)
class User:
    sub: str
    roles: list[str]


def issue(sub: str) -> str:
    return jwt.encode({"sub": sub, "roles": USERS[sub]}, _secret(), algorithm="HS256")


def current_user(authorization: str = Header(default="")) -> User:
    token = authorization.removeprefix("Bearer ").strip()
    try:
        claims = jwt.decode(token, _secret(), algorithms=["HS256"])
    except jwt.PyJWTError as exc:
        raise HTTPException(401, "invalid or missing token") from exc
    return User(claims["sub"], list(claims.get("roles", [])))

"""Champion / challenger routing (P09 step 14; deep dive §9).

A deterministic hash of the entity id: the same break always goes to the same model, in every
worker and every pod. Never Python's hash(): string hashing is randomised per process
(PYTHONHASHSEED), so two workers would route the same break differently. The salt is per
experiment, so each new challenger gets a fresh, independent 10%.
"""

import hashlib


def bucket(entity_id: str, salt: str) -> int:
    digest = hashlib.sha256(f"{salt}:{entity_id}".encode()).digest()
    return int.from_bytes(digest[:8], "big") % 100


def route(entity_id: str, salt: str, challenger_pct: int = 10) -> str:
    return "challenger" if bucket(entity_id, salt) < challenger_pct else "champion"

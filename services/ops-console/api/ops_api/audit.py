"""Audit events (blueprint §12.4; P10 deep dive §11): one row per human action, written in the SAME
transaction as the change it records, chained by SHA-256 so a deleted or edited row is detectable.
The table refuses UPDATE and DELETE (trigger)."""

import hashlib
import json
from typing import Any


def canonical(row: dict[str, Any]) -> str:
    return json.dumps(row, sort_keys=True, default=str, separators=(",", ":"))


def write(
    conn: Any,
    actor: str,
    action: str,
    entity_type: str,
    entity_id: str,
    before: Any = None,
    after: Any = None,
    reason: str | None = None,
    actor_type: str = "HUMAN",
) -> str:
    conn.execute(
        "SELECT pg_advisory_xact_lock(4242)"
    )  # one writer at a time: the chain stays linear
    last = conn.execute("SELECT hash FROM audit.events ORDER BY event_id DESC LIMIT 1").fetchone()
    prev = last[0] if last else None
    body = {
        "actor_id": actor,
        "actor_type": actor_type,
        "action": action,
        "entity_type": entity_type,
        "entity_id": entity_id,
        "before": before,
        "after": after,
        "reason": reason,
    }
    digest = hashlib.sha256(((prev or "") + canonical(body)).encode()).hexdigest()
    conn.execute(
        """INSERT INTO audit.events (actor_id, actor_type, action, entity_type, entity_id, before,
                                     after,
                                     reason, prev_hash, hash)
           VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s)""",
        (
            actor,
            actor_type,
            action,
            entity_type,
            entity_id,
            json.dumps(before, default=str),
            json.dumps(after, default=str),
            reason,
            prev,
            digest,
        ),
    )
    return digest


def verify_chain(conn: Any) -> bool:
    prev = None
    for (
        actor,
        actor_type,
        action,
        et,
        eid,
        before,
        after,
        reason,
        prev_hash,
        digest,
    ) in conn.execute(
        """SELECT actor_id, actor_type, action, entity_type, entity_id, before, after, reason,
                  prev_hash,
                  hash FROM audit.events ORDER BY event_id"""
    ).fetchall():
        body = {
            "actor_id": actor,
            "actor_type": actor_type,
            "action": action,
            "entity_type": et,
            "entity_id": eid,
            "before": before,
            "after": after,
            "reason": reason,
        }
        if (
            prev_hash != prev
            or hashlib.sha256(((prev or "") + canonical(body)).encode()).hexdigest() != digest
        ):
            return False
        prev = digest
    return True

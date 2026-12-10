"""The engine action API's ledger for break fixes (P10 deep dive §7, step 5).

A row exists only for a human approval, keyed by the graph's idempotency key, so a replayed
resume returns the stored row instead of acting twice. Engines execute QUEUED rows (recon marks
timing, the corporate-actions engine re-runs, follow-ups go to the counterparty queue) and set
DONE; that consumer side is the engines' job, not the agent's.
"""

import json
from typing import Any


class ActionLedger:
    def __init__(self, conn: Any, break_id: str) -> None:
        self.conn, self.break_id = conn, break_id

    def execute(
        self, proposal: dict[str, Any], idempotency_key: str, approver: str
    ) -> dict[str, Any]:
        self.conn.execute(
            """INSERT INTO ops.break_actions
                   (idempotency_key, break_id, action, proposal, approved_by)
               VALUES (%s, %s, %s, %s::jsonb, %s) ON CONFLICT (idempotency_key) DO NOTHING""",
            (
                idempotency_key,
                self.break_id,
                proposal["proposal"]["action"],
                json.dumps(proposal),
                approver,
            ),
        )
        row = self.conn.execute(
            "SELECT action, status, approved_by FROM ops.break_actions WHERE idempotency_key = %s",
            (idempotency_key,),
        ).fetchone()
        return {
            "idempotency_key": idempotency_key,
            "action": row[0],
            "status": row[1],
            "approved_by": row[2],
        }

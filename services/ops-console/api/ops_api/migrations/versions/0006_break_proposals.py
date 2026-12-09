"""Break investigation (P10 steps 21-22): the agent's proposals and the approved-action ledger.

Revision ID: 0006
"""

from alembic import op

revision = "0006"
down_revision = "0005"


def upgrade() -> None:
    op.execute("""
    CREATE TABLE IF NOT EXISTS ops.break_proposals (
        break_id      text PRIMARY KEY,             -- recon's id, stable while the break is open
        business_date date NOT NULL,                -- the day it was investigated
        thread_id     text NOT NULL,                -- LangGraph thread, paused at the approval
        cause         text NOT NULL,                -- proven in code, or UNKNOWN (escalate)
        proposal      jsonb NOT NULL,               -- {break_id, cause, proposal: {action, ...}, evidence}
        status        text NOT NULL DEFAULT 'PROPOSED_FIX'
                      CHECK (status IN ('PROPOSED_FIX', 'EXECUTED', 'REJECTED')),
        decided_by    text,
        decided_at    timestamptz,
        reason        text,
        run_id        uuid,                         -- agent.runs
        created_at    timestamptz NOT NULL DEFAULT now()
    );
    -- The only path from a proposal to the books: an engine executes a row here, and a row
    -- exists only for a human approval. The key makes a replayed approval a no-op.
    CREATE TABLE IF NOT EXISTS ops.break_actions (
        idempotency_key text PRIMARY KEY,           -- sha256(thread_id + action json)
        break_id        text NOT NULL REFERENCES ops.break_proposals (break_id),
        action          text NOT NULL,              -- MARK_TIMING, RAISE_WITH_COUNTERPARTY, ...
        proposal        jsonb NOT NULL,
        approved_by     text NOT NULL,
        status          text NOT NULL DEFAULT 'QUEUED' CHECK (status IN ('QUEUED', 'DONE', 'FAILED')),
        created_at      timestamptz NOT NULL DEFAULT now()
    );
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS ops.break_actions; DROP TABLE IF EXISTS ops.break_proposals")

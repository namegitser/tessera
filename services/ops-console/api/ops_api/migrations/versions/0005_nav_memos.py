"""NAV review memos (P10 step 19): the agent's draft, one per NAV version, read by the console.

Revision ID: 0005
"""

from alembic import op

revision = "0005"
down_revision = "0004"


def upgrade() -> None:
    op.execute("""
    CREATE TABLE IF NOT EXISTS ops.nav_memos (
        business_date       date NOT NULL,
        book_id             text NOT NULL,                -- the fund: NAV is signed off per fund
        nav_version         int  NOT NULL,
        recommendation      text NOT NULL CHECK (recommendation IN ('SIGN_OFF', 'SIGN_OFF_WITH_NOTES', 'HOLD')),
        floor               text NOT NULL,                -- code's minimum; recommendation >= floor
        body                text NOT NULL,
        faithfulness_ok     boolean NOT NULL,             -- every number traced to a tool call
        unsupported_numbers text[] NOT NULL DEFAULT '{}', -- shown in red when not faithful
        evidence            jsonb NOT NULL,               -- memo number -> tool call id
        run_id              uuid,                         -- agent.runs (Langfuse trace from there)
        created_at          timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (business_date, book_id, nav_version)
    );
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS ops.nav_memos")

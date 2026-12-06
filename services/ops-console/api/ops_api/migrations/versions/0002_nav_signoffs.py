"""NAV sign-off workflow (P10 step 20): maker reviews, a different checker signs off.

Revision ID: 0002
"""

from alembic import op

revision = "0002"
down_revision = "0001"


def upgrade() -> None:
    op.execute("""
    CREATE TABLE IF NOT EXISTS ops.nav_signoffs (
        business_date   date NOT NULL,
        book_id         text NOT NULL,
        nav_version     int  NOT NULL,
        recommendation  text,                    -- the review agent's memo (SIGN_OFF / ..._WITH_NOTES / HOLD)
        status          text NOT NULL DEFAULT 'DRAFT' CHECK (status IN ('DRAFT', 'REVIEWED', 'SIGNED_OFF')),
        maker_id        text,
        maker_at        timestamptz,
        checker_id      text,
        checker_at      timestamptz,
        override_reason text,                    -- required to sign off against a HOLD memo
        PRIMARY KEY (business_date, book_id, nav_version),
        CONSTRAINT four_eyes CHECK (checker_id IS NULL OR checker_id <> maker_id)
    );
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS ops.nav_signoffs")

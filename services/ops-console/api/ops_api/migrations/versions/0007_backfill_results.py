"""doc_extraction_backfill comparison report (P10 deep dive §12, step 25): one row per document
per backfill, the new extraction against what the platform holds now.

Revision ID: 0007
"""

from alembic import op

revision = "0007"
down_revision = "0006"


def upgrade() -> None:
    op.execute("""
    CREATE TABLE IF NOT EXISTS docs.backfill_results (
        backfill_id     text NOT NULL,
        document_id     text NOT NULL,
        mode            text NOT NULL CHECK (mode IN ('SHADOW', 'APPLY')),
        prompt_version  text NOT NULL,              -- sha256 of the prompt used (evals.records)
        graph_version   text NOT NULL,
        previous_status text,                       -- docs.documents.status before the backfill
        new_route       text NOT NULL,              -- POST, REVIEW, OTHER
        changed         boolean NOT NULL,
        diffs           jsonb NOT NULL,             -- field -> {before, after}
        action          text NOT NULL CHECK (action IN
                        ('NONE', 'REVIEW_REPLACED', 'POSTED', 'CORRECTION_REQUIRED')),
        created_at      timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (backfill_id, document_id)
    );
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS docs.backfill_results")

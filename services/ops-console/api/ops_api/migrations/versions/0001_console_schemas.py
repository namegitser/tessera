"""Console schemas: review queue, price overrides (maker-checker), append-only audit (P10 step 13).

Revision ID: 0001
"""

from alembic import op

revision = "0001"
down_revision = None


def upgrade() -> None:
    op.execute("""
    CREATE SCHEMA IF NOT EXISTS docs;
    CREATE SCHEMA IF NOT EXISTS ops;
    CREATE SCHEMA IF NOT EXISTS audit;

    CREATE TABLE IF NOT EXISTS docs.review_queue (
        document_id text PRIMARY KEY,
        thread_id   text NOT NULL,              -- the paused LangGraph thread a decision resumes
        doc_type    text,
        checks      jsonb NOT NULL,
        notice      jsonb NOT NULL,
        status      text NOT NULL DEFAULT 'IN_REVIEW',
        created_at  timestamptz NOT NULL DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS ops.price_overrides (
        override_id   bigserial PRIMARY KEY,
        security_id   text NOT NULL,
        business_date date NOT NULL,
        price         numeric(38, 10) NOT NULL,
        currency      text NOT NULL,
        reason        text NOT NULL,
        maker_id      text NOT NULL,
        checker_id    text,
        status        text NOT NULL DEFAULT 'PROPOSED' CHECK (status IN ('PROPOSED', 'APPROVED')),
        CONSTRAINT four_eyes CHECK (checker_id IS NULL OR checker_id <> maker_id)  -- even a direct SQL session
    );

    CREATE TABLE IF NOT EXISTS audit.events (
        event_id    bigserial PRIMARY KEY,
        occurred_at timestamptz NOT NULL DEFAULT now(),
        actor_id    text NOT NULL,
        actor_type  text NOT NULL CHECK (actor_type IN ('HUMAN', 'AGENT', 'SERVICE')),
        action      text NOT NULL,
        entity_type text NOT NULL,
        entity_id   text NOT NULL,
        before      jsonb,
        after       jsonb,
        reason      text,
        prev_hash   text,
        hash        text NOT NULL               -- SHA-256(prev_hash || canonical row): edits are detectable
    );
    CREATE OR REPLACE FUNCTION audit.reject_change() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
        RAISE EXCEPTION 'audit.events is append-only (% refused)', TG_OP;
    END $$;
    DROP TRIGGER IF EXISTS events_append_only ON audit.events;
    CREATE TRIGGER events_append_only BEFORE UPDATE OR DELETE ON audit.events
        FOR EACH ROW EXECUTE FUNCTION audit.reject_change();
    """)


def downgrade() -> None:
    raise RuntimeError("audit history is never dropped by a migration")

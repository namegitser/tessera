"""Eval records (P13 §10, design addition): the queryable proof that a model + prompt + graph passed.

The runtime check refuses to start an agent whose configured model, prompt version and graph
version have no passing record; the daily canary compares scores with their 7-day median.
AgentOps A3 writes one row per regression suite run.

Revision ID: 0004
"""

from alembic import op

revision = "0004"
down_revision = "0003"


def upgrade() -> None:
    op.execute("""
    CREATE SCHEMA IF NOT EXISTS ai;
    CREATE TABLE IF NOT EXISTS ai.eval_records (
        eval_run_id    uuid PRIMARY KEY,
        suite          text NOT NULL,             -- extraction, copilot, guardrail, canary:<suite>, ...
        model_ids      text[] NOT NULL,           -- resolved provider model ids, or {mock}
        prompt_version text NOT NULL,             -- SHA-256 prefix of the suite's prompt templates
        graph_version  text NOT NULL,             -- content hash of the agent's graph code
        score          numeric(9, 6) NOT NULL,    -- the suite's headline score
        threshold      numeric(9, 6) NOT NULL,
        passed         boolean NOT NULL,
        details        jsonb NOT NULL DEFAULT '{}',
        git_sha        text,
        run_at         timestamptz NOT NULL DEFAULT now()
    );
    CREATE INDEX IF NOT EXISTS eval_records_lookup ON ai.eval_records (suite, prompt_version, graph_version, run_at DESC);
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS ai.eval_records; DROP SCHEMA IF EXISTS ai;")

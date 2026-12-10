"""Agent runs (P10 §9 "Unclear accountability"): one row per agent run, linked to its Langfuse trace.

The queryable record of what every agent did: which version and prompt, which models, how many
LLM calls and tokens, how long, the outcome, and the trace id for the full detail in Langfuse.
AgentOps (A1, A3) reads it to tie behaviour to versions.

Revision ID: 0003
"""

from alembic import op

revision = "0003"
down_revision = "0002"


def upgrade() -> None:
    op.execute("""
    CREATE SCHEMA IF NOT EXISTS agent;
    CREATE TABLE IF NOT EXISTS agent.runs (
        run_id            uuid PRIMARY KEY,
        agent             text NOT NULL,                 -- extraction, nav_review, break_investigation, copilot
        subject           text,                          -- document_id, break_id, book, question hash
        business_date     date,
        graph_version     text,                          -- git SHA of the agent code
        prompt_hash       text,                          -- SHA-256 of the prompt template(s) used
        model_ids         text[] NOT NULL DEFAULT '{}',  -- resolved provider model ids
        llm_calls         int NOT NULL DEFAULT 0,
        tokens_in         int NOT NULL DEFAULT 0,
        tokens_out        int NOT NULL DEFAULT 0,
        status            text NOT NULL CHECK (status IN ('OK', 'ERROR', 'INTERRUPTED')),
        error             text,
        langfuse_trace_id text,
        started_at        timestamptz NOT NULL,
        finished_at       timestamptz NOT NULL,
        latency_ms        int NOT NULL
    );
    CREATE INDEX IF NOT EXISTS runs_agent_started ON agent.runs (agent, started_at DESC);
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS agent.runs; DROP SCHEMA IF EXISTS agent;")

-- meta.restatement_requests (P06 "Tables", design addition; used by session 3's late-trade
-- listener and restatement DAG). Unique on (trade_id, trade_version): a duplicate Kafka event
-- cannot trigger a second restatement.
CREATE SCHEMA IF NOT EXISTS meta;
CREATE TABLE IF NOT EXISTS meta.restatement_requests (
  request_id    TEXT PRIMARY KEY,
  trade_id      TEXT NOT NULL,
  trade_version INT NOT NULL,
  trade_date    DATE NOT NULL,
  detected_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  status        TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'RUNNING', 'DONE')),
  dag_run_id    TEXT,
  UNIQUE (trade_id, trade_version)
);

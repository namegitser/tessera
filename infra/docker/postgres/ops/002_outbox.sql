-- ops.outbox (P06 "Tables", design addition): the transactional outbox for ops.incidents.v1.
-- raise_incident writes the incident row AND its outbox row in one transaction; the relay
-- (spark_jobs.ops.incident_relay) publishes unpublished rows in id order and stamps published_at.
-- Postgres and Kafka therefore never disagree about which incidents exist (same pattern as the
-- security master's outbox, blueprint §6.1). Idempotent: applied before every incident write.
CREATE TABLE IF NOT EXISTS ops.outbox (
  outbox_id    BIGSERIAL PRIMARY KEY,
  topic        TEXT NOT NULL,
  key          TEXT NOT NULL,
  payload      JSONB NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_unpublished ON ops.outbox (outbox_id) WHERE published_at IS NULL;

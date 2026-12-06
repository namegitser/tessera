-- ops.incidents (P06 "Tables", created early in P05 so file failures can raise incidents).
-- Idempotent: applied by spark_jobs.common.incidents before every write. The incident_id is
-- deterministic, so a retry or re-run updates the same incident (occurrences + 1) instead of
-- opening a new one. Phase 06 adds dag/task columns' values and the outbox.
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.incidents (
  incident_id       TEXT PRIMARY KEY,
  severity          TEXT NOT NULL CHECK (severity IN ('SEV1', 'SEV2', 'SEV3')),
  status            TEXT NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'ACKNOWLEDGED', 'RESOLVED')),
  business_date     DATE NOT NULL,
  dag_id            TEXT NOT NULL,
  task_id           TEXT,
  run_id            TEXT,
  check_name        TEXT NOT NULL,
  check_family      TEXT,
  affected_datasets TEXT[] NOT NULL DEFAULT '{}',
  summary           TEXT NOT NULL,
  details_url       TEXT,
  dq_result_ids     TEXT[] NOT NULL DEFAULT '{}',
  occurrences       INT NOT NULL DEFAULT 1,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  resolved_at       TIMESTAMPTZ
);

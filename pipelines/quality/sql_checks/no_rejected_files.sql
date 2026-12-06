-- STRUCTURE, BLOCK (Gate 1). The latest delivery of each source for D must not have been rejected
-- at load: REJECTED_SCHEMA = layout drift (a renamed column), FAILED = unreadable. A corrected
-- re-delivery arrives later and becomes the latest row, so a fixed file clears the check.
WITH latest AS (
  SELECT source, file_name, status, error,
         row_number() OVER (PARTITION BY source ORDER BY received_at DESC) AS rn
  FROM tessera.meta.ingestion_manifest
  WHERE business_date = DATE '{business_date}'
)
SELECT concat(source, ':', file_name) AS key, status, error
FROM latest
WHERE rn = 1 AND status IN ('REJECTED_SCHEMA', 'FAILED')

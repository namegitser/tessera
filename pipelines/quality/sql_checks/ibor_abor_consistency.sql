-- CONSISTENCY, WARN + incident (Gate 2). Node 7's ibor_abor_check compares Flink's last intraday
-- position with the official EOD book and records the result; the gate reads its latest verdict.
-- IBOR is indicative and ABOR official: a mismatch is a late event or a streaming bug, not a
-- wrong NAV, so it opens an incident for a human instead of blocking.
WITH latest AS (
  SELECT status, unexpected_count, unexpected_sample,
         row_number() OVER (ORDER BY finished_at DESC) AS rn
  FROM tessera.meta.dq_results
  WHERE business_date = DATE '{business_date}' AND check_name = 'ibor_abor_consistency'
)
SELECT unexpected_sample AS key, unexpected_count
FROM latest
WHERE rn = 1 AND status <> 'PASS'

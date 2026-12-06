-- ACCOUNTING, BLOCK (NAV_RESIDUAL, after attribution). The attribution residual (NAV change not
-- explained by price, FX, income and costs) must stay within the threshold; attribution sets
-- residual_flag from the configured limit (engines/config.yaml). Latest NAV version only.
WITH latest AS (
  SELECT fund_id, share_class_id, attribution_residual, residual_flag,
         rank() OVER (PARTITION BY fund_id, share_class_id ORDER BY nav_version DESC) AS rk
  FROM tessera.accounting.nav
  WHERE business_date = DATE '{business_date}'
)
SELECT concat(fund_id, ':', share_class_id) AS key, attribution_residual
FROM latest
WHERE rk = 1 AND residual_flag

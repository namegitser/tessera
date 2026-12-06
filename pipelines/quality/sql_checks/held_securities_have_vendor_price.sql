-- COMPLETENESS, BLOCK (Gate 1). Every security held at start of day has a close from its vendor
-- for D: US names by ticker in the Yahoo file, Indian names by ISIN in the NSE bhavcopy, mapped
-- through the identifiers valid on D. A missing close would make NAV wrong (stale price).
WITH held AS (
  SELECT DISTINCT security_id FROM tessera.accounting.sod_positions
  WHERE business_date = DATE '{business_date}' AND sod_quantity <> 0
), xref AS (
  SELECT security_id, id_type, id_value FROM tessera.reference.security_xref
  WHERE id_type IN ('TICKER', 'ISIN') AND valid_from <= DATE '{business_date}'
    AND (valid_to IS NULL OR valid_to > DATE '{business_date}')
), priced AS (
  SELECT x.security_id FROM xref x
  JOIN tessera.bronze.vendor_prices_us b
    ON x.id_type = 'TICKER' AND x.id_value = b.symbol
   AND b._source = 'yfinance.us_eod' AND b._business_date = DATE '{business_date}'
  UNION
  SELECT x.security_id FROM xref x
  JOIN tessera.bronze.vendor_prices_in b
    ON x.id_type = 'ISIN' AND x.id_value = b.ISIN
   AND b._source = 'nse.bhavcopy' AND b._business_date = DATE '{business_date}'
)
SELECT h.security_id AS key
FROM held h LEFT ANTI JOIN priced p ON h.security_id = p.security_id

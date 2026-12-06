-- COMPLETENESS, BLOCK (Gate 2). Every position the books hold at EOD has a current silver price
-- for D, or an approved override (blueprint §7.4: "every held security has an EOD price").
WITH held AS (
  SELECT DISTINCT security_id FROM tessera.accounting.positions_eod
  WHERE business_date = DATE '{business_date}' AND quantity <> 0
), priced AS (
  SELECT security_id FROM tessera.market.prices_eod
  WHERE price_date = DATE '{business_date}' AND known_to IS NULL
  UNION
  SELECT security_id FROM tessera.market.price_overrides
  WHERE price_date = DATE '{business_date}'
)
SELECT h.security_id AS key
FROM held h LEFT ANTI JOIN priced p ON h.security_id = p.security_id

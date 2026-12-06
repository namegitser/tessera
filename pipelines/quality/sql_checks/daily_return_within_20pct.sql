-- REASONABLENESS, WARN -> price review queue (Gate 2). The close moved more than 20% from the
-- previous close of the same security and source, and no corporate action goes ex on D (a 2-for-1
-- split halves the price legitimately). Warn, never block: a takeover premium is a real price.
WITH cur AS (
  SELECT security_id, source, price_date, close_price FROM tessera.market.prices_eod
  WHERE price_date <= DATE '{business_date}' AND known_to IS NULL
), ranked AS (
  SELECT security_id, source, price_date, close_price,
         lag(close_price) OVER (PARTITION BY security_id, source ORDER BY price_date) AS prev_close
  FROM cur
), actions AS (
  SELECT DISTINCT security_id FROM tessera.market.corporate_actions
  WHERE ex_date = DATE '{business_date}' AND known_to IS NULL
)
SELECT r.security_id AS key, r.source, r.prev_close, r.close_price,
       r.close_price / r.prev_close - 1 AS daily_return
FROM ranked r LEFT ANTI JOIN actions a ON r.security_id = a.security_id
WHERE r.price_date = DATE '{business_date}' AND r.prev_close > 0
  AND abs(r.close_price / r.prev_close - 1) > 0.20

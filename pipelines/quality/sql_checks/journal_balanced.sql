-- ACCOUNTING, BLOCK (Gate 2). Every journal entry balances: debits = credits, EXACTLY. The columns
-- are DECIMAL(38,10), so the arithmetic is exact and a tolerance would only hide real errors.
SELECT entry_id AS key, sum(debit) - sum(credit) AS imbalance
FROM tessera.accounting.journal_entries
WHERE business_date = DATE '{business_date}'
GROUP BY entry_id
HAVING sum(debit) <> sum(credit)

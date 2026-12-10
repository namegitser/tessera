-- agent_views: the only objects users (and the copilot / query_data) may read (P11 deep dive §4).
-- SECURITY DEFINER: the view reads its base table with the owner's (admin's) rights, and the
-- WHERE clause keeps only rows the invoking user (current_user) is entitled to, from the one
-- entitlement table. Same rules as tessera_core.queries.row_allowed: a fund-level row (book NULL
-- or FUND) needs a whole-fund grant; a book row needs a grant on that book or the whole fund;
-- an unknown book is never visible (fail closed). Apply: make trino-views
CREATE SCHEMA IF NOT EXISTS iceberg.agent_views;

CREATE OR REPLACE VIEW iceberg.agent_views.nav_daily SECURITY DEFINER AS
SELECT t.* FROM iceberg.ops_mart.fact_nav_daily t
WHERE EXISTS (
  SELECT 1 FROM postgresql.security.user_entitlements e
  WHERE e.user_sub = current_user AND e.fund_id = t.fund_id AND e.book_id IS NULL);

CREATE OR REPLACE VIEW iceberg.agent_views.breaks SECURITY DEFINER AS
SELECT t.* FROM iceberg.recon.breaks t
WHERE EXISTS (
  SELECT 1 FROM postgresql.security.user_entitlements e
  WHERE e.user_sub = current_user AND e.fund_id = 'TSR-MASTER'
    AND (t.book_id IS NULL OR t.book_id IN ('FUND', 'TSR-USLS', 'TSR-INEQ', 'TSR-PCRD'))
    AND (e.book_id IS NULL OR (t.book_id NOT IN ('FUND') AND e.book_id = t.book_id)));

CREATE OR REPLACE VIEW iceberg.agent_views.positions_daily SECURITY DEFINER AS
SELECT t.* FROM iceberg.risk_mart.exposures_daily t
WHERE EXISTS (
  SELECT 1 FROM postgresql.security.user_entitlements e
  WHERE e.user_sub = current_user AND e.fund_id = 'TSR-MASTER'
    AND (t.book_id IS NULL OR t.book_id IN ('FUND', 'TSR-USLS', 'TSR-INEQ', 'TSR-PCRD'))
    AND (e.book_id IS NULL OR (t.book_id NOT IN ('FUND') AND e.book_id = t.book_id)));

CREATE OR REPLACE VIEW iceberg.agent_views.pnl_attribution SECURITY DEFINER AS
SELECT t.* FROM iceberg.accounting.pnl_attribution t
WHERE EXISTS (
  SELECT 1 FROM postgresql.security.user_entitlements e
  WHERE e.user_sub = current_user AND e.fund_id = 'TSR-MASTER'
    AND (t.book_id IS NULL OR t.book_id IN ('FUND', 'TSR-USLS', 'TSR-INEQ', 'TSR-PCRD'))
    AND (e.book_id IS NULL OR (t.book_id NOT IN ('FUND') AND e.book_id = t.book_id)));

CREATE OR REPLACE VIEW iceberg.agent_views.var_results SECURITY DEFINER AS
SELECT t.* FROM iceberg.risk_mart.var_results t
WHERE EXISTS (
  SELECT 1 FROM postgresql.security.user_entitlements e
  WHERE e.user_sub = current_user AND e.fund_id = 'TSR-MASTER'
    AND (t.book_id IS NULL OR t.book_id IN ('FUND', 'TSR-USLS', 'TSR-INEQ', 'TSR-PCRD'))
    AND (e.book_id IS NULL OR (t.book_id NOT IN ('FUND') AND e.book_id = t.book_id)));

CREATE OR REPLACE VIEW iceberg.agent_views.stress_results SECURITY DEFINER AS
SELECT t.* FROM iceberg.risk_mart.stress_results t
WHERE EXISTS (
  SELECT 1 FROM postgresql.security.user_entitlements e
  WHERE e.user_sub = current_user AND e.fund_id = 'TSR-MASTER'
    AND (t.book_id IS NULL OR t.book_id IN ('FUND', 'TSR-USLS', 'TSR-INEQ', 'TSR-PCRD'))
    AND (e.book_id IS NULL OR (t.book_id NOT IN ('FUND') AND e.book_id = t.book_id)));

-- Loans all sit in the private credit book: visible with a TSR-PCRD or whole-fund grant.
-- (Created once credit.loan_events / credit.rate_resets exist: the first posting creates them.)
CREATE OR REPLACE VIEW iceberg.agent_views.loan_events SECURITY DEFINER AS
SELECT t.* FROM iceberg.credit.loan_events t
WHERE EXISTS (
  SELECT 1 FROM postgresql.security.user_entitlements e
  WHERE e.user_sub = current_user AND e.fund_id = 'TSR-MASTER'
    AND (e.book_id IS NULL OR e.book_id = 'TSR-PCRD'));

CREATE OR REPLACE VIEW iceberg.agent_views.rate_resets SECURITY DEFINER AS
SELECT t.* FROM iceberg.credit.rate_resets t
WHERE EXISTS (
  SELECT 1 FROM postgresql.security.user_entitlements e
  WHERE e.user_sub = current_user AND e.fund_id = 'TSR-MASTER'
    AND (e.book_id IS NULL OR e.book_id = 'TSR-PCRD'));

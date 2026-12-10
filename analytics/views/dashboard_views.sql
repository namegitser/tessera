-- Dashboard views (P12 step 3): one per Superset / Power BI dataset. Like agent_views (ADR 0021)
-- they are SECURITY DEFINER and keep only the rows current_user is entitled to, so Superset's
-- "impersonate the logged-in user" sees exactly what the MCP tools see. Apply: make trino-views
-- (users may SELECT only agent_views.* and the v_* views: infra/docker/trino/rules.json).

-- NAV control: fact_nav_daily + fund, share class, calendar; prior NAV per share on the PREVIOUS
-- BUSINESS day (dim_date), never the calendar day before. Fund-level: needs a whole-fund grant.
CREATE OR REPLACE VIEW iceberg.ops_mart.v_nav_control SECURITY DEFINER AS
SELECT n.business_date, n.fund_id, f.fund_name, n.share_class_id, s.mgmt_fee_rate, s.perf_fee_rate,
       n.nav, n.nav_per_share, n.shares_outstanding, n.daily_return, n.nav_status, n.nav_version,
       n.residual_base, n.tolerance_flag, d.prev_business_date_us,
       p.nav_per_share AS prev_nav_per_share
FROM iceberg.ops_mart.fact_nav_daily n
JOIN iceberg.ops_mart.dim_fund f ON f.fund_id = n.fund_id
JOIN iceberg.ops_mart.dim_share_class s ON s.share_class_id = n.share_class_id AND s.fund_id = n.fund_id
JOIN iceberg.ops_mart.dim_date d ON d.date_key = n.business_date
LEFT JOIN iceberg.ops_mart.fact_nav_daily p
  ON p.fund_id = n.fund_id AND p.share_class_id = n.share_class_id AND p.business_date = d.prev_business_date_us
WHERE EXISTS (SELECT 1 FROM postgresql.security.user_entitlements e
              WHERE e.user_sub = current_user AND e.fund_id = n.fund_id AND e.book_id IS NULL);

-- Reconciliation: breaks with age bucket, counterparty type and book strategy, per book grant.
CREATE OR REPLACE VIEW iceberg.ops_mart.v_break_ageing SECURITY DEFINER AS
SELECT b.business_date, b.break_id, b.recon_type, b.break_type, b.book_id, k.strategy,
       b.counterparty_id, c.counterparty_type, b.security_id, b.currency, b.diff_base,
       b.abs_diff_base, b.status, b.age_bd,
       CASE WHEN b.age_bd <= 1 THEN '0-1' WHEN b.age_bd <= 3 THEN '2-3'
            WHEN b.age_bd <= 7 THEN '4-7' ELSE '>7' END AS age_bucket,
       b.rule_cause_hint, b.predicted_cause, b.predicted_cause_proba
FROM iceberg.recon.breaks b
LEFT JOIN iceberg.ops_mart.dim_counterparty c ON c.counterparty_id = b.counterparty_id
LEFT JOIN iceberg.ops_mart.dim_book k ON k.book_id = b.book_id
WHERE EXISTS (SELECT 1 FROM postgresql.security.user_entitlements e
              WHERE e.user_sub = current_user AND e.fund_id = 'TSR-MASTER'
                AND b.book_id IN ('TSR-USLS', 'TSR-INEQ', 'TSR-PCRD')
                AND (e.book_id IS NULL OR e.book_id = b.book_id));

-- Exposure: per book and security, with gross/net building blocks (gross = sum |mv_base|,
-- net = sum mv_base; Domain 22.7: golden day gross 185,405.33, net 138,405.33 for equities).
CREATE OR REPLACE VIEW iceberg.risk_mart.v_exposure_daily SECURITY DEFINER AS
SELECT x.business_date, x.book_id, k.strategy, x.security_id, x.asset_class, x.sector, x.country,
       x.currency, x.quantity, x.market_value_local, x.market_value_base,
       abs(x.market_value_base) AS gross_mv_base, x.beta_mkt, x.spread_duration
FROM iceberg.risk_mart.exposures_daily x
JOIN iceberg.ops_mart.dim_book k ON k.book_id = x.book_id
WHERE EXISTS (SELECT 1 FROM postgresql.security.user_entitlements e
              WHERE e.user_sub = current_user AND e.fund_id = k.fund_id
                AND (e.book_id IS NULL OR e.book_id = x.book_id));

-- Private credit: a GOLD view over the loan book so the dashboard never reads silver directly
-- (P12 pitfall): each loan's exposure with its current rate reset. Needs a TSR-PCRD grant.
CREATE OR REPLACE VIEW iceberg.risk_mart.v_loan_daily SECURITY DEFINER AS
SELECT x.business_date, x.security_id AS loan_id, x.principal_outstanding, x.undrawn_commitment,
       x.market_value_base, x.spread_duration, r.period_start, r.period_end, r.ref_rate, r.spread,
       r.floor, r.all_in_rate, r.computed_interest
FROM iceberg.risk_mart.exposures_daily x
LEFT JOIN iceberg.credit.rate_resets r
  ON r.loan_id = x.security_id AND r.is_current AND x.business_date >= r.period_start
 AND x.business_date < r.period_end
WHERE x.asset_class = 'LOAN'
  AND EXISTS (SELECT 1 FROM postgresql.security.user_entitlements e
              WHERE e.user_sub = current_user AND e.fund_id = 'TSR-MASTER'
                AND (e.book_id IS NULL OR e.book_id = 'TSR-PCRD'));

-- Data operations (P12, Kavita): every job run, from the run record each Spark job writes
-- (meta.job_runs). Operational metadata, no fund data: any user with an entitlement may read it.
CREATE OR REPLACE VIEW iceberg.ops_mart.v_pipeline_runs SECURITY DEFINER AS
SELECT r.business_date, r.dag_id, r.task_id, r.job_name, r.status, r.try_number,
       r.started_at, r.ended_at, r.duration_s, r.error
FROM iceberg.meta.job_runs r
WHERE EXISTS (SELECT 1 FROM postgresql.security.user_entitlements e WHERE e.user_sub = current_user);

-- AI operations (P12, the AI team): per agent per day from the agent run record (agent.runs,
-- one row per run, L1), read live through Trino's Postgres catalog. Aggregates only: subjects
-- (document and break ids) stay in Postgres.
CREATE OR REPLACE VIEW iceberg.ops_mart.v_ai_ops_daily SECURITY DEFINER AS
SELECT CAST(r.started_at AS date) AS run_date, r.agent,
       count(*) AS runs, count_if(r.status = 'ERROR') AS errors,
       count_if(r.status = 'INTERRUPTED') AS paused_for_human,
       sum(r.llm_calls) AS llm_calls, sum(r.tokens_in) AS tokens_in, sum(r.tokens_out) AS tokens_out,
       approx_percentile(r.latency_ms, 0.95) AS p95_latency_ms
FROM postgresql.agent.runs r
WHERE EXISTS (SELECT 1 FROM postgresql.security.user_entitlements e WHERE e.user_sub = current_user)
GROUP BY CAST(r.started_at AS date), r.agent;

-- Eval scores over time (P13 §10: ai.eval_records; canary rows carry the suite 'canary:<suite>').
CREATE OR REPLACE VIEW iceberg.ops_mart.v_eval_scores SECURITY DEFINER AS
SELECT CAST(v.run_at AS date) AS run_date, v.run_at, v.suite, v.score, v.threshold, v.passed,
       v.prompt_version, v.graph_version
FROM postgresql.ai.eval_records v
WHERE EXISTS (SELECT 1 FROM postgresql.security.user_entitlements e WHERE e.user_sub = current_user);

-- Human review outcomes (the override rate): extraction items by day and decision.
CREATE OR REPLACE VIEW iceberg.ops_mart.v_review_outcomes SECURITY DEFINER AS
SELECT CAST(q.created_at AS date) AS created_date, q.doc_type, q.status, count(*) AS items
FROM postgresql.docs.review_queue q
WHERE EXISTS (SELECT 1 FROM postgresql.security.user_entitlements e WHERE e.user_sub = current_user)
GROUP BY CAST(q.created_at AS date), q.doc_type, q.status;

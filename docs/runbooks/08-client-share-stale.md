# 08 — Investor share not updated after sign-off
**Alert(s):** `ClientShareStale` · **Severity:** sev2 · **Dashboard:** Ops Control Tower → NAV · **Owner:** fund accounting, data engineering

## Symptom
NAV is SIGNED_OFF, but the investor-facing share (Snowflake `client_share.investor_nav`, Phase 14) still shows an older date.

## Impact
Investors see a stale NAV; a client-service incident. No accounting impact.

## First checks
1. NAV status for the date: `SELECT nav_status, nav_version FROM iceberg.ops_mart.v_nav_control WHERE business_date = DATE '<D>'`.
2. Did the sign-off Dataset event fire (Airflow, `nav_signoff_apply`)?
3. Logs of the `client_share_publish` task; Snowflake auth errors.

## Likely causes
1. Sign-off incomplete (the checker step is missing).
2. The Dataset trigger did not fire.
3. Snowflake credentials expired.

## Fix steps
- Complete maker–checker in the ops console, or re-trigger `client_share_publish` for the date.
- **Never** publish a DRAFT NAV to investors.

## Verify
`client_share.investor_nav` latest date = the business date; the alert resolves.

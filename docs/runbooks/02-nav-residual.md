# Runbook 2: NAV residual above threshold

**Alert:** SEV1 incident `accounting.nav.residual_within_threshold` from the NAV_RESIDUAL gate
(eod_close node 10, task `nav_and_attribution.nav_residual`). The attribution could not explain the
day's NAV change within the configured limit (`engines/config.yaml`; blueprint §6.6). The NAV stays
DRAFT; nothing is published; ops_mart is not refreshed.

## Check (10 minutes)
1. How big, which class? The incident's `unexpected_sample` lists `fund:class`; the residual itself:
   `SELECT share_class_id, nav, daily_return, attribution_residual FROM tessera.accounting.nav
   WHERE business_date = DATE 'D'` (Spark SQL or the copilot).
2. Are the books complete? Positions for D exist (`SELECT count(*) FROM
   tessera.accounting.positions_eod WHERE business_date = DATE 'D'`). **Empty books with a NAV is
   the classic case** (seen live in S26/S27: no trades known by k(D), NAV moved −665k unexplained).
3. Did Gate 2 warn? `SELECT check_name, status, unexpected_sample FROM tessera.meta.dq_results
   WHERE business_date = DATE 'D' AND gate = 'GATE_2'`: a reasonableness warning (price ×10) or an
   IBOR = ABOR mismatch usually explains it.
4. Unapplied corporate actions? `SELECT * FROM tessera.ops_mart.fact_unapplied_corp_actions WHERE
   business_date = DATE 'D'`.

## Likely causes and fixes
| Cause | Fix |
| --- | --- |
| Missing positions or trades (books incomplete) | Fix the input (late trade file, conform run with the right k), re-run from node 4 |
| Bad price (fat finger, stale vendor) | Price override with maker–checker (`market.price_overrides`), re-run pricing → NAV |
| Corporate action not applied | Apply it (node 5), re-run books |
| A genuine new P&L source attribution does not model | Document it; raising the threshold needs an ADR, never a quiet config edit |

## Verify
Re-run `nav_and_attribution` (clear the group): `nav_residual` green, the incident's
`occurrences` stops growing and you RESOLVE it with the cause. The NAV pack shows the explanation.

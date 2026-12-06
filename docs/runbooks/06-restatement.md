# Runbook 6: restatement required after a late trade

**Trigger:** a trade for date D arrives after k(D) = D+1 07:00 IST. The late-trade listener inserts
a `meta.restatement_requests` row and starts the `restatement` DAG (P06 step 19). The DAG re-runs
the engine chain for each affected signed-off date in an Iceberg branch and records the diff in
`accounting.restatements` (P03 §10). This runbook is the human part: deciding whether to reissue.

## Check (15 minutes)
1. What came in? `docker exec tessera-postgres-1 psql -U ops -d ops -c "SELECT trade_id,
   trade_version, trade_date, status, dag_run_id FROM meta.restatement_requests ORDER BY
   detected_at DESC LIMIT 10"`.
2. Did the DAG finish? Airflow UI → `restatement` → the run with that `dag_run_id`. `restate` logs
   one line per date: NAV not signed off (the next close includes the trade: nothing to do) or the
   decision.
3. The decision per date: `SELECT business_date, diff, diff_pct, decision FROM
   tessera.accounting.restatements ORDER BY restated_knowledge_cutoff DESC`. NO_CHANGE / CORRECT_FORWARD (below
   0.5% materiality: the published NAV stays the dealing NAV, the correction flows into the next
   NAV) / RESTATE (above: reissue needs approval).

## Fix
| Decision | Action |
| --- | --- |
| NO_CHANGE, CORRECT_FORWARD | Nothing to publish. Note the record in the NAV pack of the next day; requests are DONE |
| RESTATE | The fund accountant reviews the diff and the explaining trades; if approved: `make restate DATE=D APPROVE=1` (fast-forwards the branch: NAV version n+1 as DRAFT), then the normal REVIEW → SIGN_OFF with maker–checker; signing it off marks version n RESTATED and triggers `client_share_publish` again |
| The DAG failed | Read the `restate` log; the requests stay RUNNING with the run id. Fix, then clear `restate` (each date is idempotent: branches are dropped on exit) |

Never edit the published partition by hand: both versions are kept forever (Domain Doc 13.10).

## Verify
`accounting.nav` for D has the old version (RESTATED, known_to set) and the new one (SIGNED_OFF);
`meta.restatement_requests` rows are DONE; a duplicate Kafka event for the same trade version
started no second run (unique key).

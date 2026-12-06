# Runbook 1: broker file missing at the cut-off

**Alert:** SEV2 incident `task_failed:wait_for_inputs.<counterparty>_delivered` (or
`delivery_missing:<source>` from `sftp_fetch`) on `ops.incidents.v1`. eod_close stopped at node 1:
everything downstream is `upstream_failed`. The counterparty's `.done` marker was not on the SFTP
drop by 21:00 fund time (blueprint §7.3; P06 deep dive §3). NAV for the date is not produced.

## Check (5 minutes)
1. Which file? `docker exec tessera-postgres-1 psql -U ops -d ops -c "SELECT task_id, summary,
   occurrences FROM ops.incidents WHERE status='OPEN' AND severity='SEV2' ORDER BY updated_at DESC"`.
2. Is the data there without its marker? List the drop:
   `sftp -i .secrets/sftp/tessera_ingest -P 2222 tessera_ingest@localhost` then `ls pb_alpha/`.
   Data files without `PB_ALPHA_<YYYYMMDD>.done` = the sender crashed mid-upload: never load them.
3. Was it a holiday for the counterparty? Check its calendar (a known closure is not an incident).
4. Did OUR side break? `docker logs tessera-sftp-1 | tail`, and the sensor's log in the Airflow UI
   (connection refused or auth failure is ours, not theirs).

## Likely causes and fixes
| Cause | Fix |
| --- | --- |
| Counterparty late | Call or email the operations contact; when the file and `.done` arrive, clear node 1 (`airflow tasks clear eod_close -t wait_for_inputs -s D -e D --downstream`) and the close continues |
| Upload incomplete (no `.done`) | Ask for a full re-send; never hand-load partial files |
| Our SFTP down or key rotated | Fix the container or key (`.secrets/sftp/`), clear node 1 |
| Known closure | Resolve the incident with the reason; the recon for that counterparty is skipped for the date |

## Verify
Node 1 green, the file appears in `meta.ingestion_manifest` with status VALIDATED or LOADED, Gate 1
passes, and the incident is set to RESOLVED with a note. A re-run of `sftp_fetch` for the date
inserts nothing new (idempotent manifest checksums).

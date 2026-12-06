# Runbook 4: Flink checkpoints are failing

**Symptoms:** UI → Checkpoints shows failed checkpoints; after the tolerable-failure limit the job
restarts. Iceberg tables (`trading.positions_intraday`, `market.ticks_1min`) stop growing, because
the Iceberg sink commits only on a completed checkpoint. Redis keeps updating meanwhile.

## Check
1. Failure message per checkpoint: `curl -s localhost:8082/jobs/<jid>/checkpoints | jq '.history[] | {id,status,failure_message}'`.
2. S3 (SeaweedFS) reachable from the containers? `docker exec tessera-flink-taskmanager-1 curl -s http://seaweedfs:8333/healthz`.
3. Credentials present in BOTH Flink containers? `docker exec tessera-flink-jobmanager-1 env | grep TESSERA_S3` (the job's
   main() builds the Iceberg catalog on the JobManager: P04 found commits failing when only the TaskManager had them).
4. Checkpoint duration and alignment time growing? UI → Checkpoints → History (a few seconds is normal here).

## Likely causes and fixes
| Cause | Fix |
| --- | --- |
| `Unable to load credentials` in an Iceberg writer | Put the S3 settings in the JobManager's environment too; recreate the profile; resubmit |
| S3 down or full | Start SeaweedFS / free space; checkpoints resume; the committer re-commits pending files exactly once |
| Declined checkpoint right after start ("not all tasks running") | Harmless; the next one completes |
| Very slow alignment (backpressure) | Fix the slow sink first (runbook 3); consider unaligned checkpoints |

After recovery, verify exactly-once: `make flink-drill` style checks (no duplicate
(book, security, snapshot_ts) rows; quantities match SOD + net trades).

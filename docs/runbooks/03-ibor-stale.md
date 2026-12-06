# Runbook 3: live positions are stale (`IborPositionsStale`)

**Alert:** `tessera_ibor_trade_lag_ms` > 60 s for 1 minute while trade records are waiting in
`trading.trade_events.v1` (blueprint §14.3 SLO: positions < 60 s behind the trade stream, 99% of
minutes). Screens, the copilot and the MCP `get_positions` tool are showing old numbers.

## Check (5 minutes)
1. Is the job running? `curl -s localhost:8082/jobs/overview` (UI: http://localhost:8082).
   RESTARTING or FAILED → go to runbook 4 if checkpoints are the cause, else read
   `curl -s localhost:8082/jobs/<jid>/exceptions`.
2. Is it backpressured? UI → job graph → the red/high "Backpressured" vertex. The usual culprit is
   the `redis` sink (Redis down or slow) or an Iceberg writer (S3 slow).
3. Is Redis up? `docker exec tessera-redis-1 redis-cli ping` and `HGETALL ibor:meta` (job_version,
   started_at: a recent start means the job restarted).
4. Is the trade topic moving? Consumer lag of group `tessera-positions`:
   `docker exec tessera-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group tessera-positions`.

## Likely causes and fixes
| Cause | Fix |
| --- | --- |
| Job restarting in a loop | Read the exception; fix config (e.g. missing S3 credentials on the JobManager, seen in P04) and resubmit from the latest checkpoint |
| Redis down | Start it; the sink retries and the job catches up (overwrites: nothing double counts) |
| TaskManager lost | `docker start tessera-flink-taskmanager-1`; the job restores from the last checkpoint |
| Burst of trades | Wait: lag falls as the backlog clears; if it does not, raise parallelism (savepoint redeploy) |

Positions in Redis converge after recovery (idempotent overwrites, ADR 0015). Official numbers are
the ABOR's, never Redis: tell users the live screen is indicative until fresh.

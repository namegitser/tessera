# 0015. Redis key layout for live positions

Status: Accepted · Date: 2026-12-06 (P04)

## Context
Screens, the copilot and the MCP server (Phase 11) read live positions in milliseconds. The Flink
job writes them with at-least-once delivery (after a restart it replays from the last checkpoint),
and the production target is ElastiCache in cluster mode.

## Decision
We will write overwrites only, in three key families:
- `pos:{<book_id>}` HASH: security_id -> JSON row (qty, avg_cost, last_price, mv_local, ccy,
  unrl_pnl_local, day_pnl_local, mv_base, as_of_event_ts);
- `pnl:{<book_id>}` HASH: day_pnl_base, unrl_pnl_base, long/short MV, gross, net, as_of_event_ts;
- `tick:<security_id>` HASH: price, ccy, event_time, seq; plus `ibor:meta` (job_version, started_at).
The `{book_id}` braces are a Redis Cluster hash tag: both keys of a book share a slot, so one
`MULTI/EXEC` updates them together. Decimals are plain strings rounded once to 2 dp (HALF_UP,
ADR 0007); state keeps full precision.

## Alternatives considered
- **Increments (HINCRBY/HINCRBYFLOAT) of deltas.** Not idempotent under replay (a restart double
  counts), and HINCRBYFLOAT is binary floating point.
- **One key per position (`pos:<book>:<security>`).** Simpler, but a book read needs SCAN or a
  separate index, and the book total cannot be updated atomically with its rows in cluster mode.
- **Redis JSON/streams modules.** Extra module dependency for no gain at ~235 positions.

## Consequences
- Replays converge to the same values (idempotent overwrite); for a few seconds after a restart a
  value may be older than one shown before (acceptable for an indicative screen; a compare-and-set
  on as_of_event_ts would close it).
- Readers parse JSON per security; the MCP `get_positions` tool reads one hash per book.
- `allkeys-lru` with 128 MB locally is ample; production sizes the cache explicitly.

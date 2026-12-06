# 0014. IBOR start-of-day rebase from the ABOR

Status: Accepted · Date: 2026-12-06 (P04)

## Context
The Flink positions job (the IBOR) folds trades into live positions. Taken literally, the blueprint
job has no corporate-action input and the trade topic keeps only 30 days. That breaks three ways:
a job that loses its state cannot rebuild holdings older than 30 days (cold start); on a split day
the ticks are split-adjusted but the position is not (Part 22: a fake +12,250 on Stock B); and the
IBOR's approximations (average cost vs FIFO, near-simultaneous trade order) drift forever.

## Decision
We will rebase the IBOR every morning to the official books. `build_sod_positions` takes
`accounting.positions_eod(D-1)`, applies the corporate actions ex D in projection mode (quantity x
ratio, cost / ratio, previous close / ratio) with the previous FX fixing, writes
`accounting.sod_positions` (the record) and publishes the same rows to the compacted topic
`ibor.sod_positions.v1`. In Flink, `PositionFunction` keeps SOD + today's deltas and re-folds on
every change: a newer or a corrected same-date SOD replaces the baseline and drops deltas dated
before it; a delta dated before the baseline goes to a `pre-sod` side output (restatement belongs
to the ABOR). Before any ABOR exists, the seed holdings bootstrap the SOD (`make sod FROM_SEED=1`).

## Alternatives considered
- **Replay the whole trade history.** Impossible past the 30-day retention, and splits still need
  a corporate-action input.
- **Feed corporate actions into Flink.** Duplicates the Phase 03 engine in Java, and still drifts.
- **Iceberg streaming source for the SOD table** (the phase doc). Same data, but brings Hadoop, S3
  and catalog wiring into the job for one small daily batch; the compacted topic reuses the job's
  existing Kafka/Avro path (#141). Revisit if the job's Iceberg wiring makes it free.

## Consequences
- Cold start = latest SOD + today's trades from Kafka; splits never create fake P&L.
- The IBOR can be wrong for at most one day; the nightly IBOR-ABOR check (quantity, local MV)
  catches it.
- The SOD must exist before the market opens: an `eod_close` dependency in Phase 06.
- A missing FX rate fails the build (a default of 1 once showed INR as USD).

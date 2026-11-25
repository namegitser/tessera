# 0004. Flink for streaming state, Spark for batch

Status: Accepted · Date: 2026-11-25

## Context
Tessera has two kinds of processing (blueprint §4.1). Intraday positions and P&L must update
within seconds as trades and ticks arrive, which needs per-key running state (one position
per book and security), event-time handling and exactly-once results. The end-of-day close
is set-based, partitioned by business date, must be re-runnable for any past date, and must
also run as serverless jobs in AWS (Glue).

## Decision
We will use Apache Flink (Java, DataStream API) for the streaming path and Apache Spark
(PySpark) for batch. Flink's intraday positions are indicative (the IBOR); the official
positions for NAV come from the Spark batch engines (the ABOR), and the two are reconciled
every evening.

## Alternatives considered
- **Spark Structured Streaming for both.** One engine is attractive, but it is micro-batch,
  and per-key state with timers is less natural than Flink's keyed state; event-time
  handling and checkpoint-aligned exactly-once sinks are first-class in Flink.
- **Flink for both (streaming and batch).** Flink can run batch, but the PySpark ecosystem
  (Glue, Great Expectations, Feast's Spark store, notebooks) and the target employer's stack
  are Spark-centred for batch.
- **Kafka Streams for streaming.** Light and Kafka-native, but tied to Kafka in and out and
  weaker for joining multiple streams with broadcast reference data and writing to Iceberg.
- **Everything batch (Kappa avoided entirely).** Rejected: intraday exposure is a real
  front-office requirement and a stated goal of the project.

## Consequences
- Two engines to learn and operate; each does the job it is best at.
- The IBOR–ABOR consistency check becomes a daily test of the streaming job.
- Spark 3.5 runs on JDK 17 while Flink and services use Java 21 (ADR 0011).

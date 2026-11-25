# 0003. Kafka over Kinesis and RabbitMQ

Status: Accepted · Date: 2026-11-25

## Context
Trades and price ticks are produced continuously and consumed by several independent
readers: the Flink positions job, the bronze sink, Redis writers and later agents. Readers
must be able to stop, restart and **replay** history to rebuild state, events for one book
must stay in order, and schemas must not break readers silently (blueprint §4.2).

## Decision
We will use Apache Kafka in KRaft mode (no ZooKeeper) with Avro messages registered in the
Confluent Schema Registry under BACKWARD compatibility. Topics are named
`<domain>.<entity>.v<major>`, created by script (auto-creation is disabled), and
producers use `acks=all` with idempotence enabled. Amazon MSK runs it in AWS.

## Alternatives considered
- **Amazon Kinesis Data Streams.** Simpler to operate on AWS, but it ties the design to one
  cloud, has no local equivalent with the same API for the laptop-first workflow, keeps data
  for a shorter default period, and has a smaller tooling ecosystem (Flink, Spark, Connect
  and Schema Registry all treat Kafka as first-class).
- **RabbitMQ.** A queue, not a replayable log: messages are removed once acknowledged, so a
  new consumer cannot rebuild state from history and a reprocessing bug cannot be fixed by
  replaying.
- **Redpanda.** Kafka-API compatible and lighter on a laptop. Reasonable, but it is a
  different product to operate than MSK; Apache Kafka keeps local and cloud the same.

## Consequences
- Any consumer can be added later and catch up from the log; state can be rebuilt by
  replay, and compacted topics hold the latest value per key (security master).
- Per-key ordering comes from partitioning by key; ordering across keys is not guaranteed.
- Schemas evolve only in compatible ways; breaking changes need a new major topic.
- Locally there is one broker, so `acks=all` proves nothing about replication; durability
  is tested on MSK with replication factor 3.

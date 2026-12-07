# Architecture Decision Records

One short file per decision that had a credible alternative (blueprint §2.6). ADRs are
immutable once accepted: a changed mind is a new ADR that supersedes the old one, so the
reasoning history survives. Copy [0000-template.md](0000-template.md) to start one.

**Numbering:** take the next free number from this index *when you write the ADR*, add it
here in the same pull request, and reference ADRs by number + slug. Numbers reserved for the
blueprint's planned ADRs stay reserved.

| # | Decision | Status | Phase |
|---|---|---|---|
| [0001](0001-monorepo.md) | Monorepo over polyrepo | Accepted | P00 |
| [0002](0002-iceberg.md) | Apache Iceberg over Delta Lake and Hudi | Accepted | P00 |
| [0003](0003-kafka.md) | Kafka over Kinesis and RabbitMQ | Accepted | P00 |
| [0004](0004-flink-and-spark.md) | Flink for streaming state, Spark for batch | Accepted | P00 |
| [0005](0005-bitemporal-data-model.md) | Bitemporal data model (incl. CANCEL terminal, #25) | Accepted | P02 |
| [0006](0006-airflow-over-step-functions-and-dagster.md) | Airflow 3.3 orchestrates the close (over Step Functions and Dagster) | Accepted | P06 |
| [0007](0007-decimal-arithmetic-for-money.md) | Decimal arithmetic for money, rounding policy, engines as pure functions | Accepted | P03 |
| 0008 | Deterministic tools for agents | Reserved | P10 |
| 0009 | Postgres + pgvector over a dedicated vector database | Reserved | P11 |
| 0010 | Kubernetes (EKS) for services, managed services for data | Reserved | P14 |
| [0011](0011-spark-3.5-on-jdk17.md) | Spark 3.5 on JDK 17; services on Java 21 | Accepted | P00 |
| [0012](0012-seaweedfs-local-s3.md) | SeaweedFS as the local S3 store (MinIO is gone) | Accepted | P00 |
| [0013](0013-nav-valuation-point-two-closes.md) | NAV valuation point: each market at its own close, NAV next morning (k = D+1 07:00 IST) | Accepted | P02 |
| [0014](0014-ibor-start-of-day-rebase.md) | IBOR start-of-day rebase from the ABOR | Accepted | P04 |
| [0015](0015-redis-live-position-keys.md) | Redis key layout for live positions | Accepted | P04 |
| [0016](0016-reconciliation-rules-and-tolerances.md) | Reconciliation rules and tolerance semantics | Accepted | P05 |
| [0017](0017-fault-log-isolation.md) | Fault-log isolation: the answer key stays out of the platform | Accepted | P05 |
| [0018](0018-float64-in-the-risk-engine.md) | float64 inside the risk engine, Decimal at its boundaries | Accepted | P07 |
| [0019](0019-feast-in-its-own-environment.md) | Feast in its own environment, a Parquet offline store, the feature server as the read path | Accepted | P09 |
| [0020](0020-custom-fastapi-onnx-model-server.md) | A custom FastAPI + ONNX Runtime model server, over BentoML and KServe | Accepted | P09 |
| [0021](0021-entitlements-in-trino-definer-views.md) | Entitlements enforced in Trino by definer views over one grants table; Keycloak for identity | Accepted | P11 |

Next free number: **0022**.

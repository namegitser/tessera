# services/: rules for coding agents

JVM services (Kotlin + Spring Boot 4) and, later, Python services (FastAPI). Root
`AGENTS.md` applies too.

## Contracts it must honour
- REST APIs: OpenAPI generated from code and stored in `contracts/`; breaking changes need a
  new API version. Errors use RFC 7807 problem details.
- Kafka: Avro schemas in `contracts/avro/`; producers use `acks=all` and idempotence.

## Rules
- Every database schema change is a **new** Flyway migration (`V<n>__description.sql`), never
  an edit of an existing one.
- Money: `BigDecimal` built from strings, compared with `compareTo`, divided only with an
  explicit scale and `RoundingMode`. Postgres columns `NUMERIC(38,10)`.
- `GET` endpoints have no side effects; lookup-or-create is a `POST`.
- Database and Kafka writes that must agree use the transactional outbox pattern.
- Versions only in `gradle/libs.versions.toml`; modules use `libs.<alias>`.
- Integration tests use Testcontainers (real Postgres/Kafka), not in-memory fakes.

## Commands
`./gradlew test` · `./gradlew ktlintCheck` · `./gradlew --stop` after building (frees ~1 GB)

Security master (P01): `make secmaster-run` (port 8090, loads `.env`; relay on unless
`TESSERA_RELAY_ENABLED=false`) · `make topics` · `make schemas` (registers every value schema from
`infra/docker/kafka/topics.yaml`; producers never auto-register) · `make compaction-demo`.
`./gradlew --stop` also stops a service started with `bootRun`: stop the service first, or don't.
Steward endpoints: `POST /securities` (create), `POST /securities/resolve`,
`POST /securities/{id}/activate` (completes currency, primary MIC, ticker; one version + one event).

## Definition of done
Root definition, plus: `./gradlew ktlintCheck test` green; new endpoints covered by a
MockMvc or HTTP test.

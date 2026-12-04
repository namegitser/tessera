# Conventions

Rules every component follows. Source: blueprint §1.4 and §2.5, plus decisions recorded in ADRs.

## Versions

| What | Where it is pinned |
|---|---|
| Runtimes (Python 3.12, Java 21 for services, Java 17 for Spark, Node 22) | `.tool-versions`, `.nvmrc` |
| Python libraries | `uv.lock` (one lock for the whole workspace) |
| JVM libraries | `gradle/libs.versions.toml` |
| Container images | exact tags in `infra/docker/docker-compose.yml` |

Spark 3.5 runs on JDK 17. Services and simulators run on Java 21. The Makefile sets `JAVA_HOME` for Spark targets. Spark 3.5 matches AWS Glue 5.0 (Spark 3.5 on Java 17).

## Identifiers, time and money

| Topic | Rule |
|---|---|
| Identifiers | Internal `security_id` (UUID) plus external IDs (ISIN, CUSIP, FIGI, ticker) in a cross-reference table |
| Time | Timestamps stored in UTC. Business dates are `DATE` in the fund calendar. Convert to local time only for display. In Python use `datetime.now(UTC)`; ruff's `DTZ` rules reject naive datetimes. |
| Money | `DECIMAL(38,10)` in tables, `Decimal` in Python (built from strings, via `tessera_core.money`), `BigDecimal` in Java/Kotlin. Never float. A currency code sits beside every amount. Round once, half-up, when an amount is booked: 2 decimals for amounts, 4 for NAV per share. |
| Money in JSON | Serialised as strings (`"22420.00"`), because many JSON parsers turn numbers into doubles |

## Naming

- Tables: snake_case, `<namespace>.<entity>`, for example `trading.trades`. Catalog name in code: `tessera`.
- Kafka topics: `<domain>.<entity>.v<major>`, for example `trading.trade_events.v1`. Auto-creation is disabled; topics are created by script.

## Bronze tables

Bronze stores exactly what arrived, append-only, never updated or deleted. Every bronze table carries these metadata columns:

| Column | Type | Meaning |
|---|---|---|
| `_ingest_id` | string | `sha256(source ‖ checksum)` as hex: one per landed file, identical for identical bytes, so re-loads are no-ops (P02) |
| `_source` | string | Source system, for example `pb_alpha`, `stooq` |
| `_file_name` | string, nullable | Original file name, if the data came as a file |
| `_received_at` | timestamptz (UTC) | When the platform received the record: the Kafka **LogAppendTime** for streamed records, the fetch/landing time for files and API responses. It is the knowledge time for that record. |
| `_business_date` | date | The business date the data is for |
| `_schema_version` | int | Version of the source layout |
| `_ingest_date` | date | **UTC date of `_received_at`**, always computed by the shared helper, never by hand |

Partition spec: `identity(_source), identity(_ingest_date)`. A data-quality check asserts `_ingest_date = date(_received_at in UTC)`. Silver and gold tables use Iceberg hidden partitioning on business columns instead (for example `months(trade_date)`).

## Logs, branches, commits

- Logs: JSON with `trace_id`, `business_date`, `fund_id`, `job_id`.
- Branching: trunk-based; short-lived branches; pull requests to `main`; squash merge.
- Commits: Conventional Commits (`feat:`, `fix:`, `chore:`, `docs:`, `test:`).

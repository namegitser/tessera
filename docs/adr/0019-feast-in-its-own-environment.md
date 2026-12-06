# 0019. Feast in its own environment, a Parquet offline store, and the feature server as the read path

Status: Accepted · Date: 2026-12-07 (P09 session 2) · Decided by the owner

## Context
Phase 09 serves online features with Feast (blueprint §8.7, P09 deep dive §6). Feast 0.69 (current)
requires pandas < 3, while the whole workspace runs pandas 3.1.2; the only Feast that resolves next
to pandas 3 is 0.20 (2022). Feast's Spark offline store additionally requires pyspark >= 4.0, and
Tessera runs Spark 3.5 (decision #1).

## Decision
- **Feast runs in its own environment**, never in `uv.lock` (the same pattern as Airflow, decision
  #27): `uv run --no-project --with "feast[redis]==0.69.0"` locally (make feast-*), a separate
  `/opt/feast-venv` in the Airflow image for the `feast_materialize` task.
- **Offline store = Parquet exported from Iceberg** by Tessera's own Spark 3.5 job (`feast_export`):
  one small file per view and day, timestamp `as_of_ts` (knowledge time, so Feast's point-in-time
  join inherits the bitemporal guarantee). Online store = the core Redis.
- **The model server reads online features through Feast's feature server** (`feast serve`, its
  documented HTTP protocol), one request per batch with a 20 ms budget; over budget or on error the
  response is `degraded`. It does not decode Feast's internal Redis key/value layout.
- On-demand features use the one shared function in `tessera_features` (e.g. `tick_return_z`).

## Alternatives considered
- **Downgrade the workspace to pandas 2.3:** Feast installs normally, but every package moves and
  future upgrades are blocked by Feast.
- **No Feast, Tessera's own Redis hashes:** fewer moving parts, but departs from the named tool.
- **Feast's Spark offline store with pyspark 4 in the Feast env:** a second Spark on an 8 GB laptop.
- **Reading Feast's Redis format directly in the server:** saves one hop, couples the server to
  Feast internals (key serialisation, hashed field names, protobuf values).

## Consequences
- One extra local hop (server -> feature server -> Redis) on the online path; batches amortise it.
- `make feast-parity DATE=…` checks online == offline for every entity of a day.
- Feast 0.69's feature-view TTL applies to offline joins only; online expiry is a Redis setting.

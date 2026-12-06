# 0005. Bitemporal data model: valid time plus knowledge time on every correctable fact

Status: Accepted · Date: 2026-12-05 (includes open question #25)

## Context
Trades are amended, cancelled and booked late; vendors correct prices. A NAV published on the
morning after D was computed from what Tessera *knew* at its knowledge cut-off k (ADR 0013); when a
late trade arrives later, the fund must answer three questions for any book and date: what is true
now, what did we believe when we published, and which facts explain the difference (blueprint
§5.5, §6.2; Domain Doc Part 4.4 restatement). The answer must be reproducible years later, after
compaction, snapshot expiry and backfills, and computable in plain SQL by any engine (Spark now,
Athena/Snowflake later).

## Decision
We will store two time axes on every correctable silver fact: valid time (`valid_from`/`valid_to`,
for trades `valid_from = trade_date`) and knowledge time (`known_from`/`known_to`), plus
`is_current = known_to IS NULL`. The rules:

1. `known_from` is the fact's bronze `_received_at` (for trades the Kafka broker's LogAppendTime,
   #56), never a job's clock, so a re-run produces identical rows.
2. The knowledge interval is half-open, `[known_from, known_to)`: no instant sees two versions.
3. A correction never overwrites: it closes the believed version (`known_to` = the new version's
   `known_from`) and inserts the new one, in one Iceberg MERGE.
4. A CANCEL is a version with `status = CANCELLED` and `signed_quantity = 0`, never a negative
   quantity (the closed predecessor already stops counting; a negative would reverse twice).
5. **CANCEL is terminal (#25).** A version arriving after a cancel is quarantined as
   `AFTER_CANCEL`; it is never believed. Reopening a trade means booking a new trade.
6. A version that arrives after a higher version was already believed (out of order) is
   quarantined as `STALE_VERSION`: the highest version wins. (The P02 doc suggested storing it in
   `trading.trades` with an empty interval; quarantine keeps the same audit trail without a flag
   column in the main table.)
7. Events that fail decoding, validation or security resolution go to
   `trading.trades_quarantine` with a reason, never silently dropped.

Queries: `docs/bitemporal-queries.md`; helpers `as_of(df, k)` and `restatement_diff(df, d, k)`.

## Alternatives considered
- **Iceberg time travel only.** Records when bytes were written, per commit, and disappears with
  `expire_snapshots`; a backfill gets today's snapshot time. Wrong clock for "what did the business
  know", and not joinable across tables. Kept as a debugging safety net.
- **SCD Type 2 with one time axis.** Can say what was valid when, or what was known when, not
  both; a late trade (valid 16 March, known 17 March) cannot be placed correctly for a NAV at k.
- **Event sourcing with replay.** Rebuild state by replaying events up to k. Correct, but every
  as-was query becomes a replay job; ad-hoc SQL and BI tools cannot do it, and it is slow at scale.

## Consequences
- Easier: as-was and restatement queries are three short SQL statements; the history survives
  compaction and expiry; re-runs are idempotent by construction.
- Harder: wider rows, a two-kind MERGE (INSERT new versions, CLOSE the replaced one) that must keep
  `(trade_id, version)` unique per batch (Iceberg's MERGE cardinality rule), and every consumer
  must filter on knowledge time (`is_current` or `as_of`), or it double-counts versions.
- Must do: property tests (knowledge intervals never overlap; re-runs change nothing), the
  quarantine reviewed by data ops (P10), the sink scheduled before conform (#56, P06), and Phase 03
  copies each run's k onto the NAV row.
- Revisit if a regulator or client needs a reopened-after-cancel workflow (would replace rule 5).

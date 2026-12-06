# Bitemporal queries on `trading.trades`

Every trade version carries two clocks (blueprint §5.5):

| Clock | Columns | Question |
| --- | --- | --- |
| Valid (business) time | `trade_date` (= `valid_from`) | When did the trade happen? |
| Knowledge (system) time | `known_from`, `known_to` | When did Tessera believe this version? |

`known_from` is the event's bronze `_received_at` (the Kafka broker's LogAppendTime, #56), never a
job's clock. `known_to` is the next version's `known_from`; `NULL` means still believed. The
interval is **half-open**, `[known_from, known_to)`: at the instant of an amendment the new version
is visible and the old one is not, so no instant sees two versions of one trade. A cancelled
trade's current version has `signed_quantity = 0` (never negative), and CANCEL is terminal (#25,
ADR 0005).

**What *k* is.** *k* is a knowledge cut-off: "as Tessera knew it at instant *k*". For a NAV, *k* is
the run's recorded cut-off (`meta.job_runs.knowledge_cutoff`, copied onto the NAV row in Phase 03),
by default k(D) = D+1 07:00 IST = D+1 01:30 UTC (ADR 0013; `tessera_core.knowledge.cutoff`). Not the
wall-clock time a report was published: an event can land after the run and still have an earlier
`known_from`.

In Python: `spark_jobs.common.bitemporal.as_of(df, k)` and `restatement_diff(df, d, k)`.

## 1. Current view: what is true now?

```sql
SELECT book_id, security_id, SUM(signed_quantity) AS qty
FROM   tessera.trading.trades
WHERE  known_to IS NULL AND trade_date <= DATE '2026-03-16'
GROUP  BY book_id, security_id;
```

## 2. As-was view: what did we believe at *k*?

```sql
SELECT book_id, security_id, SUM(signed_quantity) AS qty
FROM   tessera.trading.trades
WHERE  trade_date <= DATE '2026-03-16'
AND    known_from <= TIMESTAMP '2026-03-17 01:30:00'                      -- k(2026-03-16)
AND    (known_to IS NULL OR known_to > TIMESTAMP '2026-03-17 01:30:00')
GROUP  BY book_id, security_id;
```

## 3. Restatement diff: which versions explain the difference?

```sql
SELECT trade_id, version, event_type, signed_quantity, known_from, known_to
FROM   tessera.trading.trades
WHERE  trade_date <= DATE '2026-03-16'
AND  ( (known_to IS NULL AND known_from > TIMESTAMP '2026-03-17 01:30:00')        -- learned after k
    OR (known_from <= TIMESTAMP '2026-03-17 01:30:00' AND known_to IS NOT NULL
        AND known_to > TIMESTAMP '2026-03-17 01:30:00') );                         -- believed at k, replaced since
```

Session timezone must be UTC (`spark.sql.session.timeZone`, set by `build_session`): the literals
above are UTC instants.

## Worked example (P02 phase doc; `pipelines/tests/test_trades.py`)

Book TSR-USLS, Stock A. TR-0001 +1,000 (2 March); TR-0100 NEW +250 at 14:02, AMEND +200 at 16:45;
TR-0101 NEW +50 at 15:05, CANCEL at 15:40; TR-0102 +100, a late trade known 17 March 12:30.

| Known at *k* (UTC) | Q(2026-03-16 \| k) |
| --- | --- |
| 2026-03-16 15:00 | 1,250 |
| 2026-03-16 15:30 | 1,300 |
| 2026-03-16 21:30, and k(D) = 2026-03-17 01:30 | 1,200 |
| now | 1,300 |

The restatement diff at k(D) is exactly one row: TR-0102 v1 (+100).

## Why columns and not Iceberg time travel

Time travel records when *bytes were written*, per commit, and disappears with snapshot expiry.
The columns record when the *business* learned each fact, per row, forever, in plain SQL. A
backfill written today keeps the original `known_from`; time travel would date it today. Time
travel stays a debugging aid ("what did the table look like before last night's run?").

# 0007. Decimal arithmetic for money, one rounding policy, engines as pure functions

Status: Accepted · Date: 2026-12-05

## Context
Every number Tessera publishes (positions, accruals, journal lines, NAV per share, attribution) must
agree to the cent with the golden-day spreadsheet, agent notices and broker statements, and be
reproducible on a re-run (blueprint §1.4, §6; Tech Doc 7.4). Binary floats cannot represent 0.1;
rounding at every step drifts (the 40-cent quarter: 156.94 × 91 = 14,281.54 against the notice's
14,281.94). The Tech Doc leaves the rounding *mode* and the booking points to policy.

## Decision
We will use `Decimal` (38-digit context, `ROUND_HALF_UP`) in Python, `BigDecimal` with an explicit
`MathContext` on the JVM, and `DECIMAL(38,10)` in tables; floats are refused at the boundary
(`D(0.1)` raises). Rounding happens once, at named booking points
(`spark_jobs/engines/core/money.py`):

| What | Rounded to | Mode |
| --- | --- | --- |
| Prices, FX, interest rates; intermediate products | never | — |
| Booked amounts (journal lines, accrual bookings, MV per position line) | 0.01 | HALF_UP |
| Period accruals | cumulative unrounded → rounded; daily booking = difference of rounded cumulatives | HALF_UP |
| NAV per share | 0.0001 | HALF_UP |
| Class allocations | 0.01 each, last class takes the remainder | HALF_UP |

HALF_UP in Python's `decimal` rounds ties away from zero (0.125 → 0.13, −0.125 → −0.13), matching
spreadsheet `ROUND()` and counterparties. In Spark SQL that is `round()`; `bround()` is HALF_EVEN.

Engine arithmetic runs in pure Python functions (`engines/core/*`, no Spark import), unit- and
property-tested without Spark. Spark selects and joins inputs and writes outputs; at Tessera's scale
(≈235 positions, a few hundred trades a day) each engine collects one date's inputs to the driver
and runs the pure functions there.

## Alternatives considered
- **HALF_EVEN (banker's rounding).** Unbiased over many roundings, the IEEE default; but it creates
  one-cent false breaks against spreadsheets and notices on exact ties. Right for statistical
  aggregates, wrong for booked amounts here.
- **Round every intermediate step.** Simple to read, but drifts (the 40-cent quarter).
- **`groupBy().applyInPandas()` per position** (the P02 doc's sketch). Scales to millions of
  positions, but PySpark 3.5's pandas path imports `distutils`, removed in Python 3.12 (#135), and
  adds Arrow/pandas object-dtype handling for no benefit at 235 positions. Revisit on Spark 4 or if
  a day's inputs stop fitting the driver comfortably (hundreds of thousands of positions).
- **Spark SQL decimal arithmetic only.** Exact for sums, but sequential per-lot relief, HIFO and
  cumulative accruals are awkward and hard to test in SQL.

## Consequences
- One place defines rounding; reviewers check that engines call `book()` / `nav_per_share()` and
  never `quantize` or `round` themselves.
- Tests compare money with exact equality (`== Decimal("650")`), never `approx`.
- The driver-side design caps scale; the pure functions make a later move to `applyInPandas` or
  Flink a wrapper change, not a rewrite.
- Revisit if a counterparty requires HALF_EVEN for a specific amount type (record per-type modes).

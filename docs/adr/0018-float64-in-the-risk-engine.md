# 0018. float64 inside the risk engine, Decimal at its boundaries

Status: Accepted · Date: 2026-12-06

## Context
The hard rule (CLAUDE.md, ADR 0007) is that money is `Decimal` / `DECIMAL(38,10)` and never float.
The risk engine (Phase 07, blueprint §8.1) computes VaR, ES, covariance matrices, regressions and
eigendecompositions. Those exist only in floating point (LAPACK/BLAS: Cholesky, `eigh`, least
squares), and they are *estimates* whose standard error is a few percent: 28 exact digits add
nothing. The question is where the line between the two worlds sits, so that the exception cannot
leak into the books.

## Decision
We will compute risk statistics in float64 and keep money in `Decimal` at both edges:
- **In:** market values are read as `Decimal` and become float64 in exactly one function,
  `tessera_risk.data.to_float_vector`. Daily returns are computed exactly in `Decimal`
  (`tessera_risk.returns`) and stored as `DOUBLE` in `risk_mart.returns_daily`, converted once
  when the mart row is built.
- **Out:** money-valued results (VaR, ES, stress P&L, contributions in USD) are rounded once to
  cents with `tessera_risk.data.to_cents` (half-up) and written to `DECIMAL(38,10)` columns.
  Ratios and test statistics (returns, MCR, LR statistics, p-values) are `DOUBLE`.
- **Never booked:** nothing the risk engine produces is posted to the ledger, used in NAV, or read
  by the fund engines. Risk outputs are reports.
- **Tests compare with a tolerance** (half a cent on the phase doc's golden numbers), unlike the
  golden NAV, which compares exactly.

## Alternatives considered
- **Decimal everywhere.** No linear algebra library works on `Decimal`; we would hand-write
  Cholesky and eigen solvers that are slower by orders of magnitude and less tested than LAPACK,
  for no gain in accuracy of an estimate.
- **float64 everywhere, including mart inputs (market values as DOUBLE in risk_mart).** Simpler
  code, but `exposures_daily` would no longer reconcile to the cent with `positions_eod`, and the
  float would sit in a gold table where someone could later sum it into a money report.
- **Spark/Dask instead of NumPy.** 10,000 scenarios × 210 names is 17 MB: a single process is
  enough, and distribution would add failure modes without benefit.

## Consequences
- The rule "never float" gains one documented exception, limited to `ml/risk` statistics. Reviews
  check that any new float conversion of money goes through `to_float_vector`.
- `tessera_risk.returns` stays Decimal-only and Python 3.11-compatible so the Spark job that builds
  `risk_mart` can import it without the NumPy/SciPy stack being part of its logic.
- Revisit if the risk engine ever feeds a booked number (it must not), or if full revaluation of a
  large derivatives book needs distributed compute.

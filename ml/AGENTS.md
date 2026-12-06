# ml/: rules for coding agents

Risk engine, operational models and feature definitions (Phases 07–09). Root `AGENTS.md`
applies too.

## Contracts it must honour
- Models read only gold marts (`risk_mart`, `ml_features`) and write results back to gold;
  never raw or operational stores.
- Features are point-in-time: built with as-of joins on knowledge time (`known_from`), never
  with information that arrived after the as-of date.

## Rules
- Every feature is one Python function shared by training and serving; never implemented
  twice.
- Every training run is reproducible: Iceberg snapshot ID + Git SHA + image digest logged to
  MLflow.
- Models never compute money that is booked; they classify, score and explain.
- Random seeds are explicit and derived from inputs (date, book), so re-runs are identical.

## Commands
`make risk-test` (risk specs, no containers) · `make risk-mart DATE=… [AS_OF=…] [REBUILD=1]`
(Spark job in `pipelines/spark_jobs/marts/build_risk_mart.py`) · `uv run mypy ml/risk`

## Risk engine (P07, ADR 0018)
- float64 inside the engine, Decimal at the edges: money enters through
  `tessera_risk.data.to_float_vector` and leaves through `to_cents`. Nothing the risk engine
  computes is booked or used in NAV. Tests compare risk numbers with a tolerance.
- `tessera_risk.returns` stays Decimal-only and Python 3.11-compatible: the Spark job imports it.
- VaR and ES are positive losses; positions are signed USD values (shorts negative).
- Golden-number tests take their expected values from the phase doc, never from the code.

## Definition of done
Root definition, plus: metrics on the fixed holdout recorded, and a leakage test for any new
feature.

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
Added in Phase 07.

## Definition of done
Root definition, plus: metrics on the fixed holdout recorded, and a leakage test for any new
feature.

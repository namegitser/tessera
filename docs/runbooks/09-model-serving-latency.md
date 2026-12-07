# 09 — Model serving latency or fallback rate
**Alert(s):** `ClassifierLatencyFastBurn`, `ModelServerFallbackRateHigh` · **Severity:** sev2 · **Dashboard:** Model serving · **Owner:** ML team

## Symptom
Break-classifier `predict` p99 above 50 ms in more than 14.4% of minutes, or more than 0.5% of predictions served by the fallback.

## Impact
The break agent and console wait longer or get fallback causes; recon still completes (fail-soft, P08).

## First checks
1. `histogram_quantile(0.99, sum by (le, stage) (rate(model_server_stage_seconds_bucket{model="break_classifier"}[5m])))`: which stage (features, predict) is slow?
2. Breaker state and shed counts on the model-serving dashboard.
3. Recent model promotion (MLflow alias change) or Feast online store latency.

## Likely causes
1. A new model version is larger (more trees).
2. Feature lookups slow (Redis/Feast).
3. CPU contention (another heavy container on the host).

## Fix steps
- Roll the alias back to the previous version (lifecycle rollback window, P09).
- Restore the online store; the fallback keeps serving meanwhile.

## Verify
p99 under 50 ms and fallback rate under 0.5% for an hour; burn alerts resolve.

# Model card: break-classifier

**Intended use:** Rank likely causes of reconciliation breaks for analysts and the break agent; never auto-resolve.

**Not for:** Deciding whether two records match (rules do that); NAV arithmetic.

## Data and metrics

No registered version yet.


## Limits

- Labels are simulated: injected broker faults (SIM_FAULT), recon's TIMING proof and analyst codes; the model learns simulator rules.
- FX_RATE and FEE_ACCRUAL have no injected faults yet, so no training examples.
- Analyst labels are anchored by the model's own suggestion (deep dive §2).
- Rare classes have small counts: per-class recall has wide intervals.
- Outputs are ranking scores: class weights distort probabilities.

## Monitoring

Feature PSI over 20 business days (alert > 0.2), prediction PSI, rolling macro-F1 as labels arrive; owner: ML.

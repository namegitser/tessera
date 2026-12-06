# Model card: credit-early-warning

**Intended use:** P(covenant breach in the next two quarters) per loan, Platt-calibrated, for expected loss and watch lists.

**Not for:** Booking provisions directly: expected loss is deterministic code that reads this probability.

## Data and metrics

No registered version yet.


## Limits

- 25 real loans: the model is trained on a larger synthetic population from the same simulator rules.
- Labels look two quarters ahead: splits leave a two-quarter gap (purging).
- GBM is compared with a PyTorch MLP and GRU; on small tabular data the GBM is expected to win or tie.

## Monitoring

Brier and reliability per retrain; feature PSI; owner: ML.

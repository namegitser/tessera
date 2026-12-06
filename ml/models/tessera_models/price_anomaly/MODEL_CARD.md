# Model card: price-anomaly

**Intended use:** Queue the day's most anomalous prices (top 20) and flag rule hits for review.

**Not for:** Blocking NAV: reasonableness warns and routes to review (a takeover premium is a real +30% day).

## Data

- Version **2**, aliases: none
- Validation: n/a ()
- Feature set: `price_fs_v1`; git `c42103a20d2a`; image `local-dev`
- Snapshot `ml_features.price_anomaly_features`: 7817479713497121175
- window: 2026-03-17..2026-03-17

## Metrics (test slice)

- none: unsupervised; evaluated on injected faults (recall@20, precision@20)

## Version history

- v1: n/a, aliases champion
- v2: n/a, aliases -

## Limits

- On a normal day precision@20 is bounded by the base rate (~0.735 faults / 20 slots).
- No daily volume in the lakehouse yet: volume_change is empty.
- One vendor per security today: vendor disagreement is mostly empty.

## Monitoring

Feature PSI over 20 business days (alert > 0.2); owner: ML.

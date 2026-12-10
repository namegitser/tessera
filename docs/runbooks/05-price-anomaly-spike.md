# 05 — Price anomaly spike or price-file volume drop
**Alert(s):** `DatasetVolumeDrop` (vendor price datasets) · price-anomaly model flags many names · **Severity:** sev2 · **Dashboard:** Ops Control Tower → Data health · **Owner:** data engineering (Kavita), pricing (fund accounting)

## Symptom
The day's vendor price file has far fewer rows than usual (e.g. 98 against a 150-row 20-day median, 34.67% below), or the anomaly model flags many securities at once.

## Impact
The NAV SLO is at risk: positions without a fresh price fall back to STALE, and the stale-price SLO (< 0.1% of positions) burns. Fund accountants (Arjun) see exceptions in the NAV pack.

## First checks
1. Row counts: `SELECT _business_date, count(*) FROM iceberg.bronze.vendor_prices_us GROUP BY 1 ORDER BY 1 DESC LIMIT 5` (as admin in Trino).
2. `meta.ingestion_manifest` for the file: arrival time, size, checksum vs yesterday.
3. Compare with the secondary vendor for the same date (pricing hierarchy, P03 §8).
4. Corporate actions effective today (`market.corporate_actions`): a split looks like a price jump.

## Likely causes
1. The vendor sent a partial or stale file (most common).
2. Wrong currency or scale (prices in paise, not rupees).
3. A real market event (the model is right).

## Fix steps
- Partial/stale file: re-request from the vendor, re-run `make ingest SOURCE=<source> DATE=<D>` (idempotent).
- Switch the affected securities to the secondary source per the pricing hierarchy; flag them STALE.
- **Never** override prices silently: a manual price goes through `market.price_overrides` with maker–checker.

## Verify
Row count back at the baseline; anomaly count back to normal; the NAV pack lists any prices still STALE. Close the incident when the draft NAV is published.

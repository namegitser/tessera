# Tessera service-level objectives (P12 step 21; blueprint §14.3, §8.7.10)

An **SLI** is a measured ratio of good events to all events; an **SLO** is its target over a
window; the **error budget** is 1 − SLO. Rules: `infra/prometheus/rules/slo.yml` (unit-tested by
`slo_test.yml`); routing: `infra/alertmanager/alertmanager.yml`; runbooks: `docs/runbooks/`.

| SLO | Target | SLI (good / all) | Window | Alerting | Owner |
| --- | --- | --- | --- | --- | --- |
| Draft NAV by 19:00 fund time | 99% of business days | days with DRAFT published ≤ 19:00 / business days (`fact_pipeline_sla`) | rolling 250 business days | predictive: `EodStageLate` (sev2), `NavAtRisk` (sev1) | fund accounting |
| NAV signed off by 21:00 | 98% | days SIGNED_OFF ≤ 21:00 / business days | rolling 250 business days | daily check (sev2) | fund accounting |
| Broker files processed within 30 min of arrival | 99% | files processed ≤ 30 min / files (`meta.ingestion_manifest`) | 30 days | `BrokerFileMissing` (sev2) | data engineering |
| Stale prices in NAV | < 0.1% of positions | positions priced STALE / positions | 30 days | `DatasetVolumeDrop` (sev2) | pricing |
| Breaks with an auto explanation | ≥ 80% | breaks with a break-agent proposal / breaks | 30 days | dashboard | middle office |
| Median break age | < 1 business day | median `age_bd` of open breaks | daily | dashboard | middle office |
| Intraday position freshness | < 60 s behind, 99% of minutes | minutes with lag ≤ 60 s / minutes | 30 days (432 bad minutes) | fast 14.4× (1 h & 5 m), medium 6× (6 h & 30 m) sev2; slow 1× (3 d & 6 h) sev3 | data engineering |
| Break-classifier `predict` p99 | < 50 ms, 99% of minutes | minutes with p99 ≤ 50 ms / minutes | 30 days | `ClassifierLatencyFastBurn` (sev2) | ML team |
| Model-server fallback rate | < 0.5% of requests per day | fallback predictions / predictions | daily | `ModelServerFallbackRateHigh` (sev2) | ML team |

## Error budget arithmetic
- **Freshness:** 30 × 24 × 60 = 43,200 minutes; 1% = **432 bad minutes** per 30 days. Burn rate
  14.4 over 1 h = 14.4% bad minutes = 8.64 minutes = 2% of the budget; at that rate the budget is
  gone in 720 / 14.4 = 50 h.
- **Draft NAV:** 99% of 250 business days = **2.5 late days a year**. One late day is ~476% of a
  monthly budget, so the window is a year and every miss gets a post-incident review.

## Error budget policy
Budget healthy: ship features. Budget exhausted: the next work in that area is reliability, until
the SLI is back inside target for one full window. A missed NAV day always gets a post-incident
review, whatever the budget.

## Severity and routing
| Severity | Meaning | Receiver |
| --- | --- | --- |
| sev1 | NAV at risk, data-leak risk | pager + Slack (repeat 30 min) |
| sev2 | SLO burning, pipeline failure with a workaround | Slack `#tessera-ops` |
| sev3 | Slow burn, drift, warnings | daily email digest |

A sev1 inhibits the sev2/sev3 alerts of the same business date and service.

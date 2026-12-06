# VaR model documentation (Tessera risk engine)

Owner: risk · Code: `ml/risk/tessera_risk` · Jobs: `spark_jobs/marts/build_risk_mart.py`,
`spark_jobs/marts/risk_daily.py` (eod_close node 11) · Decision record: ADR 0018 · Blueprint §8.1, §13.1

SR 11-7 style summary: what the model does, what it assumes, where it is known to fail, and which
test watches each failure mode.

## 1. Purpose and outputs
Daily 1-day 99% VaR and 97.5% ES per book and for the fund, so the risk manager sees how much the
fund could lose tomorrow, computed from the same positions and prices as the NAV. Outputs go to
`risk_mart` (`var_results`, `backtest_results`, `risk_contributions`, `stress_results`,
`factor_returns`, `factor_exposures`). Nothing here is booked or used in NAV (ADR 0018).

## 2. Method
| Piece | Choice | Code |
| --- | --- | --- |
| Returns | Simple daily total returns (splits and dividends added back), USD = (1 + local)(1 + fx) − 1, union US+India calendar | `returns.py` |
| Official VaR | Parametric, z₀.₉₉ σ_p, mean 0 | `var.parametric_var_es` |
| Covariance | Hybrid: EWMA (λ 0.94) volatilities × Ledoit–Wolf correlation of 500 days | `covariance.hybrid_cov` |
| Diagnostics | Historical (500 days) and Monte Carlo (10,000 Student-t ν 5, seeded by date and book) | `var.py` |
| Quantile rule | k-th worst loss, k = ⌈n(1 − α)⌉; ES over n(1 − α_es) worst, the last one fractional | `var.var_es_from_pnl` |
| Decomposition | Euler MCR / CR / component VaR; PCA factor exposures | `decomposition.py`, `factors.py` |
| Stress | Linear hypothetical shocks and historical window replays (`ml/risk/scenarios/*.yaml`) | `stress.py` |
| Loans | Spread duration = annuity factor at the all-in rate; EL = PD × LGD × EAD | `credit.py` |

## 3. Assumptions and known limits
| Limitation | Effect | How it is watched or mitigated |
| --- | --- | --- |
| **Normality** of the official VaR | Understates the 99% tail when returns are fat-tailed (t₅: 2.61σ vs 2.33σ) | Monte Carlo t and historical VaR stored next to it; Kupiec in the daily backtest (`test_kupiec_table`, `backtest_results`) |
| **Window** of 500 days | No crisis in the window means no crisis in historical VaR; ghost effect when a crash drops out | Hybrid uses EWMA vols; stress pack replays 2008 / 2020 / 2013 / 2022 (`test_historical_scenario_replays_window_returns`) |
| **Volatility clustering** | Slow models produce clustered exceptions | Christoffersen + conditional coverage daily; CI model gate blocks the sample covariance and λ = 0.5 (`test_risk_model_gate.py`) |
| **Non-synchronous closes** (NSE 15:30 IST vs NYSE 16:00 ET) | Same-day US–India correlation biased towards 0, so cross-book diversification looks better than it is | Documented here; a 2-day-return correlation or a lagged US factor is the planned fix |
| **Proxies** for short histories | A proxied security's risk is mostly model | Filled with the day's cross-sectional mean (β = 1) and listed in `var_results.proxied_securities` (`test_fill_proxies_lists_short_histories_and_fills_with_the_day_mean`) |
| **√h scaling** | Understates multi-day risk under clustering, autocorrelation and fat tails | Only 1-day numbers are produced; any scaled figure must be labelled an approximation |
| **Stale prices** | Zero returns fake low volatility and correlation | `returns_daily.price_quality = STALE:<n>d` (`test_missing_close_on_an_open_day_is_flagged_stale`) |
| **Loans outside VaR** | Carried at par with no spread history: zero VaR, yet they dominate spread stress | Excluded from VaR on purpose; covered by `hypo_spread_+300` / `hypo_combined` (`test_stress_combined`) |
| **PD horizon** | The early-warning model predicts breach within two quarters, broader than default | EL uses a configured PD until Phase 08; label any model-derived PD |
| **Survivorship** | Factors from today's holdings ignore names that left | Noted; FUND_V1 fundamental factors not built yet (market caps, book values and sectors missing) |
| **Gate panel** | Synthetic GARCH panels, not real history | Replace or supplement with a DVC-tracked real 3-year panel after the price backfill |

## 4. Backtest history
None yet: `returns_daily` holds one day of real history (2026-03-17) and `exposures_daily` has no
equity positions until the tax-lot engine fills `positions_eod`. The CI gate result on the fixed
panels (S30): 13 exceptions in 1,250 days, Kupiec p 0.89, LR_cc p 0.86, no RED panel.

## 5. Change control
A change to `ml/risk` must keep the golden-number tests green and pass the model gate
(`make risk-gate`, also run by pytest in CI). Record the git SHA (`var_results.model_version`) with
every result so a past number can be reproduced.

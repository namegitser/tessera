# 0016. Reconciliation rules and tolerance semantics

Status: Accepted · Date: 2026-12-06 (P05)

## Context
Blueprint §6.6 says "price 0.01% or 1 cent; market value USD 5 or 0.01%" and "match trades by
trade ID or, failing that, by fuzzy keys". Both sentences are ambiguous, and a reconciliation
must give the same answer on every re-run and be re-performable by an auditor.

## Decision
- **"or" means "within either threshold": the larger one applies.** Percentages are measured
  against the **fund's** value (price: |P_f|, MV: |MV_f| in USD). Price tolerance is in the price
  currency; MV tolerance in USD. A value exactly at a threshold matches.
- **Quantity tolerance is 0** for equities (config allows per asset class, e.g. fund units).
- **One break per key, typed by the first failing check: QUANTITY > PRICE > MARKET_VALUE.**
  The MV difference is decomposed exactly into quantity effect (q_f - q_e) x P_e and price effect
  q_f x (P_f - P_e), converted with ONE FX rate (the fund's fixing for D) and rounded half-even to
  cents once, when written.
- **Cause hints only where data proves the cause:** TIMING (unsettled fund trades sum exactly to
  the quantity difference; a fund receivable dated after D) and MISSED_CORP_ACTION (a split with
  ex-date within 3 business days where adjusting one side by the ratio, truncated and sign-kept,
  gives the other). Hints never change status.
- **Transactions in three tiers:** exact ID; fuzzy 1:1 inside (account, security, side, trade
  date) blocks with deterministic tie-breaks; many-to-one at VWAP with a subset search capped at
  12 candidates. Equal-score candidates with different economics, or more than 12, are AMBIGUOUS:
  the engine never guesses.
- Tolerances live in `config/recon/tolerances.yaml` as strings (exact Decimal) with a `version`
  recorded on every break row.

## Alternatives considered
- **"or" as "both must hold" (the smaller threshold).** Breaks on every 1-cent rounding difference
  for stocks under $100, flooding analysts with noise the broker cannot fix.
- **Percentages against the counterparty's value.** Makes the threshold depend on the possibly
  wrong side; the fund's books are the reference being checked.
- **Converting each side at its own FX rate.** Manufactures an FX difference inside a position
  break; a real FX disagreement is its own cause.
- **ML matching.** Unstable across retrains and not re-performable; ML predicts causes (Phase 08).

## Consequences
- Some genuine small price faults are undetectable by design; the catch-rate report counts them
  separately (decided by the evaluator from this config), not as misses.
- `trading.trade_events.v1` already carries an optional `order_id` (P01), so many-to-one matching
  first groups an order's executions exactly; the bounded subset search is only the fallback for
  trades without one. (Corrected in P05 3B: the first version of this ADR recommended adding the
  field, following the phase doc, without checking the contract.)

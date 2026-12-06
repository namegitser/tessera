# engines/recon/: rules for coding agents

The daily reconciliation (P05; blueprint §6.6). `pipelines/AGENTS.md` and the root `AGENTS.md`
apply too.

## Shape
- Matching rules are **pure functions over `Decimal`** (`positions.py`, `cash.py`,
  `transactions.py`, `cause_hints.py`, `lifecycle.py`, `kpis.py`); `run_recon.py` only reads inputs
  as of k(D), calls them, and writes. Keep it that way: every rule must be testable without Spark.
- Tolerances come from `config/recon/tolerances.yaml` (strings -> Decimal). Never hard-code one;
  bump its `version` on any change (each break row records it). Semantics: ADR 0016.

## Rules
- One break per key; type priority QUANTITY > PRICE > MARKET_VALUE; quantity + price effect must
  equal the difference exactly. One FX rate per break; round to cents once, when written.
- Never guess: equal-score candidates with different economics, or more than `subset_cap`, are
  AMBIGUOUS. Ties are broken by sorted ids so re-runs give the same matches.
- A counterparty without positions or cash for D is not reconciled (its missing delivery is an
  incident, not a flood of one-sided breaks).
- `recon.breaks` partition D is replaced atomically (`writeTo().overwrite(business_date = D)`);
  `break_history` engine events are insert-only MERGEs on (break_id, business_date, to_status,
  actor). People's events are never written or changed by the engine.
- Only humans resolve. The engine opens and auto-clears; agents may investigate and propose.
- Re-running D must reproduce D's snapshot exactly (including breaks cleared on D). D depends on
  D-1's snapshot: re-running a past date means re-running every later date in order.
- Nothing here may read the simulators' hidden fault record (ADR 0017); only
  `tests/faults/catch_rate.py` does.

## Commands
`make recon DATE=…` · `make fact-break DATE=…` · `make catch-rate FROM=… TO=…` ·
`uv run pytest pipelines/tests/engines/test_recon_*.py -q` (pure) ·
`JAVA_HOME=<jdk17> uv run pytest pipelines/tests/engines/test_run_recon.py -q` (Spark)

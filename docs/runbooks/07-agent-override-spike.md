# 07 — Extraction agent override rate spiking
**Alert(s):** `AgentOverrideRateHigh` · **Severity:** sev3 · **Dashboard:** Ops Control Tower → AI health · **Owner:** AI team

## Symptom
Humans corrected or rejected more than 10% of extraction results over a day (ops console review queue).

## Impact
No wrong postings (validation and review catch them), but the credit ops team (Daniel) loses the time the agent was meant to save, and loan events post late.

## First checks
1. Override rate by prompt version and model alias (Langfuse; `ops_mart.v_ai_ops_daily` once exported).
2. Which validation checks fail most (V0–V12) in the review queue.
3. A new notice layout from the agent bank? Compare failing documents' first lines.
4. `make eval AGENT=extraction` on the current prompt.

## Likely causes
1. A prompt or model change shipped yesterday.
2. A new document layout from the agent bank.
3. A data change upstream (loan book) making V-checks fail.

## Fix steps
- Roll back the prompt version (feature flag / config) to the last version whose eval passed.
- Add the failing documents to the eval set; re-run the eval gate before re-releasing.
- **Never** loosen a validation rule to lower the override rate.

## Verify
Override rate back under 10% the next day; `make eval AGENT=extraction` PASS on the extended set.

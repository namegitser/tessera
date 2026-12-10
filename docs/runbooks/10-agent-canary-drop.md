# 10 — Agent eval failing or daily canary score drop
**Alert(s):** `AgentCanaryScoreDrop`, `AgentEvalFailing` · **Severity:** sev2 / sev3 · **Dashboard:** Ops Control Tower → AI health · **Owner:** AI team

## Symptom
The daily canary (a small real-model eval sample) scored more than 5 points below its 7-day median, or the latest release eval for a suite failed.

## Impact
Agent answers may be worse than what was approved. The runtime gate refuses to start an agent version without a passing record, so a failed release eval blocks that version; a canary drop on an *unchanged* version usually means the provider changed behaviour behind the same model id.

## First checks
1. `SELECT suite, score, passed, model_ids, prompt_version, graph_version, run_at FROM ai.eval_records ORDER BY run_at DESC LIMIT 20` (ops DB): which suite, which models, what changed.
2. Did prompts, graph code or `llm_config.yaml` change since the last pass? (prompt_version / graph_version differ.)
3. Langfuse: the canary's traces (`agent.runs` → trace link), and which cases failed.
4. The provider's status page or model-deprecation notes for the pinned model.

## Likely causes
1. A provider-side model change behind an unchanged id (canary only).
2. A prompt or graph change that wasn't re-evaluated with the real model.
3. Flaky or rate-limited model calls (errors, not wrong answers).

## Fix steps
- Provider change: pin the previous model version in `llm_config.yaml` (if still offered), re-run `TESSERA_RECORD_RUNS=1 make eval AGENT=<suite> MODEL=gateway`, open an issue to re-qualify the new version.
- Prompt or graph regression: revert, or fix and re-run the eval until it passes; never lower `thresholds.yaml` to pass.
- Rate limits: re-run later; if persistent, reduce the canary sample.

## Verify
The next canary is within 5 points of the median; `python -m tessera_agents.evals.records check` passes; the alert resolves.

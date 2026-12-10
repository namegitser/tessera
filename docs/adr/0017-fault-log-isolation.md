# 0017. Fault-log isolation: the answer key stays out of the platform

Status: Accepted · Date: 2026-12-06 (P05)

## Context
The simulators inject faults (blueprint §3.6) and record each one in `sim.fault_log`, so recall per
fault type can be measured. If any platform job, model or agent could read that log, a detector
could "find" exactly the logged faults and every metric (catch rate, Phase 08's classifier, Phase
10's agent) would be meaningless. Isolation has to be enforced, not promised.

## Decision
- The log lives in its **own Postgres database `sim`**, owned by role `sim` (the simulators write
  it). Platform roles (`secmaster`, `ops`, Spark, agents) have **no CONNECT** on it.
- A read-only login **`sim_eval`** (CONNECT on `sim`, SELECT on the table) is used only by
  `tests/faults/catch_rate.py`, an evaluation run outside every pipeline and DAG.
- Fault ids are uuid5 of (seed, date, simulator, fault type, target), so re-running a simulator
  logs nothing new; the evaluator decides detectability from the tolerance config (one owner).
- `tests/unit/test_fault_log_isolation.py` fails CI if any tracked file outside `simulators/`,
  `config/sim/`, `tests/faults/` or `docs/` mentions the fault log.

## Alternatives considered
- **A table in the platform's Iceberg catalog with an access policy.** One misconfigured grant or
  a broad Spark catalog role exposes it; a separate database fails closed.
- **Faults marked inside the data (a hidden column).** Leaks into every copy of the data and into
  model features.
- **No log, compare against a clean re-generation.** Possible, but the injector already knows
  exactly what it did; reconstructing it is slower and less precise.

## Consequences
- The evaluator is the only component joining both worlds; it runs as a test, never in a DAG.
- Phase 12 may mirror the log to an Iceberg table readable only by an evaluation role, with the
  same rule: never by platform jobs.

## Amendment 1 (2026-12-06, P08): one training-only reader

**Decided by the owner.** The break classifier needs labels, and in the simulation the injected
faults are the ground truth. Training is an evaluation-side consumer, like the catch-rate run, so:

- Exactly one more file may name the log: `ml/features/tessera_features/labels.py`. It reads the log
  as the same read-only `sim_eval` login, and only for the four position fault types that map to
  break classes.
- It runs offline (`make ml-labels`), never in a DAG, and writes `ml_features.break_labels`, kept
  apart from the feature tables.
- A second CI rule in `tests/unit/test_fault_log_isolation.py` lets only the offline label job and the
  specs import it. Scoring code and DAGs cannot, so a model is never scored with the answer key in
  reach.
- Model cards state that labels come from simulator rules.

**Alternatives considered:** labels only from the TIMING rule and analyst codes (keeps the log
untouched, but most classes get almost no examples); an export of the log written by
`tests/faults/` and read by `ml/` (isolation by indirection, the same exposure with more moving
parts).

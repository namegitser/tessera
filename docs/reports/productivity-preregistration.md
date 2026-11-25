# Productivity study: pre-registration

Phase 15b asks: did building Tessera with AI coding agents make it faster **and** better,
or just faster? To compare honestly, the hand-built baseline tasks are fixed **before** the
work happens (decision #30, recorded 2026-11-25).

## Hand-built baseline tasks
| Task | Phase | Why it is a good baseline | Agent-built comparison of similar size |
|---|---|---|---|
| Tax-lot accounting engine (FIFO / HIFO / specific lot, shorts, realised P&L) | P03 | Money logic where review defects matter most | Corporate actions engine (P03) |
| Prime broker position/cash file parser (PB-ALPHA CSV → bronze → silver) | P05 | Plain data engineering with clear inputs and outputs | Custodian fixed-width parser (P05) |

## What is recorded for every pull request
- Label `agent-built` or `hand-built` (CI fails without exactly one).
- Difficulty S / M / L, set before work starts (PR template).
- Human review minutes (PR template).
- `defect:*` labels for each defect category found in review.
- `Escaped-from: #<PR>` commit trailer when a later PR fixes a bug introduced earlier.
- Per-session metrics in the session log (iterations to green, defects caught).
- Claude Code transcripts kept for 365 days (`cleanupPeriodDays`), so agent logs survive
  until Phase 15.

## Honesty rules (blueprint §16, Phase 8b)
Review time counts as cost; tasks are compared at similar difficulty; negative results are
reported.

## What and why
<!-- One or two lines. Cite the blueprint section or phase step, e.g. "P00 step 13, blueprint §13.3". -->

## How it was built
- [ ] Label added: **agent-built** or **hand-built** (CI fails without exactly one)
- Difficulty: <!-- S / M / L, decided before work started -->
- Review minutes (human): <!-- minutes spent reviewing this diff -->

## Review checklist (blueprint §2.7)
- [ ] Money is Decimal / BigDecimal / DECIMAL(38,10), never float
- [ ] Jobs are idempotent per business date; bronze stays append-only
- [ ] Tests test behaviour (they fail when the behaviour breaks)
- [ ] No secrets, no `.env`, no disabled hooks or tests
- [ ] Contracts unchanged, or versioned with a passing compatibility check

## Defects found in review
<!-- Add a defect:* label per category found (money, idempotency, weak-tests, security).
     If this PR fixes a bug introduced by an earlier PR, add a commit trailer:
     Escaped-from: #<earlier PR number> -->

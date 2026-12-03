# Tessera: rules for coding agents

Applies to every change in this repository. Component folders (`pipelines/`, `services/`,
`simulators/`, `ml/`, `agents/`, `infra/`) have their own `AGENTS.md` that narrow these rules: read it before
working there.

## Scope
Read the blueprint section or phase step named in the task before writing code, and cite it
in the pull request. If the spec and the code disagree, stop and ask.

## Working method (blueprint §2.7)
1. The task has a short spec and **failing acceptance tests first** (pytest or JUnit).
2. Write code → run tests → read failures → fix → repeat until green.
3. A human reviews every diff and must be able to explain every line.

## Hard rules
- Money and quantities: `Decimal` (via `tessera_core.money`), `BigDecimal`, `DECIMAL(38,10)`.
  Never float or double. Round once, half-up, when booking.
- Timestamps in UTC (`datetime.now(UTC)`); business dates are `DATE`.
- Jobs are idempotent per business date. Bronze is append-only.
- Kafka topics and gold tables follow their contract in `contracts/`; never edit a contract
  without bumping its version and passing the compatibility check.
- Never commit `.env`, keys or credentials. Never disable a hook or a test to make CI green.
- Python code that runs on Spark/Glue (`pipelines/`, `libs/tessera_core`) stays
  Python 3.11-compatible (decision #121).

## Commands
`make up` · `make test` · `uv run pytest` · `./gradlew test` · `pre-commit run --all-files`

## Definition of done
Acceptance tests named in the task pass; ruff, mypy (strict) and ktlint clean; no new
warnings; session log written; pull request labelled **agent-built** or **hand-built**.

## Commits and pull requests
Conventional Commits (`feat:`, `fix:`, `chore:`, `docs:`, `test:`). If a commit fixes a bug
introduced by an earlier pull request, add the trailer `Escaped-from: #<PR number>`
(decision #30, Phase 15 productivity study).

## Never touch
`tests/golden` expected values (computed by hand, not by code), `.github/workflows` and
`infra/terraform` state without explicit instruction, and other components' folders outside
the task.

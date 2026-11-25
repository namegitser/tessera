# 0001. Monorepo over polyrepo

Status: Accepted · Date: 2026-11-25

## Context
Tessera has Python pipelines and agents, Kotlin/Java services, a Java Flink job, a TypeScript
console, data contracts and infrastructure code. Its value is in how these fit together: a
change to the trade event schema touches `contracts/`, the Java producer, the Flink job, a
PySpark job and a dashboard (blueprint §2.1). One engineer maintains everything.

## Decision
We will keep every component in one Git repository with per-component folders, one CI
workflow using job-level path filters, one Python workspace (`uv.lock`) and one Gradle
build with a version catalog.

## Alternatives considered
- **Polyrepo, one repository per service.** It mirrors large companies and isolates CI, but
  for one engineer it multiplies CI setup, release coordination and version drift. A schema
  change becomes several pull requests that must merge in order, with no single test run
  covering all of them.
- **Two repositories (code / infrastructure).** It separates Terraform access, but contracts
  and infrastructure still change together with code, and Terraform access is better
  controlled with CI environments and approvals than by splitting the repository.

## Consequences
- A cross-cutting change is one pull request, tested as a unit; an interviewer sees the
  whole system in one place.
- CI must not rebuild everything on every change: path filters at job level (a skipped job
  still reports a status, so required checks do not hang).
- One shared lock file means components cannot silently diverge on library versions, and
  also that a heavy dependency affects everyone. Tools with conflicting constraints run
  outside the workspace (Airflow in its own image, decision #27; DVC as a uv tool).

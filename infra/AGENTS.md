# infra/: rules for coding agents

Docker Compose (local), and later Terraform, Helm and observability configuration. Root
`AGENTS.md` applies too.

## Rules
- Every container image is pinned to an exact tag (or digest); never `latest`.
- Every service has a health check that actually tests readiness, and a memory limit: the
  `core` profile must stay near 2.5 GB on the 8 GB laptop (CLAUDE.md).
- No credentials in files: values come from `.env` (local) or Secrets Manager (AWS).
  `.env.example` lists every variable with a local-only placeholder.
- Kafka topics are created only by `kafka/create-topics.sh` (auto-creation is off).
- Local first: AWS resources only in Phase 14, created by Terraform, destroyed after the
  demo. Never create cloud resources by hand.

## Commands
`make up` · `make down` · `make ps` · `make logs S=<service>` · `make topics`

## Definition of done
Root definition, plus: `make down && make up` returns with every service healthy, and the
smoke checks (`make hello-iceberg`, `make topics`, `make schemas`) still pass.

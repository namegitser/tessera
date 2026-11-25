# 0012. SeaweedFS as the local S3 store

Status: Accepted · Date: 2026-11-25 (decided 2026-11-22, open question #120)

## Context
Locally, an S3-compatible store stands in for Amazon S3 so that code paths are identical and
only the endpoint changes (blueprint §2.3). The blueprint names MinIO. MinIO stopped
publishing free community Docker images and binaries in October 2025 and its community
repository was archived in 2026; `minio/minio` is no longer on Docker Hub.

## Decision
We will use SeaweedFS (Apache 2.0) as the local S3 store: one container running
`weed server -s3`, the S3 API on port 8333, credentials generated from environment variables
at start-up, buckets `warehouse`, `dvc` and `landing` created by a one-shot init container.
Code talks only to the S3 API, so AWS uses real S3 with no code change.

## Alternatives considered
- **Chainguard's free MinIO image.** Keeps the MinIO name used across the docs, but depends
  on a third party rebuilding an archived project; no upstream fixes.
- **RustFS.** Apache 2.0 and designed as a MinIO drop-in (same-style console and
  configuration), but a young project (2025), so less proven.
- **Garage.** Very light, but AGPL and needs layout and key setup commands before use.
- **LocalStack S3.** Emulates many AWS services, but it is an emulator rather than a storage
  system, and persistence and some features sit in paid tiers.

## Consequences
- About 65–135 MB of RAM; anonymous requests are refused (403); health at `/healthz`.
- No polished web console (MinIO's was handy); inspect objects with `weed shell`
  (`fs.ls`, `fs.cat`) or any S3 client.
- The S3 server binds to the container IP by default, so the container runs with
  `-ip.bind=0.0.0.0` for its own health check.
- Docs that say MinIO should be read as SeaweedFS; the phase docs are corrected when each
  phase starts.

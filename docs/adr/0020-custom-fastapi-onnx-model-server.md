# 0020. A custom FastAPI + ONNX Runtime model server, over BentoML and KServe

Status: Accepted · Date: 2026-12-07 (P09) · Planned in blueprint §2.6

## Context
Phase 09 serves two Phase 08 models online: per-tick price anomaly scores from Flink and on-demand
break-cause predictions for the ops console and the break agent (blueprint §8.7). Requirements:
models loaded by MLflow alias with verified hot reload, Feast online features, an inference log,
shadow and champion-challenger routing with paired scoring, explicit degrade paths (fallback,
breaker, shedding), p99 < 50 ms, and the ability to explain every line.

## Decision
A small FastAPI service (`services/model-server`) running ONNX Runtime sessions: ONNX export with
1e-6 parity at training time; a registry module that resolves aliases and verifies checksum,
signature and golden predictions; a lifecycle poller with an atomic swap and a 15-minute rollback
window; `async def` endpoints with inline inference and one intra-op thread per worker; the
promotion rule and inference log as plain modules.

## Alternatives considered
- **BentoML:** packaging, adaptive batching and a runner model out of the box. Its runner
  abstraction and its own model store sit between MLflow aliases and the server; shadow/paired
  scoring, the verified-swap rules and the inference-log contract would be written as plugins
  anyway.
- **KServe (or Seldon) on Kubernetes:** canary rollouts, autoscaling, standard inference protocol.
  Needs a cluster plus Knative/Istio: far beyond an 8 GB laptop, and its traffic splitting is
  per-request random, not the deterministic per-entity hashing champion-challenger needs.
- **MLflow's built-in `mlflow models serve`:** fine for a demo, no hot reload, no routing, a
  generic pyfunc path slower than a tuned ONNX session.

## Consequences
- ~1,000 lines of service code the team owns, each explainable; behaviour is pinned by specs
  (contract tests with Schemathesis, lifecycle, resilience, parity).
- Things a platform would give for free are built deliberately and measured: micro-batching sits
  in Flink, autoscaling on requests/s is a Phase 14 HPA/KEDA job, the benchmark is ours.
- If the number of models grows past a handful, revisit KServe/BentoML; the ONNX artefacts and the
  `/v1` contract carry over.

# Model server benchmark (P09 session 4)

**Machine:** the development laptop (16 logical CPUs, WSL2, ~7.8 GB), server with **2 Uvicorn
workers** (the planned 2-vCPU pod shape) and ONNX Runtime at 1 intra-op thread per worker. k6
1.4.2 runs in Docker on the same machine and reaches the server through Docker Desktop's
`host.docker.internal` NAT. Client and server share CPUs, so these are **laptop numbers**, not
a capacity statement for a production pod; the method is what carries over.

**Workload:** `POST /v1/models/price-anomaly/predict`, the 143 real price feature rows of
2026-03-17 chosen at random per request; open model (`constant-arrival-rate`), so a slow server
cannot hide latency by slowing the client (no coordinated omission).

## Tuning, one change at a time (200 req/s, 2 min)

| # | Change | p50 | p99 | Failed | Server stage means (fetch / transform / inference / serialise) |
|---|---|---|---|---|---|
| 0 | Baseline: forest of 200 trees, Settings() built per request | 163 ms | 1.24 s | 0.13% | 1.16 / 0.06 / **6.5** / 0.06 ms |
| 1 | Forest of 100 trees (the doc's size; 5,410 -> ~2,700 ONNX nodes) | 9.6 ms | 298 ms | 0% | — |
| 2 | Settings parsed once per worker (found via the feature_fetch stage) | 8.3 ms | 103 ms | 0% | 0.07 / 0.06 / **3.6** / 0.06 ms |

The stage histograms did their job twice: inference was 80% of server time (model size), and a
"feature fetch" of 1.2 ms with no feature store configured pointed at per-request settings parsing.

## Latency vs throughput (after tuning; 30 s steps)

| Rate (req/s) | 50 | 100 | 150 | 200 | 250 | 300 |
|---|---|---|---|---|---|---|
| p50 | 8.3 ms | 7.9 ms | 7.7 ms | 9.6 ms | 9.9 ms | **277 ms** |
| p99 | 24.5 ms | 89 ms* | 50.4 ms | 610 ms* | 185 ms | 1.69 s |

\* Laptop noise (shared CPUs, 30 s steps): a separate 150 s run at 100 req/s measured p99 23.7 ms.

- **Knee ≈ 150 req/s** (p99 at the 50 ms SLO); **saturation ≈ 250–300 req/s** (p50 explodes).
- **Utilisation-law check:** ~3.6 ms inference + ~0.5 ms Python per request on 2 workers caps
  near 2 / 4.1 ms ≈ 490 req/s at 100% busy; the observed saturation is lower because k6 and
  Docker's NAT share the same CPUs.
- **Autoscaling target** (70% of the knee): **~105 req/s per pod-equivalent** on this machine.
  The HPA scales on requests/s per pod (KEDA Prometheus scaler), not CPU.
- **Batching:** a 100-row ONNX run costs 7.3 ms (0.07 ms/row) vs 3.4 ms for one row, which is
  why the Flink tick path micro-batches.

## Failure tests

| Test | Load | Result |
|---|---|---|
| Model swap under load (alias v3 -> v4 mid-run) | 100 req/s, 150 s | **0 failed of 15,001**; p50 9.3 ms, p99 23.7 ms; served v4, previous v3 |
| Worker kill (SIGKILL one of 2 workers) | 100 req/s, 60 s | **3 failed of 6,001 (0.05%)**; Uvicorn restarted the worker; readiness stayed green |
| Feature store slow/down | spec | 200 with `degraded: true`; last-known cache marks stale values degraded |
| Champion session failing | spec | `served_by: fallback` (logistic baseline) |
| Overload | spec | 503 + `Retry-After: 1`, problem+json |

## Not measured here (and why)

- **CFS throttling demo** (`intra_op_num_threads=8` under a 2-CPU cgroup limit): needs the server
  in a CPU-limited container; on the bare laptop there is no quota to exhaust.
- **Toxiproxy latency injection, spike and pod-kill chaos:** need a k3d/kind cluster; planned for
  Phase 14 staging, per the phase doc's fallback.

## Nightly gate

`.github/workflows/model-server-nightly.yml` runs a 60 s, 100 req/s baseline against a throwaway
registry and fails if p99 exceeds the recorded baseline by more than 20%
(`tests/load/regression_gate.py`; baseline in `tests/load/nightly-baseline.json`, recorded on the
laptop at 23.7 ms: re-record it from the first CI run, since runners differ).

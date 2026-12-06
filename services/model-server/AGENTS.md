# services/model-server/: rules for coding agents

Online model serving (Phase 09): FastAPI + ONNX Runtime, models loaded by MLflow alias. Root and
`services/AGENTS.md` apply too.

## Contracts it must honour
- The /v1 contract is `contracts/openapi/model-server.v1.json`, generated from `app/schemas.py`
  (`make model-server-openapi`); a spec fails if code and file drift. Breaking changes need /v2.
- Errors are RFC 7807 problem documents (`application/problem+json`), every status documented.
- A version is served only if its checksum, signature (= the server's feature set) and golden
  predictions all check out; ONNX parity with the native model is 1e-6 (ml/models parity specs).

## Rules
- Features go through `tessera_features` (the training encoder), never a second implementation.
- Prediction endpoints are `async def` and run ONNX inline (one inference per worker at a time);
  ONNX sessions use one intra-op thread. Slow work (explain) goes to the single-thread executor.
- Money is never computed here: decimals arrive as strings and become float32 only as features.

## Commands
`make model-server-test` (throwaway MLflow, ONNX parity, Schemathesis) · `make model-server-run`
(:8085, needs MLflow in the `ai` profile) · `make model-server-openapi`

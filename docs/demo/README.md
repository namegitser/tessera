# Tessera live demo: run-sheet (10–15 minutes)

## 30 minutes before

```bash
cd ~/tessera
make up PROFILES=core,edge,obs        # Postgres, Iceberg, Kafka, Redis + Trino, Superset + Prometheus, Grafana
docker compose -f infra/docker/docker-compose.yml --env-file .env --profile ai up -d --no-deps elasticsearch
make trino-views && make sync-roles   # entitlement-filtered views; roles (needs Keycloak, else skip: seed grants exist)
make sli-exporter &                   # business SLIs for Grafana (leave running)
make index-docs                       # re-index notices into Elasticsearch + pgvector (idempotent; needed after make down)
```

Then:
- **Check:** `make mcp-test` gives 34 passed, and `curl -s localhost:9200/loan-notices-v1/_count` gives 11 (wait ~20 s after Elasticsearch starts).
- **Warm up (avoids a cold first query on stage):**
  - open Superset (http://localhost:8088) as **meera** and load the three dashboards;
  - open Grafana (http://localhost:3000, admin) on the **Ops Control Tower**.
- **Claude in VS Code** (this repo):
  1. The MCP servers `tessera-meera` and `tessera-sara` come from `.mcp.json`. Approve both, then disable `tessera-sara`.
  2. Run `/mcp` to confirm 10 tools.
- **Passwords** are in `.env`: `TESSERA_SUPERSET_ADMIN_PASSWORD` for Superset logins and `TESSERA_GRAFANA_ADMIN_PASSWORD` for Grafana.

If RAM is tight, skip Elasticsearch: demo step 3 then answers "document search unavailable", which is honest.

## The demo

### 1. The problem in one sentence (30 s, no screen)
"A fund's operations team answers the same questions every day: what is today's NAV, is it signed off, what doesn't match the brokers, what's our risk. Tessera turns that into governed data that people *and* AI agents can ask, with every answer entitled, cited and audited."

### 2. Ask the platform in plain English, through MCP (3 min)
In Claude, with only **tessera-meera** enabled:

| Ask | Expect | Say |
| --- | --- | --- |
| "What was TSR-MASTER's NAV on 2026-03-16 and is it signed off?" | `get_nav` → **300,054.47 USD, NAV per share 5.0009, status DRAFT** | "It quotes the status: only SIGNED_OFF is official. The numbers are strings from the tool, never computed by the model." |
| "Which open breaks do we have and what's the likely cause?" | `list_breaks` → **47 breaks, all TSR-INEQ (India custodian)**, largest first, with rule hints / predicted causes | "Breaks are differences between our books and the custodian's." |
| "What does our worst stress scenario cost the credit book?" | `run_stress_test` → **hypo_combined: −47,740.54 USD** | "Risk numbers come from the risk engine's daily run." |

### 3. Documents with citations (1.5 min)
"Find the rate reset notice for loan LN-PCRD-021": `search_documents` returns the **LN-PCRD-021 RATE_RESET notice of 2026-03-16**, with header, page and quote, matched by both BM25 and vectors.
Say: "Keyword search finds exact loan IDs, meaning-search finds paraphrases; reciprocal rank fusion merges them. A query naming one loan is filtered to that loan."

### 4. The security beat: same tools, different user (2 min)
Disable **tessera-meera**, enable **tessera-sara** (Sara has only the US long/short book). Ask the same NAV question.

Expect an error: **"sara is not entitled to fund-level data of TSR-MASTER"**. Then ask "How many breaks are there per book?" (`query_data` SQL), and she gets **0 rows**.

Say: "Not a prompt rule: the permission check is in the query path. Trino views filter by the caller from one entitlement table, so no prompt can talk its way around it." Optional proof in a terminal:
```bash
docker exec tessera-trino-1 trino --user sara --execute "SELECT count(*) FROM iceberg.recon.breaks"   # Access Denied
docker exec tessera-postgres-1 psql -U ops -d ops -c "SELECT user_sub, tool, status, error_code, row_count FROM audit.mcp_calls ORDER BY at DESC LIMIT 5"
```
"Every call is audited: who, which tool, how many rows, and the trace id."

### 5. The same data for humans: Superset (2 min)
http://localhost:8088. Log in as **meera**:
- **Reconciliation:** 47 breaks by age bucket and counterparty;
- **Exposure and risk:** gross exposure 500,000 USD (the loan book);
- **NAV control:** NAV per share by class, with status DRAFT.

Log out and in as **sara**: the same dashboards are empty (her book has no data today).

Say: "Superset impersonates the logged-in user in Trino, so dashboards obey the same entitlements. While building this I found Superset's shared results cache serving Meera's rows to Sara. The cache is now off until it's scoped by entitlements, and a test guards it."

### 6. Operating it: SLOs and alerts (1.5 min)
http://localhost:3000, the **Ops Control Tower**: NAV row, data health, reconciliation, AI health.

Then open http://localhost:9090/alerts or http://localhost:8099/ (what "Slack" received):
- **DatasetVolumeDrop:** the US price file has 97 rows vs a 194-row median;
- **NavResidualAboveThreshold.**

Say: "These fired on real data. Alerts are SLO burn rates, not CPU graphs, and each links to a runbook."

### 7. Close (30 s)
"Fifty-plus pull requests; every component is tested. The AI only classifies, extracts and explains; money arithmetic is deterministic code, and agents can only propose changes that humans approve."

## If something fails on stage

| Symptom | Do this |
| --- | --- |
| Claude doesn't list the tessera tools | Use the terminal fallback: `make mcp-stdio U=meera` and show `tests` output; or run `uv run pytest -q services/mcp-server -k "nav or entitled"` (shows the Sara refusal as a passing spec) |
| A Trino query hangs | `docker restart tessera-trino-1`, wait for healthy (~40 s), `make trino-views` |
| Superset shows an error | Use the terminal: `docker exec tessera-trino-1 trino --user meera --catalog iceberg --execute "SELECT count(*) FROM ops_mart.v_break_ageing"` (47), then as sara (0) |
| No RAM | Stop `tessera-tempo-1 tessera-otel-collector-1 tessera-kafka-1 tessera-schema-registry-1` (not needed for the demo) |

## Known limits (say them if asked)
- **No API key in the demo**, so the natural-language copilot inside `query_data` is off and Claude writes the SQL. With a key, Tessera's own copilot writes it.
- **The local input guardrail (Llama Guard 1B)** measured 77.5% block / 15% false-block: below the bar, so it's documented, not claimed.
- **Live data is a few simulated days.** The full golden day is computed by hand by the owner.

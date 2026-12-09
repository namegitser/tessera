# Tessera developer commands. `make help` lists them.
SHELL := /bin/bash
PROFILES ?= core
comma := ,
ALL_PROFILES := --profile core --profile batch --profile stream --profile ai --profile obs --profile edge
COMPOSE := docker compose -f infra/docker/docker-compose.yml --env-file .env
GIT_SHA := $(shell git rev-parse --short HEAD)  # the Flink job version shown in Redis ibor:meta

# Spark 3.5 needs JDK 17 (decision #1); services use the default Java 21.
SPARK_JAVA_HOME ?= $(HOME)/.sdkman/candidates/java/17.0.21.1+2-tem
MLFLOW_URI ?= http://localhost:5050  # MLflow in the `ai` profile (Marquez owns :5000)

.PHONY: help up down ps logs test create-tables ingest conform conform-trades engines nav-signoff restate golden broker-files borrower-files sftp-fetch check-deliveries custodian-bronze recon-external borrower-bronze borrower-financials recon fact-break risk-mart risk-daily risk-gate risk-test catch-rate flink-job flink-savepoint flink-resume ticks sod flink-drill ibor-abor-check gate incident-relay late-trade-listener kafka-trades maintenance nport filings hello-iceberg topics registry-config gh-labels secmaster-run schemas compaction-demo paths generate env-check

help: ## list commands
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-15s %s\n", $$1, $$2}'

env-check:
	@test -f .env || { echo "No .env: run 'cp .env.example .env' and change the passwords."; exit 1; }

up: env-check ## start PROFILES (default core) and wait until every service is healthy
	$(COMPOSE) $(foreach p,$(subst $(comma), ,$(PROFILES)),--profile $(p)) up -d --build --wait

down: env-check ## stop all profiles (data volumes are kept)
	$(COMPOSE) $(ALL_PROFILES) down

ps: env-check ## show service status and health
	$(COMPOSE) $(ALL_PROFILES) ps

logs: env-check ## follow logs: make logs S=kafka
	$(COMPOSE) $(ALL_PROFILES) logs -f $(S)

test: ## unit tests: Python and JVM
	JAVA_HOME=$(SPARK_JAVA_HOME) uv run pytest tests/unit pipelines/tests -q # Spark specs need JDK 17
	./gradlew test --quiet

create-tables: env-check ## create the Iceberg namespaces and tables from contracts/tables (idempotent)
	JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.common.contracts

ingest: env-check ## fetch + land + load one source: make ingest SOURCE=fred.sofr DATE=2026-03-16
	@set -a && . ./.env && set +a && export PYTHONPATH=pipelines && \
	uv run python -m extractors.run --source $(SOURCE) --date $(DATE); rc=$$?; \
	if [ $$rc -eq 3 ]; then exit 0; elif [ $$rc -ne 0 ]; then exit $$rc; fi; \
	JAVA_HOME=$(SPARK_JAVA_HOME) uv run python -m spark_jobs.ingest.load_bronze --source $(SOURCE) --date $(DATE)

conform: env-check ## security master + bronze -> silver for one date: make conform DATE=2026-03-16
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.conform.run --date $(DATE)

conform-trades: env-check ## bronze.trades_raw -> trading.trades (bitemporal): make conform-trades [CUTOFF=2026-03-17T01:30:00Z]
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.conform.trades $(if $(CUTOFF),--cutoff $(CUTOFF),)

engines: env-check ## fund engines for one date (P03): make engines DATE=2026-03-16 [STEP=lots]
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.engines.run_engines --date $(DATE) $(if $(STEP),--step $(STEP),)

nav-signoff: env-check ## four-eyes NAV status: make nav-signoff DATE=… ACTION=REVIEW|SIGN_OFF|REJECT MAKER=… [CHECKER=…]
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.engines.nav_signoff --date $(DATE) --action $(ACTION) $(if $(MAKER),--maker $(MAKER),) $(if $(CHECKER),--checker $(CHECKER),)

restate: env-check ## restatement check of a signed-off date (P03 §10): make restate DATE=2026-03-16 [APPROVE=1]
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.engines.run_restatement --date $(DATE) $(if $(APPROVE),--approve,)

golden: ## golden-day test (P03 §12): runs the engines on tests/golden/2026-03-16 and compares to the hand-computed expected CSVs
	JAVA_HOME=$(SPARK_JAVA_HOME) uv run pytest pipelines/tests/test_golden_day.py -q -rs

recon: env-check ## daily reconciliation -> recon.breaks + break_history (P05): make recon DATE=2026-03-16 [AS_OF=2026-12-06T00:00:00+00:00]
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.engines.recon.run_recon --date $(DATE) $(if $(AS_OF),--as-of-knowledge-ts $(AS_OF),)

risk-mart: env-check ## risk_mart returns + exposures (P07): make risk-mart DATE=2026-03-16 [AS_OF=…] [REBUILD=1]
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.marts.build_risk_mart --date $(DATE) $(if $(AS_OF),--as-of-knowledge-ts $(AS_OF),) $(if $(REBUILD),--rebuild,)

risk-daily: env-check ## VaR/ES + backtest from risk_mart (P07): make risk-daily DATE=2026-03-17
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.marts.risk_daily --date $(DATE)

risk-gate: ## VaR model gate on the fixed panels (exit 1 = blocks a risk-model change)
	cd ml/risk && OMP_NUM_THREADS=2 uv run python -m gate.var_backtest_gate

mlflow-db: env-check ## create the mlflow database and role on an existing Postgres volume (idempotent)
	$(COMPOSE) exec -T postgres sh -c 'psql -U "$$POSTGRES_USER" -d postgres -tAc "SELECT 1 FROM pg_roles WHERE rolname = '"'"'mlflow'"'"'" | grep -q 1 || psql -U "$$POSTGRES_USER" -d postgres -v ON_ERROR_STOP=1 -c "CREATE ROLE mlflow LOGIN PASSWORD '"'"'$$TESSERA_PG_MLFLOW_PASSWORD'"'"'" -c "CREATE DATABASE mlflow OWNER mlflow" -c "REVOKE ALL ON DATABASE mlflow FROM PUBLIC"'

ml-features: env-check ## point-in-time ml_features tables for a date (P08): make ml-features DATE=2026-03-17 [AS_OF=…]
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ml_features.build_features --date $(DATE) $(if $(AS_OF),--as-of-knowledge-ts $(AS_OF),)

ml-labels: env-check ## OFFLINE training labels, reads the answer key as sim_eval (ADR 0017 am. 1): make ml-labels FROM=… TO=…
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ml_features.build_labels --from $(FROM) --to $(TO)

ml-train: env-check ## train + register break-classifier and price-anomaly (MLflow on :5050, `ai` profile): make ml-train [CUTOFF=…]
	set -a && . ./.env && set +a && MLFLOW_TRACKING_URI=$(MLFLOW_URI) JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ml_train.train_models $(if $(CUTOFF),--cutoff $(CUTOFF),)

ml-champion: ## a human promotes a version (P08 step 14): make ml-champion MODEL=price-anomaly VERSION=1
	MLFLOW_TRACKING_URI=$(MLFLOW_URI) uv run python -c "from tessera_models.common.mlflow_utils import set_champion; set_champion('$(MODEL)', '$(VERSION)')"

ml-score: env-check ## advisory scoring (P08 step 19): make ml-score WHAT=prices|breaks|credit DATE=… [VERSION=…]
	set -a && . ./.env && set +a && MLFLOW_TRACKING_URI=$(MLFLOW_URI) JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ml_score.score --what $(WHAT) --date $(DATE) $(if $(VERSION),--model-version $(VERSION),)

ml-monitor: env-check ## drift + rolling performance of the champions (P08 step 20): make ml-monitor DATE=…
	set -a && . ./.env && set +a && MLFLOW_TRACKING_URI=$(MLFLOW_URI) JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ml_score.monitor --date $(DATE)

ml-cards: ## regenerate MODEL_CARD.md from the registry (P08 step 21)
	MLFLOW_TRACKING_URI=$(MLFLOW_URI) uv run python -m tessera_models.common.model_card

ml-gate: ## break-classifier CI gate on the fixed fixture (exit 1 = this change makes it worse)
	cd ml/models && OMP_NUM_THREADS=2 uv run python -m ml_gate.break_classifier_gate

eval: ## agent eval gate: make eval AGENT=extraction [N=300] | AGENT=copilot [MODEL=mock|gateway]; exit 1 below thresholds.yaml
	if [ -f .env ]; then set -a; . ./.env; set +a; fi; $(if $(filter copilot,$(AGENT)),uv run python -m tessera_agents.evals.copilot,uv run python -m tessera_agents.evals.runner --n $(or $(N),300))

mcp-test: ## MCP server protocol specs (P11): in-process SDK client, golden-day fixture, no containers
	uv run pytest -q services/mcp-server

mcp-stdio: ## run the Tessera MCP server on stdio as U=<user> (meera | sara | daniel); Claude Code reads .mcp.json
	TESSERA_MCP_USER=$(or $(U),meera) uv run --quiet tessera-mcp

mcp-http: ## MCP server on Streamable HTTP :8000/mcp (Keycloak bearer tokens, Trino backend); needs PROFILES=core,edge
	TESSERA_MCP_BACKEND=trino uv run --quiet tessera-mcp --http

trino-views: ## (re)create the entitlement-filtered agent_views and dashboard v_* views in Trino (views on missing tables are skipped)
	docker exec tessera-trino-1 trino --user admin --ignore-errors -f /etc/trino/agent_views.sql 2>&1 | grep -E "failed|CREATE" || true
	docker exec tessera-trino-1 trino --user admin --ignore-errors -f /etc/trino/dashboard_views.sql 2>&1 | grep -E "failed|CREATE" || true

pg-vector: ## enable pgvector in the ops database on an existing volume (fresh volumes get it from init.sh)
	$(COMPOSE) exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d ops -c "CREATE EXTENSION IF NOT EXISTS vector;"'

index-docs: ## chunk bronze.documents into agent_knowledge.doc_chunks and index ES + pgvector (idempotent; P11 step 14)
	uv run python -m tessera_agents.indexer.build

sli-exporter: ## business SLIs as Prometheus gauges on :9108 (P12); Prometheus/Grafana: PROFILES=core,obs
	uv run --quiet tessera-sli-exporter

superset-init: ## Superset schema, admin, demo users, Trino connection and dashboards (idempotent; PROFILES=core,edge)
	docker exec tessera-superset-1 superset db upgrade
	docker exec -e ADMIN_PW="$$(grep ^TESSERA_SUPERSET_ADMIN_PASSWORD .env | cut -d= -f2)" tessera-superset-1 sh -c 'superset fab create-admin --username admin --firstname Tessera --lastname Admin --email admin@tessera.example --password "$$ADMIN_PW"'
	docker exec tessera-superset-1 superset init
	uv run python analytics/superset/bootstrap.py

sync-roles: ## copy Keycloak realm-role memberships into security.user_roles (P11 step 3)
	uv run python -m tessera_mcp.sync_roles

ml-test: ## ML feature, label and model specs (no containers, no Spark)
	OMP_NUM_THREADS=2 uv run pytest -q ml/features ml/models

model-server-run: ## the online model server on :8085, models by MLflow alias (P09; needs the `ai` profile)
	MLFLOW_TRACKING_URI=$(MLFLOW_URI) uv run uvicorn app.main:app --app-dir services/model-server --port 8085 --workers 1

model-server-openapi: ## regenerate contracts/openapi/model-server.v1.json after a deliberate API change
	uv run python -c "import json; from app.main import app; open('contracts/openapi/model-server.v1.json', 'w').write(json.dumps(app.openapi(), indent=2, sort_keys=True) + '\n')"

model-server-test: ## model-server specs incl. ONNX parity and Schemathesis (throwaway MLflow, no containers)
	OMP_NUM_THREADS=2 uv run pytest -q services/model-server/tests ml/models/tests/test_onnx_parity.py

# Feast runs in its own throwaway environment, never in uv.lock (ADR 0019: Feast 0.69 needs pandas < 3).
FEAST_ENV := TESSERA_FEAST_REDIS=$${TESSERA_FEAST_REDIS:-localhost:6379} uv run --no-project --python 3.12 --with "feast[redis]==0.69.0" --with-editable libs/tessera_core --with-editable ml/features
FEAST := $(FEAST_ENV) feast -c ml/features/feast_repo

feast-export: env-check ## one day's ml_features -> Parquet for Feast's offline store: make feast-export DATE=…
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ml_features.export_feast --date $(DATE)

feast-apply: ## register the Feast entities and feature views (P09 step 9)
	$(FEAST) apply

feast-materialize: ## offline -> Redis up to END (as_of_ts, UTC); a replay passes START too: make feast-materialize [START=…] END=…
	$(FEAST) $(if $(START),materialize $(START) $(END),materialize-incremental $(END))

feast-serve: ## Feast's feature server on :6566 (the model server reads online features from it)
	$(FEAST) serve --port 6566

feast-parity: ## online == offline for every entity of a day (exit 1 on any mismatch): make feast-parity DATE=…
	$(FEAST_ENV) python ml/features/feast_repo/parity.py $(DATE)

risk-test: ## risk engine specs (no containers, no Spark; OMP_NUM_THREADS=2 leaves cores to Docker)
	OMP_NUM_THREADS=2 uv run pytest -q ml/risk

dims: env-check ## rebuild the conformed ops_mart dimensions (date, book, fund, share class, counterparty; P12)
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.marts.build_dims

fact-break: env-check ## recon.breaks -> ops_mart.fact_break for a date: make fact-break DATE=2026-03-17
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.marts.fact_break --date $(DATE)

catch-rate: env-check ## catch rate per fault type over a simulated range (runs as sim_eval): make catch-rate FROM=2026-03-02 TO=2026-03-27
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python tests/faults/catch_rate.py --from $(FROM) --to $(TO)

flink-job: env-check ## build the positions job jar and submit it to the stream-profile Flink cluster (P04)
	./gradlew -q :streaming:flink-positions:shadowJar && ./gradlew --stop -q
	$(COMPOSE) exec -T flink-jobmanager flink run -d /opt/flink/usrlib/flink-positions.jar --job-version $(GIT_SHA)

flink-savepoint: env-check ## stop the running positions job with a savepoint (P04 step 15); prints its path
	$(COMPOSE) exec -T flink-jobmanager bash -c 'flink stop --savepointPath s3://flink/savepoints $$(flink list -r 2>/dev/null | grep tessera-positions | head -1 | cut -d" " -f4)'

flink-resume: env-check ## rebuild and resume the job from a savepoint: make flink-resume SAVEPOINT=s3://flink/savepoints/savepoint-…
	./gradlew -q :streaming:flink-positions:shadowJar && ./gradlew --stop -q
	$(COMPOSE) exec -T flink-jobmanager flink run -d -s $(SAVEPOINT) /opt/flink/usrlib/flink-positions.jar --job-version $(GIT_SHA)

broker-files: env-check ## PB-ALPHA + CUST-BHARAT files for a date (P05): make broker-files D=2026-03-16 [DELIVER=1] [LATE=1] [DRIFT=RENAME_COLUMN]
	set -a && . ./.env && set +a && uv run --package tessera-broker-files python -m broker_files.run --date $(D) $(if $(DELIVER),--deliver,) $(if $(LATE),--deliver-late,) $(if $(DRIFT),--force-drift $(DRIFT),)

sim-notices: env-check ## agent-bank loan notices + ground truth for a date; faults to the hidden answer key (P10): make sim-notices DATE=2026-03-16
	set -a && . ./.env && set +a && TESSERA_SIM_DSN=postgresql://sim:$${TESSERA_PG_SIM_PASSWORD}@localhost:5432/sim uv run python -m loan_notices.cli --date $(DATE)

notices-intake: env-check ## drop a day's notices into intake (idempotent by SHA-256): make notices-intake DATE=2026-03-16
	set -a && . ./.env && set +a && uv run python -m tessera_agents.intake --dir data/sim/notices/$(DATE)

documents-bronze: env-check ## docs.documents -> bronze.documents (append-only, new documents only)
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ingest.documents_to_bronze

post-loan-events: env-check ## pending postings -> bitemporal credit.loan_events / credit.rate_resets (P10; re-run safe)
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.credit.post_loan_events

borrower-files: ## borrower financials workbooks for a quarter (P05): make borrower-files Q=2026Q1
	uv run --package tessera-broker-files python -m broker_files.borrower --quarter $(Q)

sftp-fetch: env-check ## fetch one counterparty's delivery from SFTP into landing + manifest: make sftp-fetch SOURCE=pb_alpha D=2026-03-16
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ingest.sftp_fetch --source $(SOURCE) --date $(D)

check-deliveries: env-check ## MISSING / LATE deliveries against contracts/files/expected_deliveries.yaml: make check-deliveries D=2026-03-16
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ingest.sftp_fetch --check-deliveries --date $(D)

custodian-bronze: env-check ## fetched CUST-BHARAT statements -> bronze (layout + trailer checks): make custodian-bronze D=2026-03-16
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ingest.load_custodian_bronze --date $(D)

recon-external: env-check ## custodian bronze -> recon.pb_positions / pb_cash: make recon-external D=2026-03-16
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.conform.recon_external --date $(D)

borrower-bronze: env-check ## land + load a quarter's borrower workbooks: make borrower-bronze Q=2026Q1
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ingest.load_borrower_bronze --quarter $(Q)

borrower-financials: env-check ## borrower bronze -> credit.borrower_financials (recomputed ratios): make borrower-financials Q=2026Q1
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.conform.borrower_financials --quarter $(Q)

flink-drill: env-check ## exactly-once failure drill (P04 step 14): kills the TaskManager twice during a replay
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python tests/acceptance/phase04/failure_drill.py $(if $(DATE),$(DATE),2026-03-16)

ibor-abor-check: env-check ## nightly IBOR-ABOR consistency check (P04 step 16): make ibor-abor-check DATE=2026-03-16
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ibor.ibor_abor_check --date $(DATE)

gate: env-check ## run a quality gate (P06): make gate GATE=GATE_1 DATE=2026-03-16 (exit 2 = blocked)
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.quality.gate --gate $(GATE) --date $(DATE)

incident-relay: env-check ## publish ops.outbox to Kafka ops.incidents.v1 (P06; loop, Ctrl-C to stop) [ONCE=1]
	set -a && . ./.env && set +a && PYTHONPATH=pipelines uv run python -m spark_jobs.ops.incident_relay $(if $(ONCE),--once,)

late-trade-listener: env-check ## late trades -> meta.restatement_requests -> restatement DAG (P06; Ctrl-C to stop)
	set -a && . ./.env && set +a && PYTHONPATH=pipelines uv run python -m spark_jobs.ops.late_trade_listener

sod: env-check ## start-of-day positions for the IBOR (P04): make sod DATE=2026-03-16 [FROM_SEED=1]
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ibor.build_sod_positions --date $(DATE) $(if $(FROM_SEED),--from-seed,)

ticks: env-check ## publish a day's intraday ticks to Kafka: make ticks D=2026-03-16 [SPEED=60] [LIMIT=30]
	set -a && . ./.env && set +a && uv run --package tessera-tick-replayer python -m tick_replayer.publish --date $(D) --speed $(if $(SPEED),$(SPEED),60) $(if $(LIMIT),--limit $(LIMIT),)

maintenance: env-check ## Iceberg compaction, snapshot expiry (30 d), orphan cleanup, manifest rewrite on every table
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.maintenance.iceberg_maintenance

nport: env-check ## SEC N-PORT seed filings (sim.yaml) -> bronze.nport_holdings: make nport DATE=2025-12-31
	@set -a && . ./.env && set +a && export PYTHONPATH=pipelines && \
	uv run python -m extractors.run --source sec.nport --date $(DATE) && \
	JAVA_HOME=$(SPARK_JAVA_HOME) uv run python -m spark_jobs.ingest.nport_loader --date $(DATE)

filings: env-check ## the day's 8-Ks of the US universe -> bronze.filings: make filings DATE=2026-03-16
	@set -a && . ./.env && set +a && export PYTHONPATH=pipelines && \
	uv run python -m extractors.run --source sec.8k --date $(DATE); rc=$$?; \
	if [ $$rc -eq 3 ]; then exit 0; elif [ $$rc -ne 0 ]; then exit $$rc; fi; \
	JAVA_HOME=$(SPARK_JAVA_HOME) uv run python -m spark_jobs.ingest.filings_loader --date $(DATE)

kafka-trades: env-check ## Kafka trading.trade_events.v1 -> bronze.trades_raw (new offsets only; re-run safe)
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ingest.kafka_trades_to_bronze

inference-log-sink: env-check ## Kafka ml.inference_log.v1 -> bronze.inference_log (new offsets only; re-run safe)
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.ingest.inference_log_to_bronze

model-eval: env-check ## champion-challenger pairs + promotion report (P09 step 15): make model-eval DATE=… [MODEL=…]
	set -a && . ./.env && set +a && JAVA_HOME=$(SPARK_JAVA_HOME) PYTHONPATH=pipelines uv run python -m spark_jobs.marts.model_eval --date $(DATE) $(if $(MODEL),--model $(MODEL),)

hello-iceberg: env-check ## write and read one row in tessera.bronze.smoke_test
	JAVA_HOME=$(SPARK_JAVA_HOME) uv run python pipelines/spark_jobs/hello_iceberg.py

topics: env-check ## create Kafka topics from infra/docker/kafka/topics.yaml (idempotent)
	$(COMPOSE) exec -T kafka bash /scripts/create-topics.sh

registry-config: ## set Schema Registry global compatibility to BACKWARD (explicit, not default)
	@curl -sf -X PUT -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
	  --data '{"compatibility":"BACKWARD"}' http://localhost:8081/config && echo

gh-labels: ## create/update GitHub labels from .github/labels.yml (needs gh auth)
	uv run python .github/sync_labels.py

secmaster-run: env-check ## run the security master on :8090 against the Compose Postgres
	set -a && . ./.env && set +a && ./gradlew :services:security-master:bootRun

schemas: registry-config ## register value schemas + per-subject compatibility from topics.yaml
	uv run --with pyyaml python contracts/register_schemas.py

paths: ## build one day's tick paths: make paths D=2026-03-16 (needs data/sim/closes.csv: dvc pull)
	uv run python -m tick_replayer.build_path --date $(D)

generate: env-check ## make generate D=2026-03-16, or ARGS="--from 2026-03-16 --to 2026-04-13 --log-faults"
	set -a && . ./.env && set +a && ./gradlew -q :simulators:trade-generator:run --args="$(if $(ARGS),$(ARGS),--date $(D))"

compaction-demo: env-check ## watch a compacted topic drop old versions (~3 min, needs `make schemas`)
	bash infra/docker/kafka/compaction-demo.sh

dag-test: ## DAG specs in a throwaway Airflow 3.3.1 env (never in uv.lock, decision #27)
	UV_CONSTRAINT=infra/docker/airflow/constraints-3.12.txt uv run --no-project --python 3.12 \
	  --with-requirements infra/docker/airflow/requirements.txt --with pytest \
	  pytest tests/dags -q -p no:cacheprovider -c /dev/null --rootdir .

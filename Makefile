# Tessera developer commands. `make help` lists them.
SHELL := /bin/bash
PROFILES ?= core
comma := ,
ALL_PROFILES := --profile core --profile batch --profile stream --profile ai --profile obs --profile edge
COMPOSE := docker compose -f infra/docker/docker-compose.yml --env-file .env

# Spark 3.5 needs JDK 17 (decision #1); services use the default Java 21.
SPARK_JAVA_HOME ?= $(HOME)/.sdkman/candidates/java/17.0.21.1+2-tem

.PHONY: help up down ps logs test hello-iceberg hello-kafka topics registry-config gh-labels secmaster-run schemas compaction-demo paths generate env-check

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
	uv run pytest tests/unit -q
	./gradlew test --quiet

hello-iceberg: env-check ## write and read one row in tessera.bronze.smoke_test
	JAVA_HOME=$(SPARK_JAVA_HOME) uv run python pipelines/spark_jobs/hello_iceberg.py

topics: env-check ## create Kafka topics from infra/docker/kafka/topics.yaml (idempotent)
	$(COMPOSE) exec -T kafka bash /scripts/create-topics.sh

registry-config: ## set Schema Registry global compatibility to BACKWARD (explicit, not default)
	@curl -sf -X PUT -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
	  --data '{"compatibility":"BACKWARD"}' http://localhost:8081/config && echo

hello-kafka: topics registry-config ## produce one Avro record and consume it back exactly
	uv run python simulators/hello_kafka/produce.py
	uv run python simulators/hello_kafka/consume.py

gh-labels: ## create/update GitHub labels from .github/labels.yml (needs gh auth)
	uv run python .github/sync_labels.py

secmaster-run: env-check ## run the security master on :8090 against the Compose Postgres
	set -a && . ./.env && set +a && ./gradlew :services:security-master:bootRun

schemas: registry-config ## register value schemas + per-subject compatibility from topics.yaml
	uv run --with pyyaml python contracts/register_schemas.py

paths: ## build one day's tick paths: make paths D=2026-03-16 (needs data/sim/closes.csv: dvc pull)
	uv run python -m tick_replayer.build_path --date $(D)

generate: ## generate one business day and print a summary: make generate D=2026-03-16 (needs its paths)
	./gradlew -q :simulators:trade-generator:run --args="--date $(D)"

compaction-demo: env-check ## watch a compacted topic drop old versions (~3 min, needs `make schemas`)
	bash infra/docker/kafka/compaction-demo.sh

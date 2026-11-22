# Tessera developer commands. `make help` lists them.
SHELL := /bin/bash
PROFILES ?= core
comma := ,
ALL_PROFILES := --profile core --profile batch --profile stream --profile ai --profile obs --profile edge
COMPOSE := docker compose -f infra/docker/docker-compose.yml --env-file .env

# Spark 3.5 needs JDK 17 (decision #1); services use the default Java 21.
SPARK_JAVA_HOME ?= $(HOME)/.sdkman/candidates/java/17.0.21.1+2-tem

.PHONY: help up down ps logs test hello-iceberg env-check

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

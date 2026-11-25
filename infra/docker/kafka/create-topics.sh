#!/usr/bin/env bash
# Create Kafka topics. Idempotent: safe to run on every `make topics`.
# Auto-creation is disabled on the broker, so a topic exists only if it is listed here.
# Runs inside the kafka container: `docker compose exec kafka bash /scripts/create-topics.sh`.
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka:29092}"
KT=/opt/kafka/bin/kafka-topics.sh

# name | partitions | config (comma-separated)
TOPICS=(
  "sandbox.hello.v1|1|retention.ms=86400000,cleanup.policy=delete"
)

for spec in "${TOPICS[@]}"; do
  IFS='|' read -r name partitions config <<<"$spec"
  config_args=()
  IFS=',' read -ra pairs <<<"$config"
  for kv in "${pairs[@]}"; do config_args+=(--config "$kv"); done
  "$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1 \
    "${config_args[@]}" >/dev/null
  echo "topic ready: $name ($partitions partitions; $config)"
done

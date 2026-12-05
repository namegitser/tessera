#!/usr/bin/env bash
# Create the Kafka topics listed in topics.yaml. Idempotent: run it any number of times.
# Auto-creation is disabled on the broker, so a topic exists only if it is listed there.
# Runs inside the kafka container (make topics). The image has no YAML tool, so the flat
# "key: value" format of topics.yaml is parsed with awk.
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka:29092}"
KT=/opt/kafka/bin/kafka-topics.sh
SPEC="${SPEC:-/scripts/topics.yaml}"

# Emit one "name|partitions|config" line per topic.
specs=$(awk '
  /^[[:space:]]*- name:/ { if (name) print name "|" parts "|" cfg; name=$3; parts=""; cfg="" }
  /^[[:space:]]*partitions:/ { parts=$2 }
  /^[[:space:]]*config:/ { cfg=$2 }
  END { if (name) print name "|" parts "|" cfg }
' "$SPEC")

while IFS='|' read -r name partitions config; do
  config_args=()
  IFS=',' read -ra pairs <<<"$config"
  for kv in "${pairs[@]}"; do config_args+=(--config "$kv"); done
  "$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1 \
    "${config_args[@]}" >/dev/null
  # --create only applies configs to a NEW topic; --alter makes topics.yaml win for existing ones
  # too (setting a value it already has changes nothing, so this stays idempotent).
  [ -n "$config" ] && /opt/kafka/bin/kafka-configs.sh --bootstrap-server "$BOOTSTRAP" --alter \
    --entity-type topics --entity-name "$name" --add-config "$config" >/dev/null
  echo "topic ready: $name ($partitions partitions; $config)"
done <<<"$specs"

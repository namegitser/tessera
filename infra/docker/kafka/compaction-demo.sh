#!/usr/bin/env bash
# P01 step 11: watch log compaction happen on a demo copy of reference.securities.v1.
#
# The real topic keeps Kafka's default segment.ms (7 days), so locally compaction never seems to
# run: the cleaner only touches CLOSED segments, and a segment closes only when a record arrives
# after segment.ms has passed. The demo topic closes segments after 60 s and cleans as soon as
# 1 % of the log is "dirty" (superseded records).
#
# Expected: 49 records before; after the cleaner runs, 2 records (v49 in the cleaned segment,
# v50 in the open segment, which is never compacted). The last record is always v50.
set -euo pipefail
cd "$(dirname "$0")/../../.."

COMPOSE="docker compose -f infra/docker/docker-compose.yml --env-file .env"
TOPIC=demo.securities.compaction
KEY=00000000-0000-5000-8000-0000000000d0 # one made-up security_id
TOPICS="$COMPOSE exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"

echo "== (re)creating $TOPIC"
$TOPICS --delete --topic "$TOPIC" --if-exists
while $TOPICS --list | grep -qx "$TOPIC"; do sleep 1; done # deletion is asynchronous
$TOPICS --create --topic "$TOPIC" --partitions 1 --replication-factor 1 \
  --config cleanup.policy=compact --config segment.ms=60000 --config min.cleanable.dirty.ratio=0.01

# The serializer only writes if the topic's subject knows the schema. Register the SAME contract
# file under the demo subject; the registry de-duplicates it and returns the existing id.
SCHEMA_ID=$(python3 -c 'import json, sys; print(json.dumps({"schema": open(sys.argv[1]).read()}))' \
  contracts/avro/reference/security_state.v1.avsc |
  curl -sf -X POST -H 'Content-Type: application/vnd.schemaregistry.v1+json' --data @- \
    "http://localhost:8081/subjects/$TOPIC-value/versions" |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["id"])')
echo "schema id: $SCHEMA_ID"

# One SecurityState record per version, in Avro's JSON encoding. Decimals are bytes written as
# \u00XX characters: lot_size 1 -> unscaled 10^10 = 02 54 0B E4 00; tick_size 0.01 -> 05 F5 E1 00.
record() {
  local v=$1 now
  now=$(date +%s%3N)
  printf '%s|{"security_id":"%s","version":%d,"status":"ACTIVE","valid_from":20528,"recorded_at":%s,"name":"DEMO CORP v%d","asset_class":null,"security_type":null,"currency":null,"primary_mic":null,"country_of_risk":null,"issuer_lei":null,"lot_size":"%s","tick_size":"%s","identifiers":[],"event_time":%s}\n' \
    "$KEY" "$KEY" "$v" "$now" "$v" '\u0002T\u000bä\u0000' '\u0005õá\u0000' "$now"
}

produce() { # versions $1..$2
  for v in $(seq "$1" "$2"); do record "$v"; done |
    $COMPOSE exec -T schema-registry kafka-avro-console-producer \
      --bootstrap-server kafka:29092 --topic "$TOPIC" \
      --property schema.registry.url=http://localhost:8081 \
      --property value.schema.id=$SCHEMA_ID --property auto.register.schemas=false \
      --property parse.key=true --property 'key.separator=|' \
      --property key.serializer=org.apache.kafka.common.serialization.StringSerializer 2>&1 |
    { grep -E 'Exception|Caused by' || true; } # show real errors, hide the tool's warnings
}

versions() { # prints the versions currently readable from offset 0
  $COMPOSE exec -T schema-registry kafka-avro-console-consumer \
    --bootstrap-server kafka:29092 --topic "$TOPIC" --from-beginning --timeout-ms 8000 \
    --property schema.registry.url=http://localhost:8081 2>/dev/null |
    python3 -c 'import sys, json; print([json.loads(l)["version"] for l in sys.stdin if l.startswith("{")])'
}

echo "== publishing versions 1..49"
produce 1 49
echo "before: $(versions)"

echo "== waiting 75 s so the next record rolls the segment (segment.ms=60000)"
sleep 75
produce 50 50

for i in $(seq 1 9); do
  sleep 20
  now=$(versions)
  echo "after $((i * 20)) s: $now"
  # Done once the 49 old versions are gone.
  python3 -c "import sys; sys.exit(0 if len($now) < 10 else 1)" && break
done

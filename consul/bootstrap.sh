#!/bin/sh
# Bootstrap Consul KV with Hazelcast + Message Queue + Mongo config.
# Runs once at compose startup; expects $CONSUL_HTTP_ADDR (e.g. http://consul:8500).

set -e

apk add --no-cache curl >/dev/null 2>&1 || true

CONSUL_HTTP_ADDR="${CONSUL_HTTP_ADDR:-http://consul:8500}"

echo "[bootstrap] Waiting for Consul at $CONSUL_HTTP_ADDR ..."
for i in $(seq 1 30); do
  if curl -fsS "$CONSUL_HTTP_ADDR/v1/status/leader" | grep -q ":"; then
    echo "[bootstrap] Consul is up."
    break
  fi
  sleep 2
done

put_kv() {
  KEY="$1"
  VALUE="$2"
  echo "[bootstrap] PUT $KEY = $VALUE"
  curl -fsS -X PUT --data-raw "$VALUE" "$CONSUL_HTTP_ADDR/v1/kv/$KEY" >/dev/null \
    && echo "  ok" \
    || echo "  FAILED for $KEY"
}

# --- Hazelcast cluster config (used by logging-service) ---
put_kv "config/hazelcast/cluster_name" "dev"
put_kv "config/hazelcast/members"      "hz1:5701,hz2:5701,hz3:5701"
put_kv "config/hazelcast/map_name"     "messages"

# --- Message Queue config (used by facade-service & counter-service) ---
put_kv "config/mq/cluster_name" "dev"
put_kv "config/mq/members"      "hz1:5701,hz2:5701,hz3:5701"
put_kv "config/mq/queue_name"   "transactions"

# --- MongoDB config (used by counter-service) ---
put_kv "config/mongo/uri" "mongodb://mongodb:27017"
put_kv "config/mongo/db"  "counter_service"

echo "[bootstrap] Done."

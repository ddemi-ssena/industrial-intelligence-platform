#!/bin/sh
# Create the platform's Kafka topics. Idempotent: existing topics are left unchanged.
# Runs inside the one-shot `kafka-init` compose service, against the internal listener.
set -eu

BOOTSTRAP="${BOOTSTRAP:-kafka:9092}"
TOPICS_BIN=/opt/kafka/bin/kafka-topics.sh
RETENTION_MS=604800000 # 7 days

create() {
  name="$1"
  partitions="$2"
  "$TOPICS_BIN" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1 \
    --config retention.ms="$RETENTION_MS" --config cleanup.policy=delete
}

# Keyed by machine_id; never change these partition counts without draining (ADR-0002).
create sensor.raw 3
create sensor.processed 3
create sensor.anomalies 1
create sensor.dlq 1

for name in sensor.raw sensor.processed sensor.anomalies sensor.dlq; do
  "$TOPICS_BIN" --bootstrap-server "$BOOTSTRAP" --describe --topic "$name"
done

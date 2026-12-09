#!/bin/sh
# Create the Kafka topics the OpenLineage pipeline uses. Safe to re-run (--if-not-exists).
#
#   BOOTSTRAP_SERVERS=b-1.kafka.internal:9096 COMMAND_CONFIG=./admin-client.properties \
#     ./kafka-connect/create-topics.sh
#
# Needs kafka-topics.sh from the Apache Kafka distribution (set KAFKA_TOPICS to its path if it is
# not on PATH). COMMAND_CONFIG is a client properties file with your TLS/SASL settings. Every value
# below can be overridden with the environment variable of the same name.
set -eu

KAFKA_TOPICS=${KAFKA_TOPICS:-kafka-topics.sh}
BOOTSTRAP_SERVERS=${BOOTSTRAP_SERVERS:?set BOOTSTRAP_SERVERS to your brokers}
OPENLINEAGE_TOPIC=${OPENLINEAGE_TOPIC:-openlineage.events}
OPENLINEAGE_DLQ_TOPIC=${OPENLINEAGE_DLQ_TOPIC:-openlineage.events.dlq}
PARTITIONS=${PARTITIONS:-6}
REPLICATION_FACTOR=${REPLICATION_FACTOR:-3}
MIN_INSYNC_REPLICAS=${MIN_INSYNC_REPLICAS:-2}
# Retention decides how far back the graph can be rebuilt by replaying the topic (docs/7-operations.md).
RETENTION_MS=${RETENTION_MS:-7776000000}          # 90 days
DLQ_RETENTION_MS=${DLQ_RETENTION_MS:-2592000000}  # 30 days

set -- --bootstrap-server "$BOOTSTRAP_SERVERS"
if [ -n "${COMMAND_CONFIG:-}" ]; then set -- "$@" --command-config "$COMMAND_CONFIG"; fi

# OpenLineage events from every producer. Events are keyed by job, so one partition keeps a job's
# events in order. 5 MB messages: events with full SQL, schemas and column lineage can pass 1 MB.
"$KAFKA_TOPICS" "$@" --create --if-not-exists --topic "$OPENLINEAGE_TOPIC" \
  --partitions "$PARTITIONS" --replication-factor "$REPLICATION_FACTOR" \
  --config min.insync.replicas="$MIN_INSYNC_REPLICAS" \
  --config retention.ms="$RETENTION_MS" \
  --config max.message.bytes=5242880 \
  --config compression.type=producer

# Dead-letter queue: records the connector cannot convert (for example invalid JSON).
"$KAFKA_TOPICS" "$@" --create --if-not-exists --topic "$OPENLINEAGE_DLQ_TOPIC" \
  --partitions 1 --replication-factor "$REPLICATION_FACTOR" \
  --config min.insync.replicas="$MIN_INSYNC_REPLICAS" \
  --config retention.ms="$DLQ_RETENTION_MS" \
  --config max.message.bytes=5242880

"$KAFKA_TOPICS" "$@" --describe --topic "$OPENLINEAGE_TOPIC"
"$KAFKA_TOPICS" "$@" --describe --topic "$OPENLINEAGE_DLQ_TOPIC"

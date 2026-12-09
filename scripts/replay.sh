#!/usr/bin/env bash
# Rebuild the lineage graph from the OpenLineage topic (docs/7-operations.md, "Replays").
#
#   CONNECT_URL=https://connect.internal:8083 NEO4J_URI=neo4j+s://neo4j.internal:7687 \
#   NEO4J_DATABASE=lineage NEO4J_USER=<user> NEO4J_PASSWORD=<password> ./scripts/replay.sh
#
# 1. stops the sink connector
# 2. deletes the lineage graph in NEO4J_DATABASE (NamespaceAlias nodes and the schema are kept)
# 3. rewinds the connector to the start of the topic (Kafka Connect 3.6+)
# 4. resumes it: the connector re-reads every event the topic still holds
#
# Events older than the topic's retention are gone: archive the topic if you need more history.
# Needs curl and cypher-shell. CONNECT_BASIC_AUTH=user:password if the Connect REST API needs it.
set -euo pipefail

CONNECT_URL=${CONNECT_URL:?set CONNECT_URL}
NAME=${CONNECTOR_NAME:-neo4j-openlineage-sink}
NEO4J_URI=${NEO4J_URI:?set NEO4J_URI}
NEO4J_DATABASE=${NEO4J_DATABASE:-lineage}
NEO4J_USER=${NEO4J_USER:?set NEO4J_USER}
NEO4J_PASSWORD=${NEO4J_PASSWORD:?set NEO4J_PASSWORD}
AUTH=()
[ -n "${CONNECT_BASIC_AUTH:-}" ] && AUTH=(-u "$CONNECT_BASIC_AUTH")

if [ "${1:-}" != "--yes" ]; then
  read -r -p "This deletes the lineage graph in database '$NEO4J_DATABASE' at $NEO4J_URI and replays the topic. Type the database name to continue: " answer
  [ "$answer" = "$NEO4J_DATABASE" ] || { echo "aborted"; exit 1; }
fi

connect() { curl -sf ${AUTH[@]+"${AUTH[@]}"} "$@"; }
state() { connect "$CONNECT_URL/connectors/$NAME/status" | grep -o '"state":"[A-Z]*"' | head -1 | cut -d'"' -f4; }
wait_for() { for _ in $(seq 1 60); do [ "$(state)" = "$1" ] && return 0; sleep 2; done; echo "timed out waiting for $1" >&2; exit 1; }

echo "stopping $NAME"
connect -X PUT "$CONNECT_URL/connectors/$NAME/stop" >/dev/null
wait_for STOPPED

echo "deleting the lineage graph in '$NEO4J_DATABASE' (NamespaceAlias nodes are kept)"
cypher-shell -a "$NEO4J_URI" -d "$NEO4J_DATABASE" -u "$NEO4J_USER" -p "$NEO4J_PASSWORD" \
  "MATCH (n) WHERE NOT n:NamespaceAlias CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 5000 ROWS"

echo "rewinding $NAME to the start of the topic"
connect -X DELETE "$CONNECT_URL/connectors/$NAME/offsets" >/dev/null

echo "resuming $NAME"
connect -X PUT "$CONNECT_URL/connectors/$NAME/resume" >/dev/null
wait_for RUNNING
echo "replaying: follow the consumer lag of group connect-$NAME until it reaches 0"

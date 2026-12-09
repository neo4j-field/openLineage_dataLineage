# Optional: a Kafka Connect worker image (Apache Kafka distribution) with the Neo4j Connector for
# Kafka installed. Use it if you run Connect in containers (Kubernetes, ECS) and build your own
# images. On an existing Connect cluster, only the download/unzip step matters: put the connector
# on every worker's plugin.path. See docs/3-kafka-connect.md.
# Fill in the placeholders in connect-distributed.properties first, or mount your own worker config
# over /opt/connect/connect-distributed.properties.
FROM apache/kafka:4.3.2

ARG NEO4J_KAFKA_CONNECTOR_VERSION=6.1.0
USER root
RUN set -eux; \
    mkdir -p /opt/connectors /opt/connect; \
    base="https://github.com/neo4j/neo4j-kafka-connector/releases/download/${NEO4J_KAFKA_CONNECTOR_VERSION}"; \
    zip="neo4j-kafka-connect-neo4j-${NEO4J_KAFKA_CONNECTOR_VERSION}.zip"; \
    wget -q -O "/tmp/${zip}" "${base}/${zip}"; \
    wget -q -O "/tmp/${zip}.sha256" "${base}/${zip}.sha256"; \
    echo "$(cut -d' ' -f1 /tmp/${zip}.sha256)  /tmp/${zip}" | sha256sum -c -; \
    unzip -q "/tmp/${zip}" -d /opt/connectors; \
    rm -f /tmp/${zip}*; \
    chown -R appuser:appuser /opt/connectors /opt/connect
COPY --chown=appuser:appuser connect-distributed.properties /opt/connect/connect-distributed.properties
USER appuser
EXPOSE 8083
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/connect/connect-distributed.properties"]

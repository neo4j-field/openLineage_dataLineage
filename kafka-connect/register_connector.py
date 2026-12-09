#!/usr/bin/env python3
"""Create or update the Neo4j sink connector that loads OpenLineage events into Neo4j.

The Cypher lives in openlineage-sink.cypher (next to this file), so it is reviewed and versioned as
code. This script embeds it in the connector config and PUTs the config to the Kafka Connect REST
API. PUT /connectors/<name>/config is idempotent: run it again after editing the Cypher, and
Connect restarts the task with the new query.

    CONNECT_URL=https://connect.internal:8083 NEO4J_URI=neo4j+s://neo4j.internal:7687 \\
      python kafka-connect/register_connector.py

    python kafka-connect/register_connector.py --print > connector.json
        writes the config instead, for Connect services you configure another way
        (Amazon MSK Connect, a Strimzi KafkaConnector resource, Confluent Platform...)

Standard library only. Environment variables:
  CONNECT_URL              Kafka Connect REST endpoint                (default http://localhost:8083)
  CONNECT_BASIC_AUTH       user:password, if the REST API needs basic authentication
  CONNECTOR_NAME                                                      (default neo4j-openlineage-sink)
  OPENLINEAGE_TOPIC        topic the producers write to               (default openlineage.events)
  OPENLINEAGE_DLQ_TOPIC    dead-letter topic                          (default openlineage.events.dlq)
  NEO4J_URI                Neo4j as seen from the Connect workers     (required, e.g. neo4j+s://host:7687)
  NEO4J_DATABASE                                                      (default lineage)
  NEO4J_USERNAME_CONFIG    value of neo4j.authentication.basic.username (default ${env:NEO4J_USER})
  NEO4J_PASSWORD_CONFIG    value of neo4j.authentication.basic.password (default ${env:NEO4J_PASSWORD})
                           Config-provider references, resolved on the workers, so the secret never
                           appears in the connector config. Examples:
                             ${file:/opt/connect/secrets/neo4j.properties:password}
                             ${env:NEO4J_PASSWORD}
  TASKS_MAX                                                           (default 1)
  BATCH_SIZE               events per Neo4j transaction               (default 200)
  DLQ_REPLICATION_FACTOR                                              (default 3)
"""
from __future__ import annotations

import base64
import json
import os
import pathlib
import sys
import time
import urllib.error
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
CONNECT_URL = os.environ.get("CONNECT_URL", "http://localhost:8083").rstrip("/")
NAME = os.environ.get("CONNECTOR_NAME", "neo4j-openlineage-sink")
TOPIC = os.environ.get("OPENLINEAGE_TOPIC", "openlineage.events")
DLQ_TOPIC = os.environ.get("OPENLINEAGE_DLQ_TOPIC", "openlineage.events.dlq")


def load_cypher() -> str:
    """Read the sink query, dropping full-line // comments and blank lines."""
    lines = (HERE / "openlineage-sink.cypher").read_text(encoding="utf-8").splitlines()
    kept = [ln.rstrip() for ln in lines if ln.strip() and not ln.strip().startswith("//")]
    return "\n".join(kept)


def connector_config() -> dict[str, str]:
    uri = os.environ.get("NEO4J_URI")
    if not uri:
        sys.exit("Set NEO4J_URI, for example neo4j+s://neo4j.internal:7687")
    return {
        "connector.class": "org.neo4j.connectors.kafka.sink.Neo4jConnector",
        "topics": TOPIC,
        # Events are keyed by job, so tasks.max can go up to the topic's partition count
        # (docs/7-operations.md, "Throughput and scaling").
        "tasks.max": os.environ.get("TASKS_MAX", "1"),
        # ---- Neo4j connection. Secrets are config-provider references, resolved by the workers.
        "neo4j.uri": uri,
        "neo4j.database": os.environ.get("NEO4J_DATABASE", "lineage"),
        "neo4j.authentication.type": "BASIC",
        "neo4j.authentication.basic.username": os.environ.get("NEO4J_USERNAME_CONFIG", "${env:NEO4J_USER}"),
        "neo4j.authentication.basic.password": os.environ.get("NEO4J_PASSWORD_CONFIG", "${env:NEO4J_PASSWORD}"),
        # ---- Cypher strategy: one query handles every OpenLineage event type.
        f"neo4j.cypher.topic.{TOPIC}": load_cypher(),
        "neo4j.cypher.bind-value-as-event": "false",   # the query reads the event as __value
        "neo4j.batch-size": os.environ.get("BATCH_SIZE", "200"),
        # ---- Converters: OpenLineage sends a string key and schemaless JSON.
        "key.converter": "org.apache.kafka.connect.storage.StringConverter",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
        # ---- Error handling: unreadable records go to the DLQ instead of stopping the sink.
        "errors.tolerance": "all",
        "errors.deadletterqueue.topic.name": DLQ_TOPIC,
        "errors.deadletterqueue.topic.replication.factor": os.environ.get("DLQ_REPLICATION_FACTOR", "3"),
        "errors.deadletterqueue.context.headers.enable": "true",
        "errors.log.enable": "true",
        "errors.log.include.messages": "false",
        "errors.retry.timeout": "300000",
        "errors.retry.delay.max.ms": "30000",
    }


def request(method: str, path: str, body: dict | None = None) -> tuple[int, dict | list | str]:
    headers = {"Content-Type": "application/json"}
    if os.environ.get("CONNECT_BASIC_AUTH"):
        headers["Authorization"] = "Basic " + base64.b64encode(os.environ["CONNECT_BASIC_AUTH"].encode()).decode()
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{CONNECT_URL}{path}", data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read().decode()
            return resp.status, json.loads(raw) if raw else ""
    except urllib.error.HTTPError as err:
        raw = err.read().decode()
        try:
            return err.code, json.loads(raw)
        except ValueError:
            return err.code, raw


def main() -> int:
    if "--print" in sys.argv[1:]:
        print(json.dumps({"name": NAME, "config": connector_config()}, indent=2))
        return 0

    config = connector_config()
    for _ in range(30):  # wait for the worker's REST API
        try:
            status, _ = request("GET", "/connectors")
            if status == 200:
                break
        except urllib.error.URLError:
            pass
        time.sleep(2)
    else:
        print(f"Kafka Connect not reachable at {CONNECT_URL}", file=sys.stderr)
        return 1

    status, body = request("PUT", f"/connectors/{NAME}/config", config)
    if status not in (200, 201):
        print(f"Failed to register connector ({status}): {body}", file=sys.stderr)
        return 1
    print(f"Connector '{NAME}' {'created' if status == 201 else 'updated'} for topic '{TOPIC}'")

    for _ in range(30):  # wait until the task is RUNNING (or report why not)
        time.sleep(2)
        _, st = request("GET", f"/connectors/{NAME}/status")
        tasks = st.get("tasks", []) if isinstance(st, dict) else []
        if tasks and all(t.get("state") == "RUNNING" for t in tasks):
            print(f"Connector '{NAME}' is RUNNING with {len(tasks)} task(s)")
            return 0
        failed = [t for t in tasks if t.get("state") == "FAILED"]
        if failed:
            print(f"Connector task FAILED:\n{failed[0].get('trace', '')[:4000]}", file=sys.stderr)
            return 1
    print("Connector did not reach RUNNING in time: check GET /connectors/<name>/status", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())

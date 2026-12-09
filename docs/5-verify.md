# Step 5: Verify the pipeline

Before the real producers are switched on, send known events through Kafka and Kafka Connect and
check what arrives in Neo4j. To keep test data out of the production graph, this step uses a
separate topic (`openlineage.verify`), connector (`neo4j-openlineage-verify`) and database
(`lineagetest`). The real topic, connector and `lineage` database are not touched.

The events are in [`sample-events/`](../sample-events/):
* `event-types/`: one hand-written example of each OpenLineage event type
* `example-pipeline.jsonl`: 111 events captured from Airflow, dbt, Spark and Python jobs running a
  small card and customer pipeline (S3 → Redshift → dbt marts, Kafka → Spark → ClickHouse, a
  declared stored procedure and a dashboard). All names and data are synthetic.

You need Python 3.10+, `cypher-shell`, `kafka-topics.sh` and `curl`, on a machine that can reach
Kafka, the Connect REST API and Neo4j.

## 5.1 Create the test database

As an admin. The script also lets the connector's role write to `lineagetest`, and creates a
`lineage_test_runner` user for the test suite:

```bash
cypher-shell -a neo4j+s://neo4j.internal:7687 -d system -u <admin> \
  -P "testerPassword => '<from your secrets manager>'" -f neo4j/test-database.cypher
cypher-shell -a neo4j+s://neo4j.internal:7687 -d lineagetest -u <admin> -f neo4j/schema.cypher
```

## 5.2 Create a verification topic and connector

```bash
OPENLINEAGE_TOPIC=openlineage.verify OPENLINEAGE_DLQ_TOPIC=openlineage.verify.dlq \
  PARTITIONS=1 RETENTION_MS=604800000 ./kafka-connect/create-topics.sh

CONNECTOR_NAME=neo4j-openlineage-verify NEO4J_DATABASE=lineagetest \
  OPENLINEAGE_TOPIC=openlineage.verify OPENLINEAGE_DLQ_TOPIC=openlineage.verify.dlq \
  python kafka-connect/register_connector.py
```

`BOOTSTRAP_SERVERS`, `COMMAND_CONFIG`, `CONNECT_URL` and `NEO4J_URI` are set as in steps
[1](1-kafka.md) and [3](3-kafka-connect.md). The producer principal you use below needs `Write` on
`openlineage.verify`. The Connect principal needs `Read` on it and on the group
`connect-neo4j-openlineage-verify`, and `Write` on `openlineage.verify.dlq`.

## 5.3 Publish the sample events

[`scripts/publish_events.py`](../scripts/publish_events.py) sends files of events to Kafka. It
keys each event the way OpenLineage clients do.

```bash
pip install confluent-kafka
python scripts/publish_events.py sample-events/event-types sample-events/example-pipeline.jsonl \
  --topic openlineage.verify --bootstrap "$BOOTSTRAP_SERVERS" --kafka-config producer.properties
# ...
# published 120 event(s) to openlineage.verify
```

`producer.properties` holds librdkafka settings, one `key=value` per line
(`security.protocol=SASL_SSL`, `sasl.mechanism=SCRAM-SHA-512`, `sasl.username=...`,
`sasl.password=...`).

## 5.4 Check that everything arrived

**Consumer lag is 0** on every partition (within about 10 seconds, the offset commit interval):

```bash
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVERS" --command-config "$COMMAND_CONFIG" \
  --describe --group connect-neo4j-openlineage-verify
```

**Nothing on the DLQ**: the end offset of `openlineage.verify.dlq` is 0:

```bash
kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP_SERVERS" --command-config "$COMMAND_CONFIG" \
  --topic openlineage.verify.dlq
```

**The connector is RUNNING**: `curl -s $CONNECT_URL/connectors/neo4j-openlineage-verify/status`.

**The graph has the expected size.** In the Enterprise Studio Query workbench ([step 6](6-query-tools.md)),
select the `lineagetest` database and run:

```cypher
CALL () {
  MATCH (n) RETURN labels(n)[0] AS kind, count(*) AS count
  UNION ALL
  MATCH ()-[r]->() RETURN type(r) AS kind, count(*) AS count
}
RETURN kind, count
ORDER BY kind
```

Loaded once into an empty `lineagetest`, the sample events produce exactly:

| Nodes | | Relationships | |
|---|---|---|---|
| `Table` | 21 | `FEEDS` (table and column level) | 115 |
| `Column` | 120 | `HAS_COLUMN` | 120 |
| `Job` | 33 | `INFLUENCES` | 11 |
| `JobVersion` | 33 | `HAS_VERSION` | 33 |
| `Run` | 52 | `INPUT_TO` / `OUTPUTS` | 31 / 18 |
| `TableVersion` | 30 | `EXECUTED` | 52 |
| | | `READ` / `WROTE` | 46 / 25 |
| | | `VERSION_OF` | 30 |
| | | `PARENT` | 45 |

Publishing the same events again changes nothing, because the sink is idempotent.

**The lineage connects across tools.** Everything upstream and downstream of the ClickHouse table,
across Kafka, Spark, Redshift, dbt and a dashboard. Use the graph view:

```cypher
MATCH (t:Table {namespace: 'clickhouse://bank-clickhouse:8123', name: 'analytics.card_transactions_rt'})
MATCH p = (:Table)-[:FEEDS]->*(t)-[:FEEDS]->*(:Table)
RETURN p
```

Then try the queries in [lineage-queries.md](lineage-queries.md) and
[gds-impact-analysis.md](gds-impact-analysis.md). Every example name in them comes from these
sample events.

## 5.5 Send events from a real producer

To check a producer's Kafka settings without running a real job, run the Python example in dry-run
mode. It skips Redshift but sends its events:

```bash
pip install -r producers/python/requirements.txt
cd producers/python
DRY_RUN=1 OPENLINEAGE_NAMESPACE=bank-python \
OPENLINEAGE__TRANSPORT__TYPE=kafka OPENLINEAGE__TRANSPORT__TOPIC=openlineage.verify \
OPENLINEAGE__TRANSPORT__CONFIG='{"bootstrap.servers": "...", "security.protocol": "SASL_SSL", "sasl.mechanism": "SCRAM-SHA-512", "sasl.username": "...", "sasl.password": "..."}' \
  python ingest_core_banking.py
```

With `OPENLINEAGE__TRANSPORT__TYPE=console`, it prints the events instead. For Airflow, dbt and
Spark, point a non-production deployment at `openlineage.verify` the same way ([step 4](4-producers.md)),
run a job, and look for its `Run` nodes:

<!-- test: may be empty -->
```cypher
MATCH (r:Run)
RETURN r.jobNamespace AS namespace, r.jobName AS job, r.state AS state, r.last_event_at AS lastEvent
ORDER BY lastEvent DESC
LIMIT 20
```

## 5.6 Run the test suite

[`tests/`](../tests/) checks the sink Cypher exactly as the connector runs it: every event type,
replays, events out of order, malformed input, job versions, the Redshift naming rule. It also
validates the sample events against the OpenLineage spec, and runs every query in these docs. Run
it against `lineagetest`, as `lineage_test_runner`:

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r tests/requirements.txt
export NEO4J_URI=neo4j+s://neo4j.internal:7687 NEO4J_DATABASE=lineagetest
export NEO4J_USER=lineage_test_runner NEO4J_PASSWORD='<password>'
cd tests && python -m pytest
# 86 passed
```

| File | Checks |
|---|---|
| `test_sample_events.py` | every sample event is valid OpenLineage 2-0-2, and its facets match their schemas (no Neo4j needed) |
| `test_sink.py` | the sink Cypher, wrapped as the connector wraps it: the documented graph, batching, replays, run states, parent links, job versions, column lineage types, namespace rules, table versions, malformed input |
| `test_docs_queries.py` | every Cypher block in `docs/*.md` runs and returns rows. GDS blocks are skipped when GDS is not installed |

Each test writes under a random `selftest…` namespace and deletes only what it created. The
cleanup scans the whole database, so keep the tests off the production database.

Run the suite again whenever you change `openlineage-sink.cypher`, upgrade Neo4j or the connector,
or upgrade the OpenLineage integrations (publish a few of their new events to `openlineage.verify`
first).

## 5.7 Clean up

```bash
curl -s -X DELETE $CONNECT_URL/connectors/neo4j-openlineage-verify
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVERS" --command-config "$COMMAND_CONFIG" --delete --topic openlineage.verify
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVERS" --command-config "$COMMAND_CONFIG" --delete --topic openlineage.verify.dlq
```

Keep `lineagetest` for testing future changes, or drop it as an admin:
`DROP DATABASE lineagetest` against `system`.

## 5.8 Switch the producers on

Point each producer at `openlineage.events` ([step 4](4-producers.md)). Watch the production
connector's lag and DLQ for the first runs ([operations](7-operations.md#monitoring)), and look for
tables that should connect but do not: two spellings of one data source need a
[namespace alias](2-neo4j.md#23-namespace-aliases-optional).

Next: [step 6, query tools](6-query-tools.md).

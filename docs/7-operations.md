# Step 7: Operate the pipeline

How to run the pipeline once it is set up: scaling, errors, monitoring, replays, retention,
backups, upgrades.

```mermaid
flowchart LR
    P[Airflow, dbt-ol,<br/>Spark, Python jobs] -->|OpenLineage events| T[(openlineage.events)]
    T --> C[Kafka Connect<br/>Neo4j sink connector]
    C --> N[(Neo4j Enterprise<br/>database lineage)]
    C -.->|records it cannot convert| D[(openlineage.events.dlq)]
    N --> S[Enterprise Studio<br/>Query workbench]
```

## Throughput and scaling

One connector task with `neo4j.batch-size=200` loaded about **490 events per second** in testing
(a laptop, Neo4j 2026.10). Each test event carried two inputs, one output, a schema and eight
column-lineage edges. Lineage volumes are usually far below that: 100,000 events a day averages
about one event per second. To measure on your own infrastructure, publish copies of real events
to a test topic with `scripts/publish_events.py`.

If you need more:
1. Increase `TASKS_MAX` (and re-run `register_connector.py`), up to the topic's partition count.
   Events are keyed by job, so each job's events stay in one partition and are handled by one task,
   in order. The sink tolerates events out of order anyway.
2. Tasks that write the same `Table` and `Column` nodes at the same moment wait on each other's
   locks, and can deadlock. Deadlocks are transient errors and are retried, but watch the Connect
   log for them when you raise `tasks.max`.
3. Add partitions only before a replay or at a quiet time, because it changes which partition a
   job's key maps to.

## Errors and the dead-letter queue

| Problem | What happens | What to do |
|---|---|---|
| Record is not valid JSON | Converter error. The record goes to `openlineage.events.dlq` with the error in its headers, and the connector carries on | Inspect the DLQ (below), fix the producer |
| Valid JSON that is not an OpenLineage event | The sink query skips it | Nothing |
| Neo4j unavailable, or a transient error (leader switch, deadlock) | Retried. If it persists, the **task fails** and stops consuming | Restart the task once Neo4j is back: nothing is lost, the task resumes from its last committed offset |
| Any other Cypher or Neo4j error (for example a revoked privilege) | The task fails and stops consuming. Records do **not** go to the DLQ | Read the trace in `GET /connectors/<name>/status`, fix the cause, then `POST /connectors/<name>/restart?includeTasks=true&onlyFailed=true` |

The sink query is written so that event content cannot cause a Cypher error. Every facet is
optional, and timestamps and types are checked before use (`tests/test_sink.py` sends malformed
events). A failed task therefore almost always means an infrastructure or permissions problem.

To read the DLQ with the error headers:

```bash
kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP_SERVERS" --consumer.config "$COMMAND_CONFIG" \
  --topic openlineage.events.dlq --from-beginning --property print.headers=true --max-messages 10
```

The `__connect.errors.exception.message` header says why the record was rejected.

## Monitoring

Alert on:
* **connector or task state** other than `RUNNING`: `GET /connectors/neo4j-openlineage-sink/status`,
  or the Connect JMX metrics
* **consumer lag** of the group `connect-neo4j-openlineage-sink` on `openlineage.events`, which is
  how far Neo4j is behind. The worker commits offsets every 10 seconds.
  ```bash
  kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVERS" --command-config "$COMMAND_CONFIG" \
    --describe --group connect-neo4j-openlineage-sink
  ```
* **messages arriving on the DLQ topic**
* **lineage freshness**: no new `Run` from a producer for longer than its schedule. This query
  shows when each producer's job namespace last sent an event:

```cypher
MATCH (r:Run)
RETURN r.jobNamespace AS producer, max(r.last_event_at) AS lastEvent, count(*) AS runs
ORDER BY lastEvent
```

## Replays and changes to the sink

The graph can always be rebuilt from the topic, because the sink is idempotent. Rebuild after:
* changing `openlineage-sink.cypher` in a way that affects existing data
* adding namespace aliases that should apply to past events
* restoring from a bad state

[`scripts/replay.sh`](../scripts/replay.sh) does it. It needs `curl`, `cypher-shell`, and a Neo4j
user that can delete in the `lineage` database (an admin):

```bash
CONNECT_URL=https://connect.internal:8083 NEO4J_URI=neo4j+s://neo4j.internal:7687 \
NEO4J_DATABASE=lineage NEO4J_USER=<admin> NEO4J_PASSWORD=<password> ./scripts/replay.sh
```

It asks you to type the database name, then:
1. stops the connector (`PUT /connectors/<name>/stop`)
2. deletes the lineage graph, keeping `NamespaceAlias` nodes and the schema
3. resets the connector's offsets (`DELETE /connectors/<name>/offsets`, Kafka Connect 3.6+)
4. resumes it (`PUT /connectors/<name>/resume`): the connector re-reads the whole topic

On Connect services without the offsets API (Amazon MSK Connect, older Connect versions), delete
the graph as in step 2 and re-create the connector under a new name. A new name means a new
consumer group, which starts from the beginning of the topic.

A replay can only use the events the topic still holds. To keep more history than the topic's
retention, archive the topic (for example with an S3 sink connector). Then replay the archive into
the topic with `scripts/publish_events.py`, or use tiered storage.

**To deploy a change to the sink query:**
1. Edit `kafka-connect/openlineage-sink.cypher`, and add a case to `tests/test_sink.py`.
2. Run the test suite against `lineagetest` ([step 5.6](5-verify.md#56-run-the-test-suite)).
3. Run `register_connector.py`. It PUTs the new config, and Connect restarts the task with it.
4. Run `scripts/replay.sh` if existing data must be reprocessed.

## Retention

Schedule [`neo4j/maintenance.cypher`](../neo4j/maintenance.cypher) daily, for example as an
Airflow task or a Kubernetes CronJob, as a user that can delete in `lineage`. It prunes the run
layer only:
* runs older than 90 days, except each job's latest run
* runs beyond the newest 500 per job
* table versions that no remaining run read or wrote

Lineage nodes and edges are never deleted. Tune the numbers to your audit requirements: the run
layer is what answers "which data did this report use on that date?".

## Backups

The `lineage` database is backed up like any other Neo4j database (`neo4j-admin database backup`,
or your managed backup). Within the topic's retention, a replay rebuilds it from Kafka as well.

## Upgrades

| Component | Before upgrading |
|---|---|
| Neo4j | Run the test suite against `lineagetest` on the new version. The connector wraps the sink in `CYPHER 25` on Neo4j 2025.x and later, and in Cypher 5 on 5.26 LTS. Both produce identical graphs |
| Neo4j Connector for Kafka | Install the new plugin on every worker, restart them, and check the status and the lag |
| OpenLineage integrations | New versions can add or change facets. Publish a few events from the new version to `openlineage.verify` ([step 5](5-verify.md)) and compare the graph |
| This repository | Re-run `neo4j/schema.cypher` (new indexes are added with `IF NOT EXISTS`), then `register_connector.py` |

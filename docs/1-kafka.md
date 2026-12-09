# Step 1: Kafka topics, access and security

Every producer (Airflow, dbt, Spark, Python jobs) writes OpenLineage events to one Kafka topic.
The Neo4j sink connector reads that topic. This page sets up the topics, the ACLs and the client
settings. It works the same on Amazon MSK, Confluent or a self-managed cluster.

| Topic | Written by | Read by | Purpose |
|---|---|---|---|
| `openlineage.events` | every producer | the Neo4j sink connector | all OpenLineage events (RunEvent, JobEvent, DatasetEvent) |
| `openlineage.events.dlq` | Kafka Connect | your operators | records the connector could not convert (not valid JSON) |
| `_connect-openlineage-configs`, `-offsets`, `-status` | Kafka Connect | Kafka Connect | the Connect cluster's own state. They are only needed if you run a dedicated Connect cluster ([step 3](3-kafka-connect.md)) |

The names are defaults. If you change them, pass the new names to `create-topics.sh`,
`register_connector.py` and the producers.

## Create the topics

[`kafka-connect/create-topics.sh`](../kafka-connect/create-topics.sh) creates both topics. It is
safe to re-run.

```bash
export BOOTSTRAP_SERVERS=b-1.kafka.internal:9096,b-2.kafka.internal:9096
export COMMAND_CONFIG=./admin-client.properties      # TLS/SASL settings of an admin principal
export KAFKA_TOPICS=/opt/kafka/bin/kafka-topics.sh   # if kafka-topics.sh is not on PATH
./kafka-connect/create-topics.sh
```

| Setting | Default | Why |
|---|---|---|
| partitions | 6 | Producers key events by job, so one partition keeps a job's events in order. More partitions only help if you run more connector tasks ([operations](7-operations.md#throughput-and-scaling)) |
| replication factor / `min.insync.replicas` | 3 / 2 | the usual durability settings. Producers send with `acks=all` |
| `max.message.bytes` | 5 MB | Events with full SQL, schemas and column lineage can be larger than Kafka's 1 MB default. Keep the same limit in the producers and the Connect consumer |
| `retention.ms` | 90 days | How far back you can rebuild the graph by replaying the topic ([operations](7-operations.md#replays-and-changes-to-the-sink)). Use `-1` (keep forever) or archive the topic if you need more |
| DLQ retention | 30 days | Long enough to investigate bad records |

Every value can be overridden with the environment variable of the same name (`PARTITIONS`,
`REPLICATION_FACTOR`, `RETENTION_MS`, `OPENLINEAGE_TOPIC`...).

Events are small (1 to 12 KB in the [example pipeline](../sample-events/), larger for models with
long SQL) and lineage volume is low: even 100,000 events a day is about one event per second.

## Access control

Give each party its own principal. The names below are examples.

| Principal | Needs |
|---|---|
| producers (`User:openlineage-producer`, or one per tool) | `Write` and `Describe` on `openlineage.events` |
| the Kafka Connect workers (`User:kafka-connect-lineage`) | `Read` and `Describe` on `openlineage.events`; `Read` on the consumer group `connect-neo4j-openlineage-sink` (`connect-` + the connector name); `Write` and `Describe` on `openlineage.events.dlq`; and, for a dedicated Connect cluster, all operations on its internal topics and its group (`openlineage-connect`) |
| operators | `Read` on `openlineage.events.dlq` and on the consumer groups (to check lag) |

With Kafka ACLs:

```bash
ACL="kafka-acls.sh --bootstrap-server $BOOTSTRAP_SERVERS --command-config $COMMAND_CONFIG --add"

# Producers
$ACL --allow-principal User:openlineage-producer --operation Write --operation Describe --topic openlineage.events

# Kafka Connect: the sink connector
$ACL --allow-principal User:kafka-connect-lineage --operation Read --operation Describe --topic openlineage.events
$ACL --allow-principal User:kafka-connect-lineage --operation Read --group connect-neo4j-openlineage-sink
$ACL --allow-principal User:kafka-connect-lineage --operation Write --operation Describe --topic openlineage.events.dlq

# Kafka Connect: the worker's own topics and group (dedicated Connect cluster only)
$ACL --allow-principal User:kafka-connect-lineage --operation All --resource-pattern-type prefixed --topic _connect-openlineage-
$ACL --allow-principal User:kafka-connect-lineage --operation All --group openlineage-connect
```

On Amazon MSK with IAM authentication, grant the same operations in IAM policies instead:
`kafka-cluster:WriteData` / `ReadData` / `DescribeTopic` on the topics and `AlterGroup` /
`DescribeGroup` on the groups.

## Client security settings

Every producer passes its Kafka settings straight to its Kafka client, so use the settings your
cluster already requires. With SASL/SCRAM over TLS, for example:

| Client | Settings |
|---|---|
| Airflow, dbt-ol, Python jobs (librdkafka) | `security.protocol=SASL_SSL`, `sasl.mechanism=SCRAM-SHA-512`, `sasl.username`, `sasl.password` |
| Spark listener, Kafka Connect (Java client) | `security.protocol=SASL_SSL`, `sasl.mechanism=SCRAM-SHA-512`, `sasl.jaas.config=...ScramLoginModule required username="..." password="...";` |

Where each tool takes these settings is in [step 4](4-producers.md), and for Kafka Connect in
[step 3](3-kafka-connect.md). Keep passwords in your secret store and inject them at run time.
None of the files in this repository should contain them.

## Check

```bash
kafka-topics.sh --bootstrap-server $BOOTSTRAP_SERVERS --command-config $COMMAND_CONFIG \
  --describe --topic openlineage.events
```

Expect the partition count, replication factor, `max.message.bytes=5242880` and the retention you
chose.

Next: [step 2, Neo4j](2-neo4j.md).

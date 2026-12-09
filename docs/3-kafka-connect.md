# Step 3: Kafka Connect and the Neo4j sink connector

The [Neo4j Connector for Kafka](https://neo4j.com/docs/kafka/current/) runs in Kafka Connect. It
reads `openlineage.events` and, for every event, runs one Cypher statement:
[`kafka-connect/openlineage-sink.cypher`](../kafka-connect/openlineage-sink.cypher). That statement
is the core of this repository. It handles every OpenLineage event type and builds the graph
described in [data-model.md](data-model.md). No custom code runs in Kafka Connect.

Tested with connector 6.1.0 on Apache Kafka Connect 4.3.2. The connector supports Kafka Connect
3.x and later.

## 3.1 Install the connector plugin

Pick the line that matches how you run Kafka Connect:

| Platform | How |
|---|---|
| Self-managed Connect cluster | Download `neo4j-kafka-connect-neo4j-6.1.0.zip` from the [GitHub releases](https://github.com/neo4j/neo4j-kafka-connector/releases), check it against the `.sha256` file next to it, unzip it into a directory on every worker's `plugin.path`, and restart the workers |
| Connect in containers | [`kafka-connect/Dockerfile`](../kafka-connect/Dockerfile) builds an Apache Kafka 4.3.2 image with the connector on `plugin.path` and the checksum verified. Adapt the base image to your standard |
| Strimzi (Kubernetes) | Add the release zip to `KafkaConnect.spec.build.plugins` (artifact type `zip`), and declare the connector as a `KafkaConnector` resource whose `spec.config` is the output of `register_connector.py --print` |
| Amazon MSK Connect | Upload the release zip to S3 and create a custom plugin from it. Create a worker configuration with the converter settings below, then the connector, with the config from `register_connector.py --print` |
| Confluent Platform | `confluent-hub install neo4j/kafka-connect-neo4j:6.1.0`, or the zip as above |

Check that the workers see it:

```bash
curl -s $CONNECT_URL/connector-plugins | grep -i neo4j
# "class":"org.neo4j.connectors.kafka.sink.Neo4jConnector","type":"sink","version":"6.1.0"
```

## 3.2 Worker settings

[`kafka-connect/connect-distributed.properties`](../kafka-connect/connect-distributed.properties)
is a complete worker configuration for a dedicated Connect cluster. If you add the connector to an
existing cluster, compare yours with its "Needed by the sink" section:

```properties
# OpenLineage producers send a string key and JSON without an embedded Connect schema
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
value.converter.schemas.enable=false

# Let connector configs refer to secrets instead of containing them
config.providers=env,file
config.providers.env.class=org.apache.kafka.common.config.provider.EnvVarConfigProvider
config.providers.file.class=org.apache.kafka.common.config.provider.FileConfigProvider

# Events up to 5 MB (the topic's max.message.bytes)
consumer.max.partition.fetch.bytes=5242880
consumer.fetch.max.bytes=52428800
producer.max.request.size=5242880

# Commit offsets every 10 s, so consumer lag tracks how far Neo4j is behind
offset.flush.interval.ms=10000
```

**Kafka security.** The worker, its consumers (the sink) and its producers (the DLQ) each need the
TLS/SASL settings. That is why the reference file repeats them with the `consumer.` and
`producer.` prefixes. The converters are also set in the connector config, so a cluster with other
defaults still works.

**Neo4j over TLS.** Use a `neo4j+s://` URI. If your Neo4j certificate comes from an internal CA,
add that CA to the Java truststore of the Connect workers.

## 3.3 The Neo4j password

The connector authenticates as `kafka_connect_lineage` ([step 2](2-neo4j.md#21-database-roles-and-the-connector-user)).
Its config refers to the credentials through a config provider, which resolves the reference on
the worker. The password never appears in the connector config, in the Connect REST API or in its
config topic. Pick one:

| Provider | Connector config value | Worker setup |
|---|---|---|
| environment (default) | `${env:NEO4J_PASSWORD}` | set `NEO4J_USER` and `NEO4J_PASSWORD` in every worker's environment, for example from a Kubernetes Secret |
| file | `${file:/opt/connect/secrets/neo4j.properties:password}` | mount a properties file with `username=` and `password=` lines on every worker |
| secrets manager | for example the AWS Secrets Manager or Vault config provider | install and configure the provider on the workers. Use its reference syntax |

## 3.4 Register the connector

[`kafka-connect/register_connector.py`](../kafka-connect/register_connector.py) reads the sink
Cypher, embeds it in the connector config, and `PUT`s that config to the Connect REST API. It needs
only the Python standard library.

```bash
export CONNECT_URL=https://connect.internal:8083
export NEO4J_URI=neo4j+s://neo4j.internal:7687     # Neo4j as the Connect workers reach it
python kafka-connect/register_connector.py
# Connector 'neo4j-openlineage-sink' created for topic 'openlineage.events'
# Connector 'neo4j-openlineage-sink' is RUNNING with 1 task(s)
```

| Variable | Default | |
|---|---|---|
| `CONNECT_URL` | `http://localhost:8083` | the Connect REST API |
| `CONNECT_BASIC_AUTH` | | `user:password`, if the REST API needs basic authentication |
| `CONNECTOR_NAME` | `neo4j-openlineage-sink` | also names the consumer group: `connect-<name>` |
| `OPENLINEAGE_TOPIC` / `OPENLINEAGE_DLQ_TOPIC` | `openlineage.events` / `openlineage.events.dlq` | |
| `NEO4J_URI` | (required) | |
| `NEO4J_DATABASE` | `lineage` | |
| `NEO4J_USERNAME_CONFIG` / `NEO4J_PASSWORD_CONFIG` | `${env:NEO4J_USER}` / `${env:NEO4J_PASSWORD}` | config-provider references ([3.3](#33-the-neo4j-password)) |
| `TASKS_MAX` | 1 | see [operations](7-operations.md#throughput-and-scaling) |
| `BATCH_SIZE` | 200 | events per Neo4j transaction |
| `DLQ_REPLICATION_FACTOR` | 3 | |

The script is idempotent. Run it again after changing the Cypher or a setting: Connect restarts the
task with the new config.

**Connect services without a REST API you can reach** (MSK Connect, Strimzi `KafkaConnector`,
GitOps): `--print` writes the config as JSON instead of sending it.

```bash
NEO4J_URI=neo4j+s://neo4j.internal:7687 python kafka-connect/register_connector.py --print > connector.json
```

The settings it produces, without the embedded Cypher:

```json
{
  "connector.class": "org.neo4j.connectors.kafka.sink.Neo4jConnector",
  "topics": "openlineage.events",
  "tasks.max": "1",
  "neo4j.uri": "neo4j+s://neo4j.internal:7687",
  "neo4j.database": "lineage",
  "neo4j.authentication.type": "BASIC",
  "neo4j.authentication.basic.username": "${env:NEO4J_USER}",
  "neo4j.authentication.basic.password": "${env:NEO4J_PASSWORD}",
  "neo4j.cypher.topic.openlineage.events": "<the contents of openlineage-sink.cypher>",
  "neo4j.cypher.bind-value-as-event": "false",
  "neo4j.batch-size": "200",
  "key.converter": "org.apache.kafka.connect.storage.StringConverter",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false",
  "errors.tolerance": "all",
  "errors.deadletterqueue.topic.name": "openlineage.events.dlq",
  "errors.deadletterqueue.topic.replication.factor": "3",
  "errors.deadletterqueue.context.headers.enable": "true",
  "errors.log.enable": "true",
  "errors.log.include.messages": "false",
  "errors.retry.timeout": "300000",
  "errors.retry.delay.max.ms": "30000"
}
```

What the error settings mean: a record that is not valid JSON goes to the DLQ and the connector
carries on. Transient Neo4j errors (a cluster leader switch, a deadlock) are retried. Any other
Neo4j error stops the task, so no event is skipped silently
([operations](7-operations.md#errors-and-the-dead-letter-queue)).
`errors.log.include.messages=false` keeps event content (SQL, schemas) out of the Connect logs.

## Check

```bash
curl -s $CONNECT_URL/connectors/neo4j-openlineage-sink/status
# {"name":"neo4j-openlineage-sink","connector":{"state":"RUNNING",...},"tasks":[{"id":0,"state":"RUNNING",...}]}
```

A task in `FAILED` state has the reason in its `trace`. It is usually Neo4j being unreachable or
wrong credentials. Fix the cause, then restart the task:

```bash
curl -s -X POST "$CONNECT_URL/connectors/neo4j-openlineage-sink/restart?includeTasks=true&onlyFailed=true"
```

The pipeline is now ready. [Step 5](5-verify.md) sends test events through it before the real
producers are switched on.

Next: [step 4, the producers](4-producers.md).

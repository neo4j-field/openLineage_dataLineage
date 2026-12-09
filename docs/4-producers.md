# Step 4: Configure the producers

How to make each tool send OpenLineage events to `openlineage.events`, and what each integration
reports. Lineage needs no changes to the jobs themselves, except for plain Python jobs, which are
instrumented with a small helper.

Tested with OpenLineage 1.55.0, Airflow 3.4.0 (OpenLineage provider 2.21.0), dbt-core 1.12 and
Spark 3.5. In those tests Postgres stood in for Redshift for dbt and the Airflow SQL task: dbt-ol
and the provider report the same structure for both. The Redshift naming rule below is covered by
the [sample events](../sample-events/) and `tests/test_sink.py`.

* [Rules for every producer](#rules-for-every-producer)
* [Airflow](#airflow)
* [dbt](#dbt), and [Redshift naming](#redshift)
* [Spark](#spark), and [streaming into ClickHouse](#streaming-into-clickhouse)
* [Python jobs](#python-jobs)
* [Redshift and ClickHouse: what changes](#redshift-and-clickhouse-what-changes)

What the integrations do not report (JOIN and filter columns, transformation types) is
summarized under [Limitations](../README.md#limitations) in the README.

---

## Rules for every producer

**One topic, Kafka transport.** Every integration writes to `openlineage.events` with its built-in
Kafka transport. The settings differ only in syntax:

| Producer | Where the transport is configured |
|---|---|
| Airflow | `AIRFLOW__OPENLINEAGE__TRANSPORT` (JSON), or `[openlineage] transport` in `airflow.cfg` |
| dbt-ol, Python jobs | `OPENLINEAGE__TRANSPORT__TYPE` / `__TOPIC` / `__CONFIG` environment variables, or `openlineage.yml` |
| Spark | `spark.openlineage.transport.*` in `spark-defaults.conf` or `--conf` |

The Python-based producers need `openlineage-python[kafka]`, which brings in `confluent-kafka`
(librdkafka). The Spark listener needs `kafka-clients` on the classpath; `spark-sql-kafka` brings it
in.

**Credentials.** Each transport passes its `config` / `properties` straight to the Kafka client, so
use the TLS/SASL settings your cluster requires ([step 1](1-kafka.md#client-security-settings)).
Inject them from your secret store at run time. The files in this repository show placeholders
only.

**Message keys keep a job's events in order.** The Kafka transports key each RunEvent by its root
or parent job. All events of a DAG run, including those of its dbt and Spark children, therefore
land on one partition, in order. The sink copes with events out of order anyway
([data-model.md](data-model.md#rules-the-sink-follows)).

**Message size.** Allow 5 MB end to end: the topic's `max.message.bytes`, the producers'
`message.max.bytes` (librdkafka) or `max.request.size` (Java), and the Connect consumer's fetch
sizes. Events that carry full SQL, schemas and column lineage can pass Kafka's 1 MB default.

**Job namespaces.** Give each tool or team its own job namespace. This reference uses
`bank-airflow`, `bank-dbt`, `bank-spark`, `bank-python` and `bank-bi`. Jobs are identified by
namespace + name, so separate namespaces keep names from colliding, and "show me the Spark jobs"
becomes a single filter.

**Dataset names come from the integrations.** Airflow, dbt and Spark derive dataset namespaces and
names from their connections, following the
[OpenLineage naming spec](https://openlineage.io/docs/spec/naming). Hand-written events must follow
the same spec, or their tables will not join up with everyone else's.
[`lineage.py`](../producers/python/lineage.py) has helpers for this. When two tools spell the same
source differently, add a [namespace alias](2-neo4j.md#23-namespace-aliases-optional).

**Pass the parent run down.** When Airflow launches a dbt, Spark or Python job, hand it the
Airflow task's run (`namespace/name/runId`). The child's runs then get a `parent` facet, and a
`PARENT` edge in Neo4j. The sections below show how for each tool.

---

## Airflow

Airflow 2.7+ and 3.x have the OpenLineage provider (`apache-airflow-providers-openlineage`).
Turning it on is configuration only. Set these in the environment of the Airflow components that
run tasks and schedule DAGs (scheduler, workers, triggerer):

```bash
AIRFLOW__OPENLINEAGE__NAMESPACE=bank-airflow
AIRFLOW__OPENLINEAGE__TRANSPORT='{"type": "kafka", "topic": "openlineage.events",
  "config": {"bootstrap.servers": "b-1.kafka.internal:9096,b-2.kafka.internal:9096",
             "security.protocol": "SASL_SSL", "sasl.mechanism": "SCRAM-SHA-512",
             "sasl.username": "openlineage-producer", "sasl.password": "<from your secret store>",
             "acks": "all", "message.max.bytes": "5242880", "compression.type": "zstd"},
  "flush": true}'
```

Install the Kafka extra in the Airflow image: `pip install "openlineage-python[kafka]"`.

**What you get:**
* a run for every DAG run (`jobType` DAG) and every task (`jobType` TASK), the task a child of the
  DAG run
* inputs, outputs and column lineage for operators the provider understands. SQL operators
  (`SQLExecuteQueryOperator`, and the Redshift and Postgres operators) have their SQL parsed. In
  [`bank_daily_pipeline.py`](../producers/airflow/bank_daily_pipeline.py), `build_customer_segments`
  reports `dw.raw.customers` and `dw.raw.accounts` → `dw.raw.customer_segments` with column lineage.
  The DAG itself holds no lineage code.
* nothing for `BashOperator`, `PythonOperator` and other generic operators. Either the job they
  launch emits its own events (below), or you declare `inlets` / `outlets` on the task.

**Passing the parent to child jobs.** The provider's macros render the current task's run as
`namespace/name/runId`:

```python
env = {
    "OPENLINEAGE_PARENT_ID": "{{ macros.OpenLineageProviderPlugin.lineage_parent_id(task_instance) }}",
    "OPENLINEAGE_ROOT_PARENT_ID": "{{ macros.OpenLineageProviderPlugin.lineage_root_parent_id(task_instance) }}",
}
```

dbt-ol reads these variables directly, and so does the Python helper in this repository. For
Spark, set `AIRFLOW__OPENLINEAGE__SPARK_INJECT_PARENT_JOB_INFO=true` (and optionally
`AIRFLOW__OPENLINEAGE__SPARK_INJECT_TRANSPORT_INFO=true`). Operators that support it then add the
`spark.openlineage.parent*` settings to the job they submit. In provider 2.21.0 these are the Amazon
EMR and Glue operators and the Google Dataproc operators. If you launch Spark another way, pass the
settings yourself (see [Spark](#spark)).

**Run job code outside Airflow's Python environment (Airflow 3).** A task that runs a script using
openlineage-python's Kafka transport with Airflow's own interpreter fails. The transport imports
`airflow` when it is installed, and inside an Airflow 3 task that import cannot reach the metadata
database. Run such jobs from a separate virtualenv, as the reference DAG does (`JOBS_VENV`), or in
their own image (KubernetesPodOperator, DockerOperator, EcsRunTaskOperator).

```bash
python -m venv /opt/jobs-venv
/opt/jobs-venv/bin/pip install -r producers/python/requirements.txt openlineage-dbt==1.55.0 dbt-redshift
```

**Useful settings:**
* `AIRFLOW__OPENLINEAGE__DISABLED_FOR_OPERATORS`: operator classes to skip
* `AIRFLOW__OPENLINEAGE__SELECTIVE_ENABLE=true`: emit only for DAGs and tasks you enable in code
* `AIRFLOW__OPENLINEAGE__DISABLED=true`: the kill switch

**Observed in testing:** SQL column lineage has no transformation types, and no JOIN or filter
columns ([limitations](../README.md#1-limitation-of-kafka-connect-it-cannot-parse-sql)).
`nominalTime` is only sent for scheduled DAG runs, not for manually triggered ones.

---

## dbt

Replace `dbt` with `dbt-ol` (package `openlineage-dbt`). It handles `run`, `build`, `test`, `seed`
and `snapshot`. It runs dbt, reads `manifest.json` and `run_results.json` afterwards, and sends a
START plus a COMPLETE or FAIL for every model and test that ran, and a run for the dbt invocation
itself.

```bash
pip install openlineage-dbt==1.55.0 "openlineage-python[kafka]==1.55.0" dbt-redshift
export OPENLINEAGE_NAMESPACE=bank-dbt              # job namespace (default: "dbt")
# transport: OPENLINEAGE__TRANSPORT__* variables, or openlineage.yml in the project directory
dbt-ol build --target prod
```

[`producers/dbt/openlineage.yml`](../producers/dbt/openlineage.yml) shows both ways of setting the
transport, and [`profiles.yml`](../producers/dbt/profiles.yml) a Redshift target. Under Airflow,
pass `OPENLINEAGE_PARENT_ID` / `OPENLINEAGE_ROOT_PARENT_ID` as shown above.

**What you get:**
* one job per node, named `<database>.<schema>.<project>.<model>.build.run` for models and
  `....build.test` for tests (with `dbt build`). `Job.jobType` is `MODEL` or `TEST`.
* the compiled SQL (`sql` facet), so every change to a model's SQL creates a new `JobVersion`
* inputs and outputs with schemas, and column lineage parsed from the compiled SQL
* test results, as a `dataQualityAssertions` facet on the tables a test reads. The sink stores them
  on `READ` (`assertionsPassed`, `assertionsFailed`).
* row counts on `WROTE` for tables, not for views
* events sent when the dbt command finishes, with the real node times as `eventTime`

### Redshift

dbt-ol names Redshift datasets after the `host` in `profiles.yml`, exactly as written. Usually
that is the cluster endpoint:

```
redshift://bank-dw.c1a2b3c4d5e6.ap-southeast-1.redshift.amazonaws.com:5439   dw.marts.mart_customer_360
```

The OpenLineage spec, the Airflow provider and Spark use the cluster identifier and region instead:

```
redshift://bank-dw.ap-southeast-1:5439                                       dw.marts.mart_customer_360
```

Left unchanged, these would be two different tables, and the dbt lineage would not connect to the
Airflow tasks and Spark jobs around it. The sink rewrites the endpoint form to the spec form
automatically (section 1 of
[`openlineage-sink.cypher`](../kafka-connect/openlineage-sink.cypher)). If `profiles.yml` uses a
private DNS name or a CNAME, add a [namespace alias](2-neo4j.md#23-namespace-aliases-optional).
Redshift folds unquoted names to lower case, so the sink lower-cases Redshift table and column
names too.

**Observed in testing:**
* Column lineage has no transformation types. `md5(national_id) as national_id_hash` is reported
  as a plain `DIRECT` edge, so `masking` is `false`, and there are no JOIN or filter columns
  ([limitations](../README.md#limitations)).
* The invocation job follows the parent's namespace. With a parent set, dbt-ol puts its invocation
  job (`dbt-run-<project>`) in the **parent's** namespace (`bank-airflow`), not
  `OPENLINEAGE_NAMESPACE`. The model jobs stay in `bank-dbt`.
* dbt Cloud: `dbt-ol` wraps dbt Core. For dbt Cloud jobs, the Airflow dbt Cloud provider emits
  OpenLineage events for the runs it triggers.

---

## Spark

Add the OpenLineage listener to every Spark application, through
[`spark-defaults.conf`](../producers/spark/spark-defaults.conf) or wherever your platform takes
Spark configuration (`spark-submit --conf`, an EMR configuration classification, Glue job
parameters). The jobs then need no lineage code:

```properties
spark.jars.packages                                        io.openlineage:openlineage-spark_2.12:1.55.0
spark.extraListeners                                       io.openlineage.spark.agent.OpenLineageSparkListener
spark.openlineage.namespace                                bank-spark
spark.openlineage.transport.type                           kafka
spark.openlineage.transport.topicName                      openlineage.events
spark.openlineage.transport.properties.bootstrap.servers   b-1.kafka.internal:9096,b-2.kafka.internal:9096
spark.openlineage.transport.properties.security.protocol   SASL_SSL
spark.openlineage.transport.properties.sasl.mechanism      SCRAM-SHA-512
spark.openlineage.transport.properties.sasl.jaas.config    org.apache.kafka.common.security.scram.ScramLoginModule required username="..." password="...";
spark.openlineage.transport.properties.max.request.size    5242880
spark.openlineage.transport.properties.key.serializer      org.apache.kafka.common.serialization.StringSerializer
spark.openlineage.transport.properties.value.serializer    org.apache.kafka.common.serialization.StringSerializer
spark.openlineage.columnLineage.datasetLineageEnabled      true
```

Pick the `_2.12` or `_2.13` jar to match your Spark build. If clusters cannot reach Maven, bake the
jar into the image and use `spark.jars` instead.

**Parent run from Airflow**, when it is not injected for you:

```bash
spark-submit \
  --conf spark.openlineage.parentJobNamespace=bank-airflow \
  --conf spark.openlineage.parentJobName=bank_daily_pipeline.card_txn_daily_batch \
  --conf spark.openlineage.parentRunId=<task run id> \
  --conf spark.openlineage.rootParentJobNamespace=bank-airflow \
  --conf spark.openlineage.rootParentJobName=bank_daily_pipeline \
  --conf spark.openlineage.rootParentRunId=<DAG run id> \
  job.py
```

Build the values from the same macros: `lineage_parent_id` returns `namespace/name/runId`, so split
it on `/`.

**What you get:**
* an application run (`jobType` APPLICATION) and, under it, one run per Spark action
  (`jobType` SQL_JOB), named `<appName>.<action>.<output>`
* inputs and outputs for JDBC (Redshift, ClickHouse...), Kafka, S3 files, Hive, Iceberg, Delta and
  more, with schemas and column lineage
* with `datasetLineageEnabled`, the columns used in joins, filters and GROUP BYs as
  `INFLUENCES` edges. Their subtypes are not reliable ([limitations](../README.md#2-column-transformations-are-not-classified)).

### Streaming into ClickHouse

[`card_txn_streaming.py`](../producers/spark/card_txn_streaming.py) is an example: it reads a Kafka
topic and writes each micro-batch to ClickHouse with `foreachBatch` and JDBC. That is the usual
pattern, because Spark has no built-in ClickHouse streaming sink. Three things to know:

1. **The lineage splits in two.** The listener reports the streaming query as one job with the
   Kafka topic as input and no output. It reports each micro-batch's JDBC write as another job,
   with ClickHouse as output and no input. Nothing connects the topic to the table. The example
   fixes this by declaring its end-to-end lineage once at start-up, as a JobEvent with column
   lineage (`declare_pipeline_lineage()`), so the graph gets
   `kafka://bank-kafka:9092 core.card-transactions → clickhouse://bank-clickhouse:8123 analytics.card_transactions_rt`.
   Do the same in every `foreachBatch` job, or write through a sink Spark reports end to end
   (Kafka, files, Delta, Iceberg).
2. **One run per micro-batch.** Every micro-batch that writes data is a run with its own events. A
   stream with a 15-second trigger produces thousands of runs a day. The lineage edges are merged
   and do not grow, but `Run` and `TableVersion` nodes do. Schedule
   [`neo4j/maintenance.cypher`](../neo4j/maintenance.cypher) ([operations](7-operations.md#retention)).
3. **Naming.** ClickHouse datasets are `clickhouse://<host>:<port>` + `<database>.<table>`, with the
   port taken from the JDBC URL (8123 for HTTP). A client on the native protocol reports 9000. Map
   one to the other with a namespace alias.

---

## Python jobs

Instrument plain Python jobs with the `openlineage-python` client.
[`producers/python/lineage.py`](../producers/python/lineage.py) wraps it in a context manager that
sends START, then COMPLETE or FAIL (with the error and stack trace):

```python
from lineage import LineageRun, column_lineage_facet, redshift, s3, schema_facet

source = s3("bank-landing-zone", "core_banking/customers.csv")  # ("s3://bank-landing-zone", "core_banking/customers.csv")
target = redshift("raw", "customers")                           # ("redshift://bank-dw.ap-southeast-1:5439", "dw.raw.customers")

with LineageRun(
    "core_banking.ingest_customers",
    inputs=[source],
    outputs=[target],
    dataset_facets={target: {
        "schema": schema_facet([("customer_id", "varchar"), ("full_name", "varchar")]),
        "columnLineage": column_lineage_facet({
            "customer_id": [(*source, "customer_id", "DIRECT", "IDENTITY")],
            "full_name":   [(*source, "full_name",   "DIRECT", "IDENTITY")],
        }),
    }},
) as run:
    rows = load_customers()
    run.output_statistics(target, row_count=rows)
```

The naming helpers (`redshift`, `s3`, `clickhouse`, `kafka_topic`, `postgres`, `local_file`) return
the `(namespace, name)` pair the OpenLineage naming spec defines. Their defaults (cluster, region,
database, hosts) come from environment variables (`REDSHIFT_CLUSTER`, `REDSHIFT_REGION`,
`REDSHIFT_DATABASE`, `CLICKHOUSE_HOST`, `KAFKA_BOOTSTRAP_SERVERS`), so set them once per
environment. Use the helpers rather than building strings by hand.

The client reads its transport from `OPENLINEAGE__TRANSPORT__*` (or `openlineage.yml`). The helper
reads the job namespace from `OPENLINEAGE_NAMESPACE` and the parent from `OPENLINEAGE_PARENT_ID`.

| Example | Shows |
|---|---|
| [`ingest_core_banking.py`](../producers/python/ingest_core_banking.py) | S3 → Redshift `COPY` with START / COMPLETE / FAIL, row counts and column lineage. `DRY_RUN=1 OPENLINEAGE__TRANSPORT__TYPE=console` prints the events without touching Redshift or Kafka |
| [`emit_static_lineage.py`](../producers/python/emit_static_lineage.py) | **JobEvents** for lineage no tool reports: a Redshift stored procedure and a BI dashboard |

---

## Redshift and ClickHouse: what changes

Neither needs a different pipeline: the same topic, connector and sink handle both.

| | What happens | What this reference does |
|---|---|---|
| **dbt on Redshift** | dbt-ol names Redshift tables after the cluster endpoint host. Airflow, Spark and the spec use `<cluster>.<region>`. Without a fix, dbt lineage does not join up with the rest | The sink rewrites endpoint hosts to the spec form and lower-cases Redshift names. A `NamespaceAlias` covers custom DNS names |
| **Spark streaming into ClickHouse** | `foreachBatch` + JDBC splits the lineage: the topic and the table end up on two unconnected jobs | The streaming job declares its end-to-end lineage with a JobEvent |
| **Streaming run volume** | One run per micro-batch | `neo4j/maintenance.cypher` caps run history per job |
| **ClickHouse ports** | The namespace includes the port: 8123 (HTTP, JDBC) or 9000 (native) | Use one, or alias the other |

Next: [step 5, verify the pipeline](5-verify.md).

"""Example Spark structured streaming job: card transactions from Kafka into ClickHouse.

    kafka://<first broker> / core.card-transactions  ->  clickhouse://<host>:8123 / analytics.card_transactions_rt

Each micro-batch is written with foreachBatch + JDBC, the usual way to sink a stream into
ClickHouse. The OpenLineage listener (spark-defaults.conf) reports lineage automatically, but
with foreachBatch it reports the two halves as separate Spark jobs:

    card_txn_streaming.project                                      input  = the Kafka topic
    card_txn_streaming.execute_save_into_data_source_command.<tbl>  output = the ClickHouse table

so nothing links the topic to the table. declare_pipeline_lineage() closes that gap: at startup
it sends one JobEvent stating that this pipeline reads the topic and writes the table, with
column lineage. Use the same pattern for any sink the listener cannot see.

Environment (defaults in brackets):
    KAFKA_BOOTSTRAP_SERVERS  [bank-kafka:9092]     SOURCE_TOPIC        [core.card-transactions]
    CLICKHOUSE_HOST          [bank-clickhouse]     CLICKHOUSE_PORT     [8123]
    CLICKHOUSE_DATABASE      [analytics]           CLICKHOUSE_USER, CLICKHOUSE_PASSWORD
    CHECKPOINT_LOCATION      [/tmp/checkpoints/card_txn_streaming]  (use durable storage, e.g. S3)
    RUN_SECONDS              [0 = run until stopped]
Kafka TLS/SASL: add the kafka.security.protocol / kafka.sasl.* options to readStream below.
OpenLineage settings come from spark-defaults.conf (listener) and OPENLINEAGE__TRANSPORT__*
(the Python client used by declare_pipeline_lineage).
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, LongType, StringType, StructField, StructType

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "bank-kafka:9092")
SOURCE_TOPIC = os.environ.get("SOURCE_TOPIC", "core.card-transactions")
CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "bank-clickhouse")
CLICKHOUSE_PORT = os.environ.get("CLICKHOUSE_PORT", "8123")
CLICKHOUSE_DATABASE = os.environ.get("CLICKHOUSE_DATABASE", "analytics")
CLICKHOUSE_URL = f"jdbc:clickhouse://{CLICKHOUSE_HOST}:{CLICKHOUSE_PORT}/{CLICKHOUSE_DATABASE}"
TARGET_TABLE = f"{CLICKHOUSE_DATABASE}.card_transactions_rt"
CHECKPOINT_LOCATION = os.environ.get("CHECKPOINT_LOCATION", "/tmp/checkpoints/card_txn_streaming")
RUN_SECONDS = int(os.environ.get("RUN_SECONDS", "0"))


def declare_pipeline_lineage() -> None:
    """Send a JobEvent with the stream's end-to-end lineage (Kafka topic -> ClickHouse table).

    Dataset names must match what the listener emits for the same datasets:
      Kafka:      namespace kafka://<bootstrap host:port>,  name <topic>
      ClickHouse: namespace clickhouse://<host>:<port>,     name <database>.<table>
    """
    from openlineage.client import OpenLineageClient
    from openlineage.client.event_v2 import InputDataset, Job, JobEvent, OutputDataset
    from openlineage.client.facet_v2 import column_lineage_dataset as cl
    from openlineage.client.facet_v2 import job_type_job, schema_dataset
    from datetime import datetime, timezone

    topic = (f"kafka://{KAFKA_BOOTSTRAP_SERVERS.split(',')[0].strip()}", SOURCE_TOPIC)
    table = (f"clickhouse://{CLICKHOUSE_HOST}:{CLICKHOUSE_PORT}", TARGET_TABLE)
    # Every payload field is parsed out of the Kafka record's JSON value.
    from_value = cl.Fields(inputFields=[cl.InputField(
        namespace=topic[0], name=topic[1], field="value",
        transformations=[cl.Transformation(type="DIRECT", subtype="TRANSFORMATION")])])
    columns = [f.name for f in TXN_SCHEMA.fields]
    event = JobEvent(
        eventTime=datetime.now(timezone.utc).isoformat(),
        producer="https://example.com/bank/lineage/spark-jobs/1.0",
        job=Job(namespace=os.environ.get("OPENLINEAGE_NAMESPACE", "bank-spark"),
                name="card_txn_streaming.kafka_to_clickhouse",
                facets={"jobType": job_type_job.JobTypeJobFacet(
                    processingType="STREAMING", integration="SPARK", jobType="STREAMING_PIPELINE")}),
        inputs=[InputDataset(namespace=topic[0], name=topic[1])],
        outputs=[OutputDataset(namespace=table[0], name=table[1], facets={
            "schema": schema_dataset.SchemaDatasetFacet(fields=[
                schema_dataset.SchemaDatasetFacetFields(name=f.name, type=f.dataType.simpleString())
                for f in TXN_SCHEMA.fields] + [schema_dataset.SchemaDatasetFacetFields(name="ingested_at", type="timestamp")]),
            "columnLineage": cl.ColumnLineageDatasetFacet(fields={c: from_value for c in columns}),
        })],
    )
    OpenLineageClient().emit(event)

TXN_SCHEMA = StructType([
    StructField("txn_id", StringType()),
    StructField("card_id", StringType()),
    StructField("customer_id", LongType()),
    StructField("merchant_id", StringType()),
    StructField("merchant_category", StringType()),
    StructField("amount", DecimalType(18, 2)),
    StructField("currency", StringType()),
    StructField("channel", StringType()),
    StructField("txn_ts", StringType()),
])

spark = SparkSession.builder.appName("card_txn_streaming").getOrCreate()
declare_pipeline_lineage()

transactions = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", SOURCE_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
    .select(F.from_json(F.col("value").cast("string"), TXN_SCHEMA).alias("t"))
    .select("t.*")
    .withColumn("txn_ts", F.to_timestamp("txn_ts"))
    .withColumn("ingested_at", F.current_timestamp())
)


def write_to_clickhouse(batch_df, batch_id):
    (batch_df.write.format("jdbc")
     .option("url", CLICKHOUSE_URL)
     .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
     .option("dbtable", TARGET_TABLE)
     .option("user", os.environ["CLICKHOUSE_USER"])
     .option("password", os.environ["CLICKHOUSE_PASSWORD"])
     .mode("append")
     .save())


query = (
    transactions.writeStream
    .queryName("card_txn_to_clickhouse")
    .foreachBatch(write_to_clickhouse)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .trigger(processingTime="15 seconds")
    .start()
)

if RUN_SECONDS > 0:
    query.awaitTermination(RUN_SECONDS)
    query.stop()
else:
    query.awaitTermination()
spark.stop()

"""Helpers for emitting OpenLineage events from custom Python jobs.

Copy this module into your job repository (or package it) and use it like this:

    from lineage import LineageRun, redshift, s3

    source = s3("bank-landing-zone", "core_banking/customers.csv")
    target = redshift("raw", "customers")
    with LineageRun("core_banking.ingest_customers", inputs=[source], outputs=[target]) as run:
        rows = load(...)
        run.output_statistics(target, row_count=rows)

LineageRun sends START when the block starts, COMPLETE when it ends and FAIL (with the error
and stack trace) if it raises. Where events go is configured outside the code, with the
standard OpenLineage settings:

    OPENLINEAGE__TRANSPORT__TYPE=kafka
    OPENLINEAGE__TRANSPORT__TOPIC=openlineage.events
    OPENLINEAGE__TRANSPORT__CONFIG='{"bootstrap.servers": "<brokers>", "security.protocol": "SASL_SSL", ...}'
    OPENLINEAGE_NAMESPACE=bank-python            # job namespace for these jobs

To try a job without Kafka, print the events instead: OPENLINEAGE__TRANSPORT__TYPE=console.

When Airflow launches the job, pass the Airflow task's run in OPENLINEAGE_PARENT_ID (and
OPENLINEAGE_ROOT_PARENT_ID); see producers/airflow/bank_daily_pipeline.py. The job's runs are then
linked to the Airflow task run with a PARENT edge in Neo4j.
"""
from __future__ import annotations

import datetime as dt
import logging
import os
import sys
import traceback
from typing import Iterable, Sequence

from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import (
    DatasetEvent,
    InputDataset,
    Job,
    JobEvent,
    OutputDataset,
    Run,
    RunEvent,
    RunState,
    StaticDataset,
)
from openlineage.client.facet_v2 import (
    column_lineage_dataset,
    documentation_dataset,
    documentation_job,
    error_message_run,
    job_type_job,
    output_statistics_output_dataset,
    ownership_dataset,
    ownership_job,
    parent_run,
    schema_dataset,
    source_code_location_job,
    sql_job,
)
from openlineage.client.naming.dataset import Kafka, LocalFileSystem, Postgres, Redshift
from openlineage.client.uuid import generate_new_uuid

# Identifies the code that produced the events (a URI). Point it at your own repository.
PRODUCER = os.environ.get("OPENLINEAGE_PRODUCER", "https://example.com/bank/lineage/python-jobs/1.0")
JOB_NAMESPACE = os.environ.get("OPENLINEAGE_NAMESPACE", "bank-python")

_client: OpenLineageClient | None = None


def client() -> OpenLineageClient:
    """One client per process. Transport config comes from OPENLINEAGE__* env vars or openlineage.yml."""
    global _client
    if _client is None:
        _client = OpenLineageClient()
        if type(_client.transport).__name__ == "ConsoleTransport":
            # The console transport logs each event at INFO: make sure it reaches stdout.
            console = logging.getLogger("openlineage.client.transport.console")
            console.setLevel(logging.INFO)
            if not console.handlers:
                console.addHandler(logging.StreamHandler(sys.stdout))
    return _client


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


# ---------------------------------------------------------------------------------------------
# Dataset naming. Use the OpenLineage naming spec (https://openlineage.io/docs/spec/naming) so
# that the same table gets the same identity from every tool: that is what joins Spark, dbt,
# Airflow and Python lineage into one graph. Defaults come from the environment, so the same
# job code runs unchanged in every environment.
# ---------------------------------------------------------------------------------------------
REDSHIFT_CLUSTER = os.environ.get("REDSHIFT_CLUSTER", "bank-dw")         # cluster identifier
REDSHIFT_REGION = os.environ.get("REDSHIFT_REGION", os.environ.get("AWS_REGION", "ap-southeast-1"))
REDSHIFT_DATABASE = os.environ.get("REDSHIFT_DATABASE", "dw")
REDSHIFT_PORT = os.environ.get("REDSHIFT_PORT", "5439")
CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "bank-clickhouse")
CLICKHOUSE_PORT = os.environ.get("CLICKHOUSE_PORT", "8123")
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "bank-kafka:9092")


def redshift(schema: str, table: str, *, cluster: str = REDSHIFT_CLUSTER, region: str = REDSHIFT_REGION,
             database: str = REDSHIFT_DATABASE, port: str = REDSHIFT_PORT) -> tuple[str, str]:
    """(namespace, name) of a Redshift table: redshift://<cluster>.<region>:<port>, <db>.<schema>.<table>.
    The identity Airflow and Spark report, and what the sink turns dbt-ol's endpoint form into."""
    naming = Redshift(cluster_identifier=cluster, region=region, port=port,
                      database=database, schema=schema, table=table)
    return naming.get_namespace(), naming.get_name()


def s3(bucket: str, key: str) -> tuple[str, str]:
    """(namespace, name) of an S3 object or prefix: s3://<bucket>, <key>."""
    return f"s3://{bucket}", key.lstrip("/")


def clickhouse(database: str, table: str, *, host: str = CLICKHOUSE_HOST, port: str = CLICKHOUSE_PORT) -> tuple[str, str]:
    """(namespace, name) of a ClickHouse table, matching what the Spark integration emits for
    jdbc:clickhouse:// URLs: clickhouse://<host>:<port>, <database>.<table>."""
    return f"clickhouse://{host}:{port}", f"{database}.{table}"


def kafka_topic(topic: str, *, bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS) -> tuple[str, str]:
    """(namespace, name) of a Kafka topic. The namespace is the FIRST broker of the bootstrap list,
    as the Spark integration reports it."""
    host, _, port = bootstrap_servers.split(",")[0].strip().rpartition(":")
    naming = Kafka(bootstrap_server_host=host, port=port, topic=topic)
    return naming.get_namespace(), naming.get_name()


def postgres(schema: str, table: str, *, host: str, database: str, port: str = "5432") -> tuple[str, str]:
    """(namespace, name) of a Postgres table."""
    naming = Postgres(host=host, port=port, database=database, schema=schema, table=table)
    return naming.get_namespace(), naming.get_name()


def local_file(path: str) -> tuple[str, str]:
    naming = LocalFileSystem(path=path)
    return naming.get_namespace(), naming.get_name()



# ---------------------------------------------------------------------------------------------
# Facets
# ---------------------------------------------------------------------------------------------
Column = tuple  # (name, type) or (name, type, description)


def schema_facet(columns: Sequence[Column]) -> schema_dataset.SchemaDatasetFacet:
    return schema_dataset.SchemaDatasetFacet(fields=[
        schema_dataset.SchemaDatasetFacetFields(
            name=c[0], type=c[1], description=c[2] if len(c) > 2 else None, ordinal_position=i + 1)
        for i, c in enumerate(columns)
    ])


def documentation_facet(text: str) -> documentation_dataset.DocumentationDatasetFacet:
    return documentation_dataset.DocumentationDatasetFacet(description=text)


def ownership_facet(*owners: str) -> ownership_dataset.OwnershipDatasetFacet:
    return ownership_dataset.OwnershipDatasetFacet(
        owners=[ownership_dataset.Owner(name=o, type="TEAM") for o in owners])


def column_lineage_facet(
    fields: dict[str, Iterable[tuple]],
    dataset_level: Iterable[tuple] = (),
) -> column_lineage_dataset.ColumnLineageDatasetFacet:
    """Column lineage for one output.

    fields:        {output_column: [(namespace, name, input_column, type, subtype[, masking]), ...]}
                   type DIRECT (the value comes from the input) or INDIRECT (it affects it);
                   subtype e.g. IDENTITY, TRANSFORMATION, AGGREGATION, CONDITIONAL;
                   masking True when the output hides the input value (hash, tokenisation).
    dataset_level: [(namespace, name, input_column, subtype), ...] for columns that affect the
                   whole output without supplying values: JOIN, FILTER, GROUP_BY, SORT.
    """
    def tr(typ: str, sub: str, masking: bool = False):
        return column_lineage_dataset.Transformation(type=typ, subtype=sub, masking=masking)

    def input_field(src: tuple):
        ns, name, col, typ, sub, *rest = src
        return column_lineage_dataset.InputField(namespace=ns, name=name, field=col,
                                                 transformations=[tr(typ, sub, bool(rest and rest[0]))])

    return column_lineage_dataset.ColumnLineageDatasetFacet(
        fields={
            out: column_lineage_dataset.Fields(inputFields=[input_field(src) for src in srcs])
            for out, srcs in fields.items()
        },
        dataset=[
            column_lineage_dataset.InputField(namespace=ns, name=name, field=col,
                                              transformations=[tr("INDIRECT", sub)])
            for ns, name, col, sub in dataset_level
        ],
    )


def job_facets(*, integration: str = "PYTHON", job_type: str = "JOB", processing_type: str = "BATCH",
               description: str | None = None, owners: Sequence[str] = (), sql: str | None = None,
               source_url: str | None = None, git_version: str | None = None) -> dict:
    facets: dict = {"jobType": job_type_job.JobTypeJobFacet(
        processingType=processing_type, integration=integration, jobType=job_type)}
    if description:
        facets["documentation"] = documentation_job.DocumentationJobFacet(description=description)
    if owners:
        facets["ownership"] = ownership_job.OwnershipJobFacet(
            owners=[ownership_job.Owner(name=o, type="TEAM") for o in owners])
    if sql:
        facets["sql"] = sql_job.SQLJobFacet(query=sql)
    if source_url:
        # version = git commit SHA from CI (e.g. GIT_SHA env var) ties runs to the exact code.
        facets["sourceCodeLocation"] = source_code_location_job.SourceCodeLocationJobFacet(
            type="git", url=source_url, version=git_version or os.environ.get("GIT_SHA"))
    return facets


def parent_from_env() -> parent_run.ParentRunFacet | None:
    """Parent facet from OPENLINEAGE_PARENT_ID / OPENLINEAGE_ROOT_PARENT_ID.

    Both use the format '<job namespace>/<job name>/<run id>', which is what the Airflow
    OpenLineage macros lineage_parent_id and lineage_root_parent_id render.
    """
    def parse(value: str | None):
        if not value or value.count("/") < 2:
            return None
        namespace, rest = value.split("/", 1)
        name, run_id = rest.rsplit("/", 1)
        return namespace, name, run_id

    parent = parse(os.environ.get("OPENLINEAGE_PARENT_ID"))
    if not parent:
        return None
    root = parse(os.environ.get("OPENLINEAGE_ROOT_PARENT_ID")) or parent
    return parent_run.ParentRunFacet(
        run=parent_run.Run(runId=parent[2]),
        job=parent_run.Job(namespace=parent[0], name=parent[1]),
        root=parent_run.Root(run=parent_run.RootRun(runId=root[2]),
                             job=parent_run.RootJob(namespace=root[0], name=root[1])),
    )


# ---------------------------------------------------------------------------------------------
# Events
# ---------------------------------------------------------------------------------------------
Dataset = tuple  # (namespace, name)


class LineageRun:
    """Context manager: START on enter, COMPLETE on success, FAIL (with error) on exception."""

    def __init__(self, job_name: str, *, inputs: Sequence[Dataset] = (), outputs: Sequence[Dataset] = (),
                 job_namespace: str = JOB_NAMESPACE, facets: dict | None = None,
                 dataset_facets: dict[Dataset, dict] | None = None):
        self.run_id = str(generate_new_uuid())
        self.job = Job(namespace=job_namespace, name=job_name, facets=facets or job_facets())
        self.inputs = list(inputs)
        self.outputs = list(outputs)
        self.dataset_facets = dict(dataset_facets or {})
        self.output_facets: dict[Dataset, dict] = {}
        self.parent = parent_from_env()

    # -- call these inside the block -----------------------------------------------------------
    def output_statistics(self, dataset: Dataset, *, row_count: int | None = None, size: int | None = None):
        self.output_facets.setdefault(dataset, {})["outputStatistics"] = \
            output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(rowCount=row_count, size=size)

    def add_dataset_facets(self, dataset: Dataset, **facets):
        self.dataset_facets.setdefault(dataset, {}).update(facets)

    # -- internals -------------------------------------------------------------------------------
    def _run(self, extra: dict | None = None) -> Run:
        facets = dict(extra or {})
        if self.parent:
            facets["parent"] = self.parent
        return Run(runId=self.run_id, facets=facets)

    def _emit(self, state: RunState, run_facets: dict | None = None, final: bool = False):
        inputs = [InputDataset(namespace=ns, name=n, facets=self.dataset_facets.get((ns, n), {}))
                  for ns, n in self.inputs]
        outputs = [OutputDataset(namespace=ns, name=n, facets=self.dataset_facets.get((ns, n), {}),
                                 outputFacets=self.output_facets.get((ns, n), {}) if final else {})
                   for ns, n in self.outputs]
        client().emit(RunEvent(eventType=state, eventTime=now(), run=self._run(run_facets), job=self.job,
                               producer=PRODUCER, inputs=inputs, outputs=outputs))

    def __enter__(self) -> "LineageRun":
        self._emit(RunState.START)
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc is None:
            self._emit(RunState.COMPLETE, final=True)
        else:
            error = error_message_run.ErrorMessageRunFacet(
                message=f"{exc_type.__name__}: {exc}", programmingLanguage="python",
                stackTrace="".join(traceback.format_exception(exc_type, exc, tb)))
            self._emit(RunState.FAIL, {"errorMessage": error})
        return False  # never swallow the job's exception


def emit_dataset_event(dataset: Dataset, facets: dict):
    """DatasetEvent: metadata about a dataset (schema, owner, docs) with no job or run."""
    ns, name = dataset
    client().emit(DatasetEvent(eventTime=now(), producer=PRODUCER,
                               dataset=StaticDataset(namespace=ns, name=name, facets=facets)))


def emit_job_event(job_name: str, *, inputs: Sequence[Dataset], outputs: Sequence[Dataset],
                   facets: dict, output_facets: dict[Dataset, dict] | None = None,
                   job_namespace: str = JOB_NAMESPACE):
    """JobEvent: design-time lineage (what a job reads and writes) without a run."""
    output_facets = output_facets or {}
    client().emit(JobEvent(
        eventTime=now(), producer=PRODUCER,
        job=Job(namespace=job_namespace, name=job_name, facets=facets),
        inputs=[InputDataset(namespace=ns, name=n) for ns, n in inputs],
        outputs=[OutputDataset(namespace=ns, name=n, facets=output_facets.get((ns, n), {}))
                 for ns, n in outputs]))

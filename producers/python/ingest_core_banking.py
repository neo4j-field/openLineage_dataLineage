#!/usr/bin/env python3
"""Example Python job: load core-banking extracts from S3 into Redshift, with OpenLineage events.

How to instrument a plain Python job by hand. Each table load is one OpenLineage job:

    s3://<landing bucket>/core_banking/customers.csv  ->  dw.raw.customers   (core_banking.ingest_customers)
    s3://<landing bucket>/core_banking/accounts.csv   ->  dw.raw.accounts    (core_banking.ingest_accounts)

Each load sends START, then COMPLETE with the row count, or FAIL with the error and stack trace.
When Airflow launches this script it passes OPENLINEAGE_PARENT_ID, so both loads become children
of the Airflow task run (producers/airflow/bank_daily_pipeline.py).

Environment:
    LANDING_BUCKET            S3 bucket of the extracts              (default bank-landing-zone)
    REDSHIFT_HOST, REDSHIFT_PORT, REDSHIFT_DATABASE, REDSHIFT_USER, REDSHIFT_PASSWORD
    REDSHIFT_COPY_IAM_ROLE    IAM role Redshift assumes to read the bucket
    REDSHIFT_CLUSTER, REDSHIFT_REGION   dataset naming, see lineage.py
    OPENLINEAGE__TRANSPORT__*, OPENLINEAGE_NAMESPACE   see lineage.py

    DRY_RUN=1 OPENLINEAGE__TRANSPORT__TYPE=console python ingest_core_banking.py
        skips Redshift and prints the events: a quick way to see what the job reports
    SIMULATE_FAILURE=accounts ...   makes the accounts load fail, to see a FAIL event
"""
from __future__ import annotations

import os

from lineage import (
    LineageRun,
    column_lineage_facet,
    documentation_facet,
    job_facets,
    ownership_facet,
    redshift,
    s3,
    schema_facet,
)

BUCKET = os.environ.get("LANDING_BUCKET", "bank-landing-zone")
DRY_RUN = os.environ.get("DRY_RUN") == "1"
SOURCE_URL = "https://github.com/your-org/openlineage-neo4j-reference/blob/main/producers/python/ingest_core_banking.py"

TABLES = {
    "customers": {
        "columns": [("customer_id", "bigint", "Customer key"), ("full_name", "varchar", None),
                    ("national_id", "varchar", "PII: national ID number"), ("date_of_birth", "date", "PII"),
                    ("city", "varchar", None), ("onboarded_at", "timestamp", None)],
        "doc": "Customer master extract from the core banking system.",
    },
    "accounts": {
        "columns": [("account_id", "bigint", "Account key"), ("customer_id", "bigint", None),
                    ("product_code", "varchar", "CASA, TD, CARD or LOAN"), ("status", "varchar", None),
                    ("balance", "numeric(18,2)", "Signed balance in account currency"),
                    ("currency", "varchar", None), ("opened_at", "date", None)],
        "doc": "Account master extract from the core banking system.",
    },
}


def copy_into_redshift(table: str, key: str, columns: list[str]) -> int:
    """TRUNCATE + COPY from S3; returns the number of rows loaded."""
    import psycopg2  # Redshift speaks the Postgres protocol

    with psycopg2.connect(host=os.environ["REDSHIFT_HOST"], port=os.environ.get("REDSHIFT_PORT", "5439"),
                          dbname=os.environ.get("REDSHIFT_DATABASE", "dw"), user=os.environ["REDSHIFT_USER"],
                          password=os.environ["REDSHIFT_PASSWORD"]) as conn, conn.cursor() as cur:
        cur.execute(f"TRUNCATE raw.{table}")
        cur.execute(f"COPY raw.{table} ({', '.join(columns)}) FROM %s IAM_ROLE %s FORMAT AS CSV IGNOREHEADER 1",
                    (f"s3://{BUCKET}/{key}", os.environ["REDSHIFT_COPY_IAM_ROLE"]))
        cur.execute("SELECT pg_last_copy_count()")
        return cur.fetchone()[0]


def load_table(table: str) -> None:
    spec = TABLES[table]
    cols = [c[0] for c in spec["columns"]]
    key = f"core_banking/{table}.csv"
    source = s3(BUCKET, key)
    target = redshift("raw", table)

    with LineageRun(
        f"core_banking.ingest_{table}",
        inputs=[source],
        outputs=[target],
        facets=job_facets(description=f"Load {table}.csv from the core banking landing zone into raw.{table}.",
                          owners=["team:data-platform"], source_url=SOURCE_URL),
        dataset_facets={
            source: {"schema": schema_facet([(c, "string") for c in cols])},
            target: {
                "schema": schema_facet(spec["columns"]),
                "documentation": documentation_facet(spec["doc"]),
                "ownership": ownership_facet("team:core-banking"),
                # Each column is copied as is from the CSV column with the same name.
                "columnLineage": column_lineage_facet(
                    {c: [(source[0], source[1], c, "DIRECT", "IDENTITY")] for c in cols}),
            },
        },
    ) as run:
        if os.environ.get("SIMULATE_FAILURE") == table:
            raise RuntimeError(f"simulated failure while loading {table}")
        if not DRY_RUN:
            rows = copy_into_redshift(table, key, cols)
            run.output_statistics(target, row_count=rows)
            print(f"loaded {rows} rows into raw.{table}")


if __name__ == "__main__":
    for name in TABLES:
        load_table(name)

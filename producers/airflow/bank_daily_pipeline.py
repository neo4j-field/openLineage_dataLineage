"""Reference DAG: a daily warehouse pipeline reporting OpenLineage events to Kafka.

    ingest_core_banking  ->  build_customer_segments  ->  dbt_build

The DAG contains no lineage code:
* The OpenLineage provider reports a run for the DAG run and for every task run. Where events go
  is configuration (AIRFLOW__OPENLINEAGE__TRANSPORT, see docs/4-producers.md#airflow).
* build_customer_segments (SQLExecuteQueryOperator): the provider parses the SQL and reports its
  inputs, output and column lineage.
* ingest_core_banking (a Python job) and dbt_build (dbt-ol) report their own lineage. They get the
  task's run in OPENLINEAGE_PARENT_ID / OPENLINEAGE_ROOT_PARENT_ID, so their runs become children of
  the Airflow task run in Neo4j.

The Python job and dbt run with their own Python environment, not Airflow's: openlineage-python's
Kafka transport imports `airflow` when it is installed, and inside an Airflow 3 task that import
fails. Here they run from a virtualenv (JOBS_VENV); KubernetesPodOperator or DockerOperator work the
same way, with the same env.
"""
from __future__ import annotations

import pathlib

import pendulum

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

# Adjust to your deployment.
JOBS_VENV = "/opt/jobs-venv"                  # openlineage-python[kafka], openlineage-dbt, dbt-redshift
JOBS_DIR = "/opt/jobs"                        # producers/python
DBT_PROJECT_DIR = "/opt/dbt/bank_warehouse"   # your dbt project, with profiles.yml and openlineage.yml
REDSHIFT_CONN_ID = "redshift_dw"              # an Airflow connection of type redshift

# Rendered by the OpenLineage provider's macros: "<namespace>/<job name>/<run id>"
PARENT_ENV = {
    "OPENLINEAGE_PARENT_ID": "{{ macros.OpenLineageProviderPlugin.lineage_parent_id(task_instance) }}",
    "OPENLINEAGE_ROOT_PARENT_ID": "{{ macros.OpenLineageProviderPlugin.lineage_root_parent_id(task_instance) }}",
}

with DAG(
    dag_id="bank_daily_pipeline",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    template_searchpath=[str(pathlib.Path(__file__).parent / "sql")],
    tags=["openlineage"],
) as dag:

    ingest_core_banking = BashOperator(
        task_id="ingest_core_banking",
        bash_command=f"{JOBS_VENV}/bin/python {JOBS_DIR}/ingest_core_banking.py",
        env={**PARENT_ENV, "OPENLINEAGE_NAMESPACE": "bank-python"},
        append_env=True,               # keeps OPENLINEAGE__TRANSPORT__* and the Redshift settings
    )

    build_customer_segments = SQLExecuteQueryOperator(
        task_id="build_customer_segments",
        conn_id=REDSHIFT_CONN_ID,
        sql="build_customer_segments.sql",
        split_statements=True,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        # dbt-ol starts `dbt` from PATH, so put the virtualenv first.
        bash_command=f"cd {DBT_PROJECT_DIR} && PATH={JOBS_VENV}/bin:$PATH dbt-ol build --target prod",
        env={**PARENT_ENV, "OPENLINEAGE_NAMESPACE": "bank-dbt"},
        append_env=True,
    )

    ingest_core_banking >> build_customer_segments >> dbt_build

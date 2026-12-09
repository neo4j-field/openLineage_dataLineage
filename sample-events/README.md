# Sample OpenLineage events

Two sets of synthetic events, used to verify the pipeline ([docs/5-verify.md](../docs/5-verify.md))
and by the test suite. Every name in them is invented. Every event validates against the
OpenLineage 2-0-2 spec and the published facet schemas (`tests/test_sample_events.py`).

| | Events | Use |
|---|---|---|
| [`event-types/`](event-types/) | 9, written by hand | see exactly what each event type and run state looks like |
| [`example-pipeline.jsonl`](example-pipeline.jsonl) | 111, one per line, in time order | a realistic pipeline across five producers. The example names in the docs come from it |

Publish both to a test topic:

```bash
python scripts/publish_events.py sample-events/event-types sample-events/example-pipeline.jsonl \
  --topic openlineage.verify --bootstrap "$BOOTSTRAP_SERVERS" --kafka-config producer.properties
```

## event-types/

One example of each OpenLineage event type and run state.

| File | Event | What it shows |
|---|---|---|
| `01_dataset_event.json` | DatasetEvent | A table's schema, description and owner. No job, no run. |
| `02_job_event_static_lineage.json` | JobEvent | Design-time lineage for a job that cannot emit runtime events (a Redshift stored procedure), with column lineage and dataset-level JOIN/FILTER dependencies. |
| `03_run_event_parent_start.json` | RunEvent START | An Airflow task that runs dbt. It is the parent of the dbt model runs. |
| `04_run_event_start.json` | RunEvent START | A dbt model run, child of the Airflow task (`parent` facet). Its dataset namespace is the Redshift **endpoint host**, as dbt-ol emits it. |
| `05_run_event_running.json` | RunEvent RUNNING | A progress update (Spark and Flink send these). |
| `06_run_event_complete.json` | RunEvent COMPLETE | What the run read and wrote, row counts, and the column lineage it observed. |
| `07_run_event_parent_complete.json` | RunEvent COMPLETE | The parent Airflow task finishes. |
| `08_run_event_fail.json` | RunEvent FAIL | The next day's run of the same model fails, with an `errorMessage` facet. No START was sent: the sink still records the run. |
| `09_dataset_event_drop.json` | DatasetEvent | `lifecycleStateChange: DROP`: the table is flagged as dropped and its lineage history is kept. |

### What they produce in Neo4j

Files 04 to 08 use the Redshift endpoint namespace
`redshift://bank-dw.c1a2b3c4d5e6.ap-southeast-1.redshift.amazonaws.com:5439`, while 01, 02 and 09 use
the spec form `redshift://bank-dw.ap-southeast-1:5439`. The sink resolves both to the spec form, so
everything lands on the same tables:

| Nodes | | Relationships | |
|---|---|---|---|
| Table | 5 | HAS_COLUMN | 17 |
| Column | 17 | FEEDS (table and column level) | 12 |
| Job | 3 | INFLUENCES | 3 |
| JobVersion | 3 | HAS_VERSION / EXECUTED | 3 / 3 |
| Run | 3 | INPUT_TO / OUTPUTS | 3 / 2 |
| TableVersion | 2 | READ / WROTE / VERSION_OF | 2 / 1 / 2 |
| | | PARENT | 1 |

`tests/test_sink.py` checks these counts. It also checks that sending the files in one batch, one by
one, twice, or in reverse order gives the same graph.

## example-pipeline.jsonl

Events captured from test runs of Airflow, dbt, Spark and Python jobs, with Postgres standing in
for Redshift. They were then renamed to the synthetic `bank-` names and Redshift namespaces, and
environment details (hosts, users, Spark and Airflow internals) were removed. The pipeline:

* Python ingest: S3 `core_banking/customers.csv`, `accounts.csv` → `dw.raw.customers`, `dw.raw.accounts`
* Airflow SQL task `build_customer_segments`: `dw.raw.customers` + `dw.raw.accounts` → `dw.raw.customer_segments`
* Python card-switch publisher → Kafka `core.card-transactions`
* Spark streaming: Kafka `core.card-transactions` → ClickHouse `analytics.card_transactions_rt`
* Spark batch: ClickHouse `analytics.card_transactions_rt` + `dw.raw.customers` → `dw.raw.card_txn_daily`
* dbt build: `dw.raw.*` → `dw.staging.*` → `dw.marts.mart_customer_360`, `mart_card_spend_monthly`,
  `mart_credit_risk_features`, with tests
* Declared with JobEvents: the stored procedure `dw.sp_refresh_risk_watchlist`
  (`mart_customer_360` + `card_txn_daily` → `dw.marts.risk_watchlist`), and the dashboard
  `dashboards/customer_360` on `mart_customer_360`

| Producer | Job namespace | Integration |
|---|---|---|
| Airflow | `bank-airflow` | OpenLineage provider: the DAG run, its tasks, the SQL task's parsed lineage |
| dbt | `bank-dbt` | dbt-ol: one job per model and test, with SQL, schemas, column lineage and test results. Datasets use the Redshift endpoint form, which the sink normalises |
| Spark | `bank-spark` | the OpenLineage listener: a streaming job (Kafka → ClickHouse) and a batch job (ClickHouse → Redshift), plus the streaming job's declared end-to-end lineage |
| Python | `bank-python` | `producers/python/lineage.py`: S3 → Redshift loads with row counts, a card-switch publisher, and a stored procedure declared with a JobEvent |
| BI | `bank-bi` | a dashboard declared with a JobEvent |

Loaded together with `event-types/` into an empty database, these events produce the graph sizes
listed in [docs/5-verify.md](../docs/5-verify.md#54-check-that-everything-arrived).

# OpenLineage → Kafka → Neo4j: lineage reference implementation

A reference for collecting data lineage from **Airflow, dbt, Spark and Python jobs** with
[OpenLineage](https://openlineage.io), sending it through **Kafka**, loading it into **Neo4j
Enterprise** with the Neo4j Connector for Kafka, and querying it in the **Neo4j Enterprise Studio**
Query workbench.

It gives you:
* the configuration for each producer, Kafka, Kafka Connect and Neo4j, with placeholders for your
  environment
* **one Cypher statement** that turns every OpenLineage event type into a lineage graph: tables,
  columns, jobs, code versions, runs and data versions
* the Neo4j database, roles and schema, as scripts
* lineage queries, and impact analysis with Graph Data Science (GDS)
* a set of sample events and a test suite to verify the pipeline in your environment

```mermaid
flowchart LR
    subgraph producers [Producers]
        AF[Airflow<br/>OpenLineage provider]
        DBT[dbt-ol]
        SP[Spark<br/>OpenLineage listener]
        PY[Python jobs<br/>openlineage-python]
    end
    AF & DBT & SP & PY -->|"OpenLineage events (JSON)"| T[(Kafka<br/>openlineage.events)]
    T --> KC[Kafka Connect<br/>Neo4j sink connector<br/>openlineage-sink.cypher]
    KC --> N[(Neo4j Enterprise<br/>database: lineage<br/>+ GDS)]
    KC -.->|records it cannot read| DLQ[(openlineage.events.dlq)]
    N --> ES[Enterprise Studio<br/>Query workbench]
```

## Set it up

Follow the steps in order. Each page lists what to run, the files it uses, and how to check the
result.

| Step | |
|---|---|
| 1 | [Kafka: topics, ACLs, client security](docs/1-kafka.md) |
| 2 | [Neo4j: database, roles, schema, GDS](docs/2-neo4j.md) |
| 3 | [Kafka Connect: install the connector and register the sink](docs/3-kafka-connect.md) |
| 4 | [Producers: Airflow, dbt, Spark, Python jobs](docs/4-producers.md) |
| 5 | [Verify: send sample events end to end, run the tests](docs/5-verify.md) |
| 6 | [Query: the Enterprise Studio Query workbench](docs/6-query-tools.md) |
| 7 | [Operate: monitoring, errors and the DLQ, replays, retention, backups, upgrades](docs/7-operations.md) |

**You need:**

| | Version |
|---|---|
| Kafka and Kafka Connect | Kafka Connect 3.6 or later for replays through the offsets API. Amazon MSK, Confluent or self-managed |
| Neo4j | Enterprise Edition 5.26 LTS, 2025.x or 2026.x. GDS plugin for impact analysis |
| Neo4j Connector for Kafka | 6.1.0 |
| Query tool | your existing Neo4j Enterprise Studio, connected to the Neo4j deployment (no Studio configuration needed). Neo4j Desktop works too |
| Producers | Airflow 2.7+ / 3.x with the OpenLineage provider, dbt Core with `openlineage-dbt`, Spark 3.x with `openlineage-spark` |
| Scripts | Python 3.10+, `cypher-shell`, the Kafka CLI tools, `curl` |

## The graph

![Graph model](docs/images/lineage_runs_data_model.png)

Two layers share the same `Table` and `Job` nodes:

* **Reference lineage**: `Table`, `Column`, `Job`, `JobVersion`, with
  `(:Table)-[:FEEDS]->(:Table)` and `(:Column)-[:FEEDS]->(:Column)`. It shows what depends on what
  today. Impact analysis and GDS use it.
* **Run lineage**: `Run` and `TableVersion`. It shows what actually ran: which code version
  (`EXECUTED`), which data each run `READ` and `WROTE`, row counts, test results, errors, and the
  Airflow → dbt/Spark run tree (`PARENT`).

| Event | Becomes |
|---|---|
| RunEvent `START`, `RUNNING` | job, code version, run, datasets, column lineage, parent run |
| RunEvent `COMPLETE` | the same, plus `READ` and `WROTE` with a new version of each output |
| RunEvent `FAIL`, `ABORT` | the same as COMPLETE but no new versions; error message and stack trace on the run |
| RunEvent `OTHER` | run metadata |
| JobEvent | declared lineage with no run: stored procedures, dashboards, anything that cannot emit events |
| DatasetEvent | table metadata only: schema, docs, owners, lifecycle (for example `DROP`) |

The sink is idempotent: replaying the topic rebuilds the same graph. It tolerates events out of
order: a late START never overwrites a COMPLETE. It needs no APOC.
[docs/data-model.md](docs/data-model.md) has every property and the design decisions.

## Querying

The repository comes with two sets of ready-to-run Cypher queries.

**[Lineage queries](docs/lineage-queries.md)** answer questions about one table, column or job:
* **Find a table**: search by name, and see what is in the graph for each platform.
* **Table lineage**: what feeds a table and what it feeds, at any distance and across platforms.
* **Column lineage**: where a column's values come from, where they go (for example, how far
  personal data spreads), and what breaks if the column changes.
* **Jobs**: what a job reads and writes, which jobs write a table, and how a job's code changed.
* **Runs**: what actually ran. Failed runs and the tables they leave stale, where a table's current
  data came from, stale tables, row counts, dbt test results and the slowest jobs.
* **Governance**: tables with no owner or description, dropped tables that are still used, lineage
  from jobs that stopped running, and tables with no lineage.

**[Impact analysis with Graph Data Science](docs/gds-impact-analysis.md)** scores every table at
once:
* which tables would hurt most if they broke (blast radius and criticality)
* bottlenecks and single points of failure
* what to rebuild, and in what order, after an incident
* the slowest chain of jobs behind a report
* groups of tables with no lineage between them, and how far sensitive columns travel

[Step 6](docs/6-query-tools.md) shows how to run and save them in the Query workbench, and
[data-model.md](docs/data-model.md) explains every node, relationship and property. The example
names in the queries (`bank-dw`, `dw.marts.mart_customer_360`...) come from the
[sample events](sample-events/), and the test suite runs every query against them.

## Repository layout

```
docs/                       steps 1-7, data model, lineage queries, GDS impact analysis
kafka-connect/
  openlineage-sink.cypher   the sink: one Cypher statement for every OpenLineage event type
  register_connector.py     creates or updates the connector (or prints its config)
  create-topics.sh          the OpenLineage and DLQ topics
  connect-distributed.properties, Dockerfile    reference worker config and image
neo4j/
  database-and-users.cypher the lineage database, roles, the connector user
  schema.cypher             constraints and indexes
  namespace-aliases.cypher  map different spellings of a data source to one namespace
  maintenance.cypher        run-history retention, to schedule daily
  test-database.cypher      the lineagetest database for verification and tests
producers/
  airflow/                  reference DAG (Python job → SQL task → dbt) and its SQL
  dbt/                      openlineage.yml, profiles.yml (Redshift)
  spark/                    spark-defaults.conf, streaming example (Kafka → ClickHouse)
  python/                   lineage.py helper, S3 → Redshift ingest, declared lineage (JobEvents)
scripts/
  publish_events.py         publish event files to Kafka, keyed like OpenLineage clients
  replay.sh                 rebuild the graph from the topic
sample-events/              synthetic events: one per event type, and a full example pipeline
tests/                      pytest suite: sink behaviour, spec validation, every documented query
```

## Versions tested

| Component | Version |
|---|---|
| OpenLineage (Python client, dbt-ol, Spark listener) | 1.55.0 |
| Neo4j Enterprise / GDS | 2026.10.1 / 2026.10.1 (the sink also tested on 5.26 LTS) |
| Neo4j Connector for Kafka | 6.1.0 |
| Kafka / Kafka Connect | 4.3.2 |
| Neo4j Enterprise Studio | 2026.10.29 |
| Airflow | 3.4.0, OpenLineage provider 2.21.0 |
| dbt | dbt-core 1.12 |
| Spark | 3.5 (Scala 2.12) |

All data in this repository is synthetic. Table names, customers, hosts and accounts are invented.
The files contain placeholders where your environment's values and secrets go.

## Limitations

Observed with the versions above.

### 1. Limitation of Kafka Connect: it cannot parse SQL

Kafka Connect loads each OpenLineage event as it is. It cannot parse SQL.

That matters for dbt models and Airflow SQL tasks. Their events say which input columns each output
column is computed from (`FEEDS` edges). They do not list the columns the query uses to choose
rows: JOIN keys, WHERE filters and GROUP BY keys. Those columns are only in the SQL text the events
carry, so these jobs get no `(:Column)-[:INFLUENCES]->(:Table)` edges. As a result,
[query 3.3](docs/lineage-queries.md#33-columns-that-decide-which-rows-a-table-gets-join-filter-group-by)
returns nothing for them, and the
[column change impact (3.4)](docs/lineage-queries.md#34-impact-of-changing-or-dropping-a-column)
misses JOIN and filter columns that are not also selected. Table-level lineage and the GDS impact
analysis are not affected. Spark jobs already send these edges.

**To overcome it**, add a step between Kafka and Kafka Connect that parses the SQL:

```
producers ──► openlineage.events ──► SQL step (Python or Spark) ──► openlineage.events.enriched ──► Kafka Connect ──► Neo4j
```

Run it as Python code (an AWS Lambda function triggered by the topic, or any Python Kafka consumer)
or as a Spark Structured Streaming job (without the OpenLineage listener, so that it does not report
lineage about itself). For each event, the step:

1. Looks for outputs whose column lineage has no `dataset` entries, in jobs that have a `sql` facet.
   Other events pass through unchanged.
2. Parses the SQL in the Redshift dialect with a parser that resolves table aliases and CTEs, such
   as [sqlglot](https://github.com/tobymao/sqlglot).
3. Collects the columns used in JOIN, WHERE, GROUP BY, HAVING, ORDER BY, window and CASE clauses,
   and matches each one's table to an entry in the event's `inputs`, so that the names are exactly
   the ones the producer used.
4. Adds those columns to the output's `columnLineage.dataset`, and leaves `fields` alone:
   ```json
   {"namespace": "redshift://bank-dw.ap-southeast-1:5439", "name": "dw.raw.accounts", "field": "status",
    "transformations": [{"type": "INDIRECT", "subtype": "FILTER"}]}
   ```
5. Publishes the event to the enriched topic with its original Kafka key, so that each job's events
   stay in order. If the SQL does not parse, it publishes the event unchanged.

Then point the connector at the enriched topic (`OPENLINEAGE_TOPIC` in
[`register_connector.py`](kafka-connect/register_connector.py)). The producers, the sink Cypher and
the queries do not change. Change the original event rather than sending a second one: a second
event carrying only `dataset` would replace the job's `FEEDS` edges.

### 2. Column transformations are not classified

dbt and Airflow SQL report every column edge as `DIRECT`, with no subtype. So
`md5(national_id) AS national_id_hash` looks like a plain copy, and `masking` is `false`. Spark
labels aggregations and its `INFLUENCES` edges `DIRECT/IDENTITY`. Do not use lineage alone to prove
that personal data is masked: combine it with column classification
([GDS section 9](docs/gds-impact-analysis.md#9-column-level-how-far-does-sensitive-data-travel)).
The SQL step above can also set the subtypes.

### 3. Jobs that send no events are not in the graph

The graph only has jobs that send OpenLineage events. Airflow's generic operators (`BashOperator`,
`PythonOperator`...) report the task but no datasets. Either the job they run sends its own events
with the [Python helper](producers/python/), or the task declares `inlets` and `outlets`
([details](docs/4-producers.md#airflow)).

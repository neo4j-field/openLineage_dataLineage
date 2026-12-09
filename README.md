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

| Step | | Who |
|---|---|---|
| 1 | [Kafka: topics, ACLs, client security](docs/1-kafka.md) | Kafka team |
| 2 | [Neo4j: database, roles, schema, GDS](docs/2-neo4j.md) | Neo4j DBA |
| 3 | [Kafka Connect: install the connector and register the sink](docs/3-kafka-connect.md) | Kafka / platform team |
| 4 | [Producers: Airflow, dbt, Spark, Python jobs](docs/4-producers.md) | data engineering |
| 5 | [Verify: send sample events end to end, run the tests](docs/5-verify.md) | platform team |
| 6 | [Query: the Enterprise Studio Query workbench](docs/6-query-tools.md) | everyone |

Then:
* [operations.md](docs/operations.md): monitoring, errors and the DLQ, replays, retention, upgrades
* [limitations.md](docs/limitations.md): what the integrations do not report, and how to close the
  JOIN/FILTER column gap with an enrichment step (AWS Lambda or Spark Structured Streaming)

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

Everything upstream and downstream of a table, at any distance:

```cypher
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.raw.card_txn_daily' AS name
MATCH (t:Table {namespace: ns, name: name})
CALL (t) {
  MATCH p = SHORTEST 1 (up:Table)-[:FEEDS]->{1,20}(t)
  RETURN 'upstream' AS direction, up AS other, length(p) AS hops
  UNION
  MATCH p = SHORTEST 1 (t)-[:FEEDS]->{1,20}(down:Table)
  RETURN 'downstream' AS direction, down AS other, length(p) AS hops
}
RETURN direction, hops, other.platform AS platform, other.name AS table
ORDER BY direction DESC, hops, table
```

* [docs/lineage-queries.md](docs/lineage-queries.md): search; upstream and downstream; cross-platform
  paths; column lineage and personal-data propagation; the impact of a column change; job versions;
  run trees; failed runs and the tables they leave stale; provenance, freshness, row counts, dbt
  test results; governance checks
* [docs/gds-impact-analysis.md](docs/gds-impact-analysis.md): blast radius, criticality ranking
  (PageRank), bottlenecks, single points of failure, rebuild order after an incident, critical path
  by runtime, lineage islands, how far sensitive columns travel
* [docs/6-query-tools.md](docs/6-query-tools.md): running them in the Query workbench, parameters, a starter set of saved queries

The example names (`bank-dw`, `dw.marts.mart_customer_360`...) come from the
[sample events](sample-events/). Every query in the docs runs against them in the test suite.

## Redshift and ClickHouse

None needs a different pipeline:

1. **dbt on Redshift.** dbt-ol names Redshift tables after the endpoint host in `profiles.yml`
   (`redshift://bank-dw.c1a2b3c4d5e6.ap-southeast-1.redshift.amazonaws.com:5439`). Airflow, Spark and
   the OpenLineage spec use `redshift://bank-dw.ap-southeast-1:5439`. The sink rewrites the endpoint
   form automatically and lower-cases Redshift names, so dbt lineage connects to everything else.
2. **Spark streaming into ClickHouse.** Writing with `foreachBatch` + JDBC splits the lineage in
   two. The streaming job declares its end-to-end lineage with a JobEvent, which restores
   Kafka → ClickHouse ([details](docs/4-producers.md#streaming-into-clickhouse)).
3. **Streaming run volume.** Spark reports one run per micro-batch.
   [`neo4j/maintenance.cypher`](neo4j/maintenance.cypher) caps run history.

**Main limitation:** dbt-ol and Airflow's SQL lineage do not report the columns used in JOINs,
WHERE filters and GROUP BYs, so dbt models and Airflow SQL tasks get no
`(:Column)-[:INFLUENCES]->(:Table)` edges. An enrichment step between Kafka and the sink can add
them from the SQL the events already carry ([details](docs/limitations.md)).

## Repository layout

```
docs/                       setup steps 1-6, operations, limitations, data model, queries, GDS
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

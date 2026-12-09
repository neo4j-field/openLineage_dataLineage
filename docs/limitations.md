# Limitations

The pipeline loads everything the OpenLineage integrations send, for every event type. The gaps
below come from what the integrations send (or do not send), not from Kafka Connect or the sink.
Each one says what is affected and what you can do. Observed with OpenLineage 1.55.0, Airflow 3.4.0
(OpenLineage provider 2.21.0), dbt-core 1.12 and Spark 3.5.

| # | Limitation | Affects |
|---|---|---|
| 1 | [dbt and Airflow SQL send no JOIN, FILTER or GROUP BY columns](#1-join-filter-and-group-by-columns-no-influences-edges) | `INFLUENCES` edges for dbt models and Airflow SQL tasks |
| 2 | [Transformation types are missing or coarse](#2-transformation-types-are-missing-or-coarse) | `FEEDS.subtype` and `masking` on column edges |
| 3 | [Some row counts are not sent](#3-row-counts) | `READ.rowCount`, and `WROTE.rowCount` for dbt views |
| 4 | [Producer-specific behaviour](#4-producer-specific-behaviour) | job namespaces, nominal times, Spark `foreachBatch`, streaming run volume, generic Airflow operators |
| 5 | [Pipeline behaviour](#5-pipeline-behaviour) | what goes to the DLQ, alternative dataset names |

---

## 1. JOIN, FILTER and GROUP BY columns: no INFLUENCES edges

The OpenLineage `columnLineage` facet has two parts, and the sink writes each one differently:

* `fields`: the input columns each output column is computed from. The sink writes them as
  `(:Column)-[:FEEDS]->(:Column)`.
* `dataset`: input columns that decide **which rows** the output gets without being copied into
  it, such as JOIN keys, WHERE filters and GROUP BY keys. The sink writes them as
  `(:Column)-[:INFLUENCES]->(:Table)`.

What each producer sends:

| Producer | `fields` | `dataset` (JOIN, FILTER, GROUP BY...) | `INFLUENCES` in Neo4j |
|---|---|---|---|
| dbt-ol | yes, without transformation types | always empty | none |
| Airflow SQL operators | yes, without transformation types | always empty | none |
| Spark (DataFrame API) | yes | yes, but labelled `DIRECT/IDENTITY` instead of `INDIRECT/JOIN`, `INDIRECT/GROUP_BY`... | yes, with unreliable `subtypes` |
| Python helper and other hand-written events | what you send | what you send | yes |

So for dbt models and Airflow SQL tasks, the graph shows where each column's values come from, but
not which columns decide the rows. In the [example pipeline](../sample-events/), `mart_customer_360`
joins three tables on `customer_id` and filters on `txn_date`, and `build_customer_segments` filters
on `accounts.status`. Neither has `INFLUENCES` edges. As a result:

* [Query 3.3](lineage-queries.md#33-columns-that-decide-which-rows-a-table-gets-join-filter-group-by)
  returns nothing for these tables.
* [Column change impact (3.4)](lineage-queries.md#34-impact-of-changing-or-dropping-a-column) misses
  JOIN and filter columns that are not also selected, such as `accounts.status`.
* Table-level lineage and the [GDS impact analysis](gds-impact-analysis.md) are not affected,
  because they use table-level `FEEDS`.

### Closing the gap: enrich the events from their SQL

Both producers already put the SQL they ran in the job's `sql` facet. dbt-ol sends the compiled SQL
and its dialect. An enrichment step between Kafka and the sink can parse that SQL and fill in
`dataset` before the connector sees the event:

```
producers ──► openlineage.events ──► enrichment ──► openlineage.events.enriched ──► Neo4j sink connector
```

Kafka cannot do this by itself. Kafka Connect's built-in transforms only add, rename, mask, cast or
route fields, and none of them can parse SQL. Two ways to run the enrichment:

* **AWS Lambda (Python)**, triggered by an event source mapping on `openlineage.events` (Amazon MSK
  or self-managed Kafka). It publishes every event, enriched or passed through, to the enriched
  topic with a Kafka client.
* **Spark Structured Streaming** (PySpark): read `openlineage.events`, enrich the value in a Python
  UDF, and write to the enriched topic, with a checkpoint location. Run this job without the
  OpenLineage listener, so that it does not report lineage about itself.

Either way, the enrichment does the following:

1. Pass every event through unchanged, unless an output has a `columnLineage` facet with an empty or
   missing `dataset` and the job has a `sql` facet.
2. Parse the SQL with a parser that resolves table aliases and CTEs back to real tables, such as
   [sqlglot](https://github.com/tobymao/sqlglot), in the warehouse's dialect (Redshift). dbt-ol
   sends the dialect in the `sql` facet. Airflow does not, so set it per connection.
3. Collect the columns used in JOIN conditions, WHERE, GROUP BY, HAVING or QUALIFY, ORDER BY,
   window `PARTITION BY` / `ORDER BY`, and CASE conditions, and resolve each to its source table.
4. Match each source table to an entry in the event's `inputs`, so the namespace and name are
   exactly the ones the producer used. Skip columns that cannot be resolved.
5. Add one entry per column to that output's `columnLineage.dataset`, and leave `fields` alone. The
   subtypes are `JOIN`, `GROUP_BY`, `FILTER`, `SORT`, `WINDOW` and `CONDITIONAL`:

   ```json
   "dataset": [
     {"namespace": "redshift://bank-dw.ap-southeast-1:5439", "name": "dw.raw.accounts", "field": "status",
      "transformations": [{"type": "INDIRECT", "subtype": "FILTER"}]},
     {"namespace": "redshift://bank-dw.ap-southeast-1:5439", "name": "dw.raw.accounts", "field": "customer_id",
      "transformations": [{"type": "INDIRECT", "subtype": "JOIN"}]}
   ]
   ```

6. Publish the event to the enriched topic **with its original Kafka key**, so that each job's
   events stay in order. If the SQL does not parse, publish the event unchanged: an event without
   `INFLUENCES` edges is better than a lost event.
7. Point the connector's `topics` at the enriched topic (`OPENLINEAGE_TOPIC` in
   `register_connector.py`). The producers, the sink Cypher and the queries do not change.

Enrich the original event; don't publish a second one beside it. Each new column lineage report for
an output replaces the job's earlier column edges into that output, so a separate event carrying
only `dataset` would delete the job's `FEEDS` edges. Duplicates are harmless: the sink is
idempotent, so Lambda retries and Spark's at-least-once Kafka writes give the same graph.

The sink side already works: [`test_transformation_types_and_masking`](../tests/test_sink.py) sends
`dataset` entries and checks the `INFLUENCES` edges they create. Spark's events cannot be fixed
this way, because DataFrame jobs carry no SQL text. Treat `INFLUENCES` subtypes from Spark as "some
JOIN, FILTER or GROUP BY".

---

## 2. Transformation types are missing or coarse

* **dbt and Airflow SQL** report every column edge as `DIRECT` with no subtype, and nothing for
  `COUNT(*)`. `md5(national_id) as national_id_hash` is a plain `DIRECT` edge, so `masking` is
  `false`.
* **Spark JDBC** reports `SUM(amount) AS total_amount` as `DIRECT/IDENTITY`, not `AGGREGATION`.

Do not rely on lineage alone to prove that personal data is masked. Combine it with column
classification ([GDS section 9](gds-impact-analysis.md#9-column-level-how-far-does-sensitive-data-travel)).
The enrichment above can also set subtypes from the parsed SQL.

## 3. Row counts

* `READ.rowCount` (rows a run read) is not sent by any of these producers.
* `WROTE.rowCount` is sent by dbt for tables but not for views, by Spark, and by the Python helper
  (`run.output_statistics`). Airflow SQL tasks do not send it.

## 4. Producer-specific behaviour

* **Airflow `nominalTime`** is sent for scheduled DAG runs, not for manually triggered ones.
* **Generic Airflow operators** (`BashOperator`, `PythonOperator`...) report no datasets. The job
  they launch must emit its own events, or the task must declare `inlets` / `outlets`.
* **Airflow 3 and job code**: a task that uses openlineage-python's Kafka transport from Airflow's
  own interpreter fails. Run job code from a separate virtualenv or image ([details](4-producers.md#airflow)).
* **dbt-ol's invocation job** (`dbt-run-<project>`) lands in the parent's namespace (for example
  `bank-airflow`) when a parent is set. The model jobs stay in `OPENLINEAGE_NAMESPACE`.
* **dbt events** are sent when the dbt command finishes, so a long `dbt build` shows up in Neo4j at
  the end, with the real node times.
* **Spark `foreachBatch`** splits the lineage between the streaming query and each batch write. The
  job must declare its end-to-end lineage with a JobEvent ([details](4-producers.md#streaming-into-clickhouse)).
* **Spark streaming** reports one run per micro-batch. Schedule `neo4j/maintenance.cypher`
  ([operations](operations.md#retention)).

## 5. Pipeline behaviour

* **Only conversion errors go to the DLQ.** A record that is not valid JSON goes to the DLQ. A Neo4j
  error stops the connector task instead, so that no event is skipped silently
  ([operations](operations.md#errors-and-the-dead-letter-queue)).
* **`symlinks` are stored, not followed.** A dataset's `symlinks` facet (for example a Glue table
  name for an S3 path) is saved on `Table.symlinks`, but identity is always `namespace` + `name`. Use
  a namespace alias, or post-process, if two names must become one table.
* **Namespace spellings.** Two tools that spell one data source differently produce two tables
  until you add a [namespace alias](2-neo4j.md#23-namespace-aliases-optional). The Redshift
  endpoint form is handled automatically.

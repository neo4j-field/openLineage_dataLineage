# Lineage queries

Cypher for the questions people ask of a lineage graph. The model is described in
[data-model.md](data-model.md).

**How to run them.** In the Enterprise Studio Query workbench, select the `lineage` database
([step 6](6-query-tools.md)) and paste the query. Queries that start with
`WITH '...' AS ns, '...' AS name` take their input there: change the values to your table. For
queries you rerun, use parameters (`$ns`, `$name`) and save them in the Query tool.

**Example names.** Every name below comes from the [sample events](../sample-events/), and
`tests/test_docs_queries.py` runs every block in this file against them. Load the sample events
into `lineagetest` ([step 5](5-verify.md)) to try the queries as written, then replace the names
with your own.

**Table identity.** A table is `namespace` + `name`, as the OpenLineage naming spec defines them:

| Platform | namespace | name |
|---|---|---|
| Redshift | `redshift://bank-dw.ap-southeast-1:5439` | `dw.marts.mart_customer_360` |
| ClickHouse | `clickhouse://bank-clickhouse:8123` | `analytics.card_transactions_rt` |
| Kafka | `kafka://bank-kafka:9092` | `core.card-transactions` |
| S3 | `s3://bank-landing-zone` | `core_banking/customers.csv` |
| BI dashboard (declared) | `superset://bank-superset` | `dashboards/customer_360` |

The `(:Table)-[:FEEDS]->(:Table)` edges hold today's table lineage, one edge per job. Column
lineage uses `(:Column)-[:FEEDS]->(:Column)`. Always include the `:Table` or `:Column` label so the
two levels do not mix.

---

## 1. Find a table

### 1.1 Search by name (full-text index)

```cypher
CALL db.index.fulltext.queryNodes('lineage_search', 'customer*') YIELD node, score
RETURN labels(node)[0] AS kind, node.namespace AS namespace,
       coalesce(node.table + '.', '') + node.name AS name, score
ORDER BY score DESC
LIMIT 20
```

### 1.2 What is in the graph, per platform

```cypher
MATCH (t:Table)
RETURN t.platform AS platform, count(*) AS tables,
       count { (t)-[:FEEDS]->(:Table) } > 0 AS hasDownstream
ORDER BY platform
```

---

## 2. Table lineage: upstream and downstream

### 2.1 Direct upstream and downstream tables, with the job in between

```cypher
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.marts.mart_customer_360' AS name
MATCH (t:Table {namespace: ns, name: name})
CALL (t) {
  MATCH (up:Table)-[f:FEEDS]->(t)
  RETURN 'upstream' AS direction, up AS other, f.job AS job
  UNION
  MATCH (t)-[f:FEEDS]->(down:Table)
  RETURN 'downstream' AS direction, down AS other, f.job AS job
}
RETURN direction, other.platform AS platform, other.name AS table, job
ORDER BY direction DESC, table
```

### 2.2 Everything upstream and downstream, at any distance

The question "if this table changes, what is affected, and where does it get its data from?" is
answered with `SHORTEST 1`. It returns each reachable table once, with its distance, and stays fast
on large graphs because it does not enumerate every path.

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

In the sample lineage, `dw.raw.card_txn_daily` has the Kafka topic and ClickHouse upstream, and
the dbt marts, a declared stored procedure and a BI dashboard downstream.

### 2.3 The lineage as a graph

Return paths instead of rows to draw the lineage around a table in the Graph view:

```cypher
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.marts.mart_customer_360' AS name
MATCH (t:Table {namespace: ns, name: name})
MATCH p = (:Table)-[:FEEDS]->{1,10}(t)
RETURN p
UNION
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.marts.mart_customer_360' AS name
MATCH (t:Table {namespace: ns, name: name})
MATCH p = (t)-[:FEEDS]->{1,10}(:Table)
RETURN p
```

### 2.4 Upstream with the jobs as nodes

`FEEDS` hides the jobs inside an edge property. To see them as nodes, walk the reference layer:
table → `INPUT_TO` → current `JobVersion` → `OUTPUTS` → table.

```cypher
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.marts.mart_card_spend_monthly' AS name
MATCH (t:Table {namespace: ns, name: name})
MATCH p = ((:Table)-[:INPUT_TO]->(:JobVersion {current: true})-[:OUTPUTS]->(:Table)){1,10}(t)
RETURN p
```

### 2.5 Lineage that crosses platforms

Every path that starts on one platform and ends on another. In the sample: Kafka → ClickHouse →
Redshift → dashboard.

```cypher
MATCH p = (src:Table)-[:FEEDS]->{1,10}(dst:Table)
WHERE NOT EXISTS { (:Table)-[:FEEDS]->(src) }
  AND NOT EXISTS { (dst)-[:FEEDS]->(:Table) }
  AND src.platform <> dst.platform
RETURN [n IN nodes(p) | n.platform + ':' + n.name] AS path
ORDER BY size(path) DESC
LIMIT 10
```

### 2.6 Sources and end points

Tables with no upstream (where data enters) and tables with no downstream (what gets consumed):

```cypher
MATCH (t:Table)
WHERE t.lifecycleState IS NULL OR t.lifecycleState <> 'DROP'
WITH t,
     EXISTS { (:Table)-[:FEEDS]->(t) } AS hasUpstream,
     EXISTS { (t)-[:FEEDS]->(:Table) } AS hasDownstream
WHERE hasUpstream <> hasDownstream
RETURN CASE WHEN hasDownstream THEN 'source' ELSE 'end point' END AS role,
       t.platform AS platform, t.name AS table
ORDER BY role DESC, platform, table
```

---

## 3. Column lineage

### 3.1 Where does a column come from?

All upstream columns, at any distance, with how each step transforms the data:

```cypher
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.marts.mart_customer_360' AS tbl, 'total_balance' AS col
MATCH (c:Column {namespace: ns, table: tbl, name: col})
MATCH p = (src:Column)-[:FEEDS]->{1,20}(c)
RETURN [n IN nodes(p) | n.table + '.' + n.name] AS columns,
       [r IN relationships(p) | r.type + coalesce('/' + r.subtype, '')] AS transformations
ORDER BY size(columns) DESC
```

### 3.2 Where does a column go? (PII propagation)

Every column computed from `national_id`, and whether any step masks it. In the sample, dbt hashes
the column with `md5()`, but dbt-ol does not report transformation subtypes, so `masked` is `false`
([limitations](limitations.md#2-transformation-types-are-missing-or-coarse)).

```cypher
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.raw.customers' AS tbl, 'national_id' AS col
MATCH (c:Column {namespace: ns, table: tbl, name: col})
MATCH p = (c)-[:FEEDS]->{1,20}(target:Column)
RETURN target.table AS table, target.name AS column, length(p) AS hops,
       any(r IN relationships(p) WHERE r.masking) AS masked,
       [r IN relationships(p) | split(r.job, '/')[1]] AS jobs
ORDER BY hops, table
```

### 3.3 Columns that decide which rows a table gets (JOIN, FILTER, GROUP BY)

These dependencies do not copy a value into a column, so they live on
`(:Column)-[:INFLUENCES]->(:Table)`. Only producers that send dataset-level column lineage create
these edges: Spark and hand-written events do; dbt-ol and Airflow SQL lineage do not. For dbt and
Airflow SQL tables this query returns nothing unless the events are enriched from their SQL (see
[limitations](limitations.md#1-join-filter-and-group-by-columns-no-influences-edges)).

```cypher
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.core.loan_book' AS name
MATCH (c:Column)-[i:INFLUENCES]->(t:Table {namespace: ns, name: name})
RETURN c.table AS sourceTable, c.name AS column, i.subtypes AS how, i.job AS job
ORDER BY sourceTable, column
```

### 3.4 Impact of changing or dropping a column

Downstream columns and tables, including tables that only filter or join on it:

```cypher
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.raw.card_txn_daily' AS tbl, 'customer_id' AS col
MATCH (c:Column {namespace: ns, table: tbl, name: col})
CALL (c) {
  MATCH p = (c)-[:FEEDS]->{1,20}(d:Column)
  RETURN d.table AS affectedTable, d.name AS affectedColumn, ['VALUE'] AS dependency, min(length(p)) AS hops
  UNION
  MATCH p = (c)-[:FEEDS]->{0,20}(:Column)-[i:INFLUENCES]->(t:Table)
  RETURN t.name AS affectedTable, null AS affectedColumn, i.subtypes AS dependency, min(length(p)) AS hops
}
RETURN affectedTable, affectedColumn, dependency, hops
ORDER BY hops, affectedTable, affectedColumn
```

---

## 4. Jobs and their versions

### 4.1 What a job reads and writes today

```cypher
MATCH (j:Job {namespace: 'bank-spark', name: 'card_txn_daily_batch.execute_save_into_data_source_command.raw_card_txn_daily'})
      -[:HAS_VERSION]->(v:JobVersion {current: true})
RETURN j.namespace + '/' + j.name AS job, v.version AS version,
       [(i:Table)-[:INPUT_TO]->(v) | i.platform + ':' + i.name] AS reads,
       [(v)-[:OUTPUTS]->(o:Table) | o.platform + ':' + o.name] AS writes
```

### 4.2 Who writes a table?

Every job that writes to it, current or not. More than one current writer often means a problem.

```cypher
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.raw.customers' AS name
MATCH (j:Job)-[:HAS_VERSION]->(v:JobVersion)-[:OUTPUTS]->(t:Table {namespace: ns, name: name})
RETURN j.namespace AS namespace, j.name AS job, j.integration AS tool,
       v.version AS version, v.current AS current, v.valid_from AS since
ORDER BY current DESC, namespace, job
```

### 4.3 Code change history of a job

A new version appears when a job's SQL, source code or git version changes, or, for jobs that
report none of these, when its inputs or outputs change.

```cypher
MATCH (j:Job)-[:HAS_VERSION]->(v:JobVersion)
WHERE j.namespace = 'bank-dbt'
RETURN j.name AS job, v.version AS version, v.current AS current,
       v.valid_from AS validFrom, v.valid_to AS validTo,
       count { (r:Run)-[:EXECUTED]->(v) } AS runs,
       left(v.sql, 80) AS sql
ORDER BY job, version
```

---

## 5. Runs: what actually happened

### 5.1 The latest run of every job

```cypher
MATCH (r:Run)
WITH r.jobNamespace AS namespace, r.jobName AS job, r ORDER BY r.last_event_at DESC
WITH namespace, job, collect(r)[0] AS last, count(*) AS runs
RETURN namespace, job, runs, last.state AS lastState, last.started_at AS started,
       duration.between(last.started_at, last.ended_at).seconds AS seconds
ORDER BY namespace, job
```

### 5.2 Failed runs and the tables they leave stale

A failed run wrote nothing, so its outputs and everything downstream still hold the previous data.

```cypher
MATCH (r:Run)-[:EXECUTED]->(v:JobVersion)-[:OUTPUTS]->(out:Table)
WHERE r.state IN ['FAIL', 'ABORT']
OPTIONAL MATCH (out)-[:FEEDS]->{1,20}(downstream:Table)
RETURN r.jobNamespace + '/' + r.jobName AS job, r.ended_at AS failedAt, r.errorMessage AS error,
       out.name AS notRefreshed, collect(DISTINCT downstream.name) AS alsoStale
ORDER BY failedAt DESC
```

### 5.3 One orchestration run as a tree

Every run started by an Airflow DAG run, at any depth (task → dbt invocation → model), with
state and duration:

```cypher
MATCH (dag:Run {jobNamespace: 'bank-airflow', jobName: 'bank_daily_pipeline'})
WITH dag ORDER BY dag.started_at DESC LIMIT 1
MATCH p = (child:Run)-[:PARENT]->+(dag)
RETURN length(p) AS depth, child.jobNamespace AS namespace, child.jobName AS job, child.state AS state,
       duration.between(child.started_at, child.ended_at).milliseconds AS ms
ORDER BY depth, namespace, job
```

`rootRunId` holds the top of the tree on every run, so "all runs of this DAG run" is also
`MATCH (r:Run {rootRunId: $dagRunId})`.

### 5.4 Provenance of a table's current data

Which run produced the latest version of a table, and which versions of its inputs that run read,
two levels deep:

```cypher
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.marts.mart_customer_360' AS name
MATCH (t:Table {namespace: ns, name: name})<-[:VERSION_OF]-(v:TableVersion)<-[:WROTE]-(r:Run)
WITH v, r ORDER BY v.created_at DESC LIMIT 1
MATCH (r)-[:READ]->(iv:TableVersion)-[:VERSION_OF]->(it:Table)
OPTIONAL MATCH (iv)<-[:WROTE]-(ir:Run)-[:READ]->(iiv:TableVersion)-[:VERSION_OF]->(iit:Table)
RETURN r.jobName AS producedBy, r.ended_at AS at,
       it.name AS input, iv.created_at AS inputVersionFrom, ir.jobName AS inputProducedBy,
       collect(iit.name) AS inputsOfInput
ORDER BY input
```

### 5.5 Freshness: tables older than their upstream

A table is out of date when an upstream table changed after it was last written:

<!-- test: may be empty -->
```cypher
MATCH (up:Table)-[:FEEDS]->(t:Table)
WHERE up.last_modified_at > t.last_modified_at
RETURN t.name AS table, t.last_modified_at AS lastWritten,
       collect(up.name + ' @ ' + toString(up.last_modified_at)) AS newerUpstream
ORDER BY table
```

An empty result means everything is up to date. A typical hit: a Spark batch reloads a raw table
after the nightly dbt build, so the dbt models built from it are stale until the next build.

### 5.6 Row counts over time

```cypher
WITH 'redshift://bank-dw.ap-southeast-1:5439' AS ns, 'dw.raw.card_txn_daily' AS name
MATCH (t:Table {namespace: ns, name: name})<-[:VERSION_OF]-(v:TableVersion)<-[w:WROTE]-(r:Run)
RETURN v.created_at AS writtenAt, r.jobName AS job, w.rowCount AS rows
ORDER BY writtenAt DESC
LIMIT 30
```

### 5.7 Data quality results (dbt tests)

dbt-ol attaches test results to the datasets a test run reads, and the sink stores them on `READ`:

```cypher
MATCH (r:Run)-[rd:READ]->(:TableVersion)-[:VERSION_OF]->(t:Table)
WHERE rd.assertionsPassed IS NOT NULL OR size(rd.assertionsFailed) > 0
WITH t, r, rd ORDER BY r.ended_at DESC
WITH t, collect(rd)[0] AS latest, collect(r)[0] AS run
RETURN t.name AS table, latest.assertionsPassed AS passed, latest.assertionsFailed AS failed,
       run.ended_at AS testedAt
ORDER BY table
```

### 5.8 Slowest jobs

```cypher
MATCH (r:Run)
WHERE r.state = 'COMPLETE' AND r.started_at IS NOT NULL AND r.ended_at IS NOT NULL
WITH r.jobNamespace + '/' + r.jobName AS job,
     avg(duration.between(r.started_at, r.ended_at).milliseconds) AS avgMs, count(*) AS runs
RETURN job, runs, round(avgMs) AS avgMs
ORDER BY avgMs DESC
LIMIT 10
```

---

## 6. Governance checks

### 6.1 Tables with no owner or description

```cypher
MATCH (t:Table)
WHERE (t.owners IS NULL OR size(t.owners) = 0 OR t.description IS NULL)
  AND (t.lifecycleState IS NULL OR t.lifecycleState <> 'DROP')
RETURN t.platform AS platform, t.name AS table, t.owners AS owners, t.description IS NOT NULL AS described
ORDER BY platform, table
```

### 6.2 Dropped tables that something still depends on

<!-- test: may be empty -->
```cypher
MATCH (t:Table {lifecycleState: 'DROP'})
OPTIONAL MATCH (t)-[f:FEEDS]->(down:Table)
OPTIONAL MATCH (t)-[:INPUT_TO]->(v:JobVersion {current: true})<-[:HAS_VERSION]-(j:Job)
WITH t, collect(DISTINCT down.name) AS downstream, collect(DISTINCT j.name) AS readers
WHERE size(downstream) > 0 OR size(readers) > 0
RETURN t.namespace AS namespace, t.name AS table, downstream, readers
```

### 6.3 Lineage from jobs that have stopped running

`FEEDS` edges come from each job's latest report. A job that was switched off keeps its last
edges. Treat jobs not seen for a while as candidates to retire:

<!-- test: may be empty -->
```cypher
MATCH (a:Table)-[f:FEEDS]->(b:Table)
MATCH (j:Job) WHERE j.namespace + '/' + j.name = f.job
WITH j, collect(a.name + ' -> ' + b.name) AS edges
WHERE j.last_seen < datetime() - duration('P30D')
RETURN j.namespace AS namespace, j.name AS job, j.last_seen AS lastSeen, edges
ORDER BY lastSeen
```

To remove a retired job's lineage: `MATCH ()-[f:FEEDS|INFLUENCES {job: 'ns/name'}]->() DELETE f`.

### 6.4 Tables with no lineage at all

<!-- test: may be empty -->
```cypher
MATCH (t:Table)
WHERE NOT EXISTS { (t)-[:FEEDS]-(:Table) }
  AND NOT EXISTS { (t)-[:INPUT_TO|OUTPUTS]-() }
RETURN t.platform AS platform, t.name AS table, t.lifecycleState AS lifecycle, t.first_seen AS firstSeen
ORDER BY platform, table
```

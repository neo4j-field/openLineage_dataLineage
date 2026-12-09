# Graph data model

![Reference lineage and run lineage in one graph](images/lineage_runs_data_model.png)

One graph, two layers, sharing the same `Table` and `Job` nodes:

* **Reference lineage** (left, blue) answers *what depends on what*. It is small, current, and
  versioned by code change. Impact analysis, the lineage queries and GDS use it.
* **Run lineage** (right, orange) answers *what actually happened*: which run used which code
  version, which version of each table it read and wrote, how many rows, whether it failed. It
  grows with every run and is pruned by `neo4j/maintenance.cypher`.

Runs never copy lineage edges. A run points at the `JobVersion` it executed and the
`TableVersion`s it read and wrote, and those point at the reference nodes.

Everything below is written by one Cypher statement,
[`kafka-connect/openlineage-sink.cypher`](../kafka-connect/openlineage-sink.cypher), that the Neo4j
Connector for Kafka runs for every event.

## Nodes

| Label | Key (unique constraint) | Main properties | Comes from |
|---|---|---|---|
| `Table` | `namespace`, `name` | `platform`, `description`, `owners`, `datasetType`, `dataSource`, `symlinks`, `lifecycleState` (the last change reported: `CREATE`, `OVERWRITE`, `DROP`...), `first_seen`, `last_seen`, `last_modified_at`, `last_modified_by`; `criticality` when [GDS](gds-impact-analysis.md#3-criticality-ranking-pagerank) writes it | any input, output or DatasetEvent dataset; facets `documentation`, `ownership`, `datasetType`, `dataSource`, `symlinks`, `lifecycleStateChange` |
| `Column` | `namespace`, `table`, `name` | `dataType`, `description`, `ordinal`, `active` | the `schema` facet, and the sources named in `columnLineage` |
| `Job` | `namespace`, `name` | `integration`, `jobType`, `processingType`, `description`, `owners`, `sourceCodeUrl`, `currentVersion`, `producer` | RunEvent and JobEvent `job`; facets `jobType`, `documentation`, `ownership`, `sourceCodeLocation` |
| `JobVersion` | found through `(:Job)-[:HAS_VERSION]->`, by `fingerprint` | `version` (`v1`, `v2`...), `current`, `valid_from`, `valid_to`, `sql`, `sqlDialect`, `gitVersion` | the job's code: `sql`, `sourceCode` or `sourceCodeLocation.version` facet; otherwise its set of inputs and outputs |
| `Run` | `runId` | `state`, `jobNamespace`, `jobName`, `started_at`, `ended_at`, `nominalTime`, `errorMessage`, `stackTrace`, `engine`, `externalId`, `rootRunId` | RunEvent; facets `nominalTime`, `errorMessage`, `processing_engine`, `parent`, and the tool's own ids (dbt `invocation_id`, Spark application id, Airflow DAG run id) |
| `TableVersion` | `namespace`, `name`, `version` | `created_at`, `writtenBy`, `schema`, `baseline` | outputs of a COMPLETE run (version = `version` facet, else the run id); inputs resolve to an existing version |
| `NamespaceAlias` | `alias` | `canonical` | configuration you load (`neo4j/namespace-aliases.cypher`) |

## Relationships

| Relationship | Meaning | Properties |
|---|---|---|
| `(:Table)-[:HAS_COLUMN]->(:Column)` | the table's columns | |
| `(:Column)-[:FEEDS]->(:Column)` | column lineage: the target column is computed from the source column | `job`, `type` (`DIRECT`/`INDIRECT`), `subtype` (`IDENTITY`, `TRANSFORMATION`, `AGGREGATION`...), `subtypes`, `masking`, `jobVersion` |
| `(:Column)-[:INFLUENCES]->(:Table)` | dataset-level dependency: the column decides which rows the table gets (JOIN, FILTER, GROUP BY, SORT...). Not sent by dbt-ol or Airflow SQL lineage ([limitation](limitations.md#1-join-filter-and-group-by-columns-no-influences-edges)) | `job`, `type`, `subtypes`, `masking` |
| `(:Table)-[:FEEDS]->(:Table)` | derived table lineage: one edge per input, output and job, for the job's **current** version | `job`, `jobVersion`, `first_seen`, `last_seen` |
| `(:Job)-[:HAS_VERSION]->(:JobVersion)` | the job's code versions | |
| `(:Table)-[:INPUT_TO]->(:JobVersion)` and `(:JobVersion)-[:OUTPUTS]->(:Table)` | what each version reads and writes (all versions, so history is kept) | `first_seen`, `last_seen` |
| `(:Run)-[:EXECUTED]->(:JobVersion)` | which code version the run executed | |
| `(:Run)-[:READ]->(:TableVersion)` | which version of an input the run saw | `rowCount`, `bytes`, `assertionsPassed`, `assertionsFailed` |
| `(:Run)-[:WROTE]->(:TableVersion)` | the version a completed run produced | `rowCount`, `bytes`, `fileCount` |
| `(:TableVersion)-[:VERSION_OF]->(:Table)` | | |
| `(:Run)-[:PARENT]->(:Run)` | run hierarchy from the `parent` facet: Airflow DAG run → task run → dbt / Spark / Python run | |

`FEEDS` exists at two levels. `(:Table)-[:FEEDS]->(:Table)` is what table-level impact analysis and
GDS traverse. `(:Column)-[:FEEDS]->(:Column)` is the detailed version. Always give the labels in a
pattern so the two levels do not mix.

## Event types → graph

| Event | Writes |
|---|---|
| **RunEvent** START / RUNNING | `Table`, `Column`, `Job`, `JobVersion`, `Run` (state, start time), `PARENT`, reference lineage and column lineage when the event carries them |
| **RunEvent** COMPLETE | the same, plus `READ` (with row counts and data-quality results) and `WROTE` (a new `TableVersion` of each output) |
| **RunEvent** FAIL / ABORT | the same as COMPLETE except no `WROTE`: a failed run produced no version. `errorMessage` and `stackTrace` go on the `Run` |
| **RunEvent** OTHER | run metadata only (some integrations send extra facets this way) |
| **JobEvent** | `Job`, `JobVersion` and reference lineage with no `Run`: declared, design-time lineage for jobs that cannot emit runtime events (stored procedures, BI dashboards, external feeds) |
| **DatasetEvent** | `Table` and `Column` metadata only: schema, description, owners, lifecycle (for example `DROP`) |

## Rules the sink follows

**Identity.** A table is `namespace` + `name` as defined by the
[OpenLineage naming spec](https://openlineage.io/docs/spec/naming), and a job is `namespace` +
`name`. A RunEvent from dbt and a JobEvent about the same model land on the same nodes. Before
writing anything, the sink makes namespaces canonical:

1. an explicit `(:NamespaceAlias {alias, canonical})` wins
2. a Redshift endpoint host `redshift://<cluster>.<id>.<region>.redshift.amazonaws.com:5439` becomes
   `redshift://<cluster>.<region>:5439` (see [producers](4-producers.md#redshift))
3. otherwise the namespace is kept as is

Redshift and Postgres fold unquoted identifiers to lower case, so table and column names on those
platforms are lower-cased too.

**Job versions.** Each job version has a fingerprint. The sink uses the most specific one available:
the SQL text, then the source code, then the git version, then the sorted list of inputs and
outputs. A new fingerprint creates `v2`, `v3` and so on. The job's newest event decides which
version is `current`. Events that carry neither code nor datasets, such as a Spark application
START or an Airflow DAG run, attach to the current version and never create one.

**Current lineage, kept history.** `(:Table)-[:FEEDS]->(:Table)` and the column `FEEDS` /
`INFLUENCES` edges describe each job's current version only. When a job changes, its edges that the
new version no longer reports are deleted, so impact analysis never follows lineage that stopped
existing. The full history stays in `INPUT_TO` / `OUTPUTS` for every `JobVersion`, and in the run
layer.

**Order tolerance and idempotency.** Kafka keeps a job's events in order on one partition, but
replays, retries and producers that send late still happen. So:
* every write is a `MERGE` on a constrained key, and replaying the topic rebuilds the same graph
* a run's state only moves forward (START → RUNNING → COMPLETE/FAIL/ABORT); a late START never
  overwrites COMPLETE
* timestamps keep the minimum (`first_seen`) or maximum (`last_seen`)
* a FAIL or COMPLETE with no START before it still creates the run

**Which version did a run read?** For each input of a finished run, in this order:
1. the version the producer reported (`version` dataset facet: Iceberg / Delta snapshot ids)
2. the newest `TableVersion` written before the run started
3. a `baseline` version: data that existed before lineage was collected

**Null-safe.** A Cypher error stops the connector task, so the query treats every facet as
optional. A value that is not an OpenLineage event (not a JSON object, or with no job or dataset)
is skipped without error.

## Compared with the design diagram

The sink implements the diagram with two small differences:

* The diagram shows an `active` flag on column `FEEDS`. The sink deletes edges the current job
  version no longer reports instead, so impact queries need no `WHERE active` filter. The history is
  kept on the `JobVersion`s. Columns that disappear from a table's schema are kept with
  `active = false`, because other jobs' lineage may still point at them.
* The diagram shows dbt labels (`:Model`, `:Source`, `:Snapshot`) on `Table`. OpenLineage datasets
  do not say what kind of dbt resource they are. dbt-ol puts that on the job instead
  (`Job.jobType` is `MODEL` for a model build and `TEST` for its tests), so filter on the job. If you want table
  labels, add them in a post-processing step, for example
  `MATCH (j:Job {jobType: 'MODEL'})-[:HAS_VERSION]->()-[:OUTPUTS]->(t) SET t:Model`.

## Extending the sink

* **A custom facet.** Read it in the section of the query that owns the node: section 3 for
  `Table`, 4a for `Job`, 4i for `Run`. Use `coalesce(new, existing)`, so an event without the facet
  does not erase the value. For example, if your jobs send a custom dataset facet
  `bank_classification` with a `level` field, add this to the `SET` in section 3:
  `t.classification = coalesce(d.facets.bank_classification.level, t.classification)`.
* **A new label or relationship.** Add a uniqueness constraint to `neo4j/schema.cypher` first,
  then `MERGE` on that key.
* Then add a case to `tests/test_sink.py`, run the tests against `lineagetest`
  ([step 5.6](5-verify.md#56-run-the-test-suite)), re-register the connector with
  `register_connector.py`, and rebuild the existing graph with `scripts/replay.sh` if past events
  should be re-read ([operations](operations.md#replays-and-changes-to-the-sink)).

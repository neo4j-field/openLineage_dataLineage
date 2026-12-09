// Constraints and indexes for the OpenLineage graph model (docs/data-model.md).
//
// Run once, before starting the sink connector, against the lineage database:
//
//   cypher-shell -a neo4j+s://<neo4j-host>:7687 -d lineage -u <admin> -f neo4j/schema.cypher
//
// Safe to re-run (IF NOT EXISTS). Neo4j 5.26 LTS and 2025.x / 2026.x, Enterprise or Community.
//
// The uniqueness constraints are what make the sink safe to replay: every MERGE in
// kafka-connect/openlineage-sink.cypher is backed by one of them.

// ---- Reference lineage (design-time) ---------------------------------------------------
// OpenLineage dataset identity = namespace + name (https://openlineage.io/docs/spec/naming)
CREATE CONSTRAINT table_identity IF NOT EXISTS
FOR (t:Table) REQUIRE (t.namespace, t.name) IS UNIQUE;

CREATE CONSTRAINT column_identity IF NOT EXISTS
FOR (c:Column) REQUIRE (c.namespace, c.table, c.name) IS UNIQUE;

// OpenLineage job identity = namespace + name
CREATE CONSTRAINT job_identity IF NOT EXISTS
FOR (j:Job) REQUIRE (j.namespace, j.name) IS UNIQUE;

// Job versions are found through their Job (HAS_VERSION); this index serves lookups by name.
CREATE INDEX job_version_lookup IF NOT EXISTS
FOR (v:JobVersion) ON (v.namespace, v.name, v.version);

// ---- Run lineage (runtime) ---------------------------------------------------------------
CREATE CONSTRAINT run_identity IF NOT EXISTS
FOR (r:Run) REQUIRE r.runId IS UNIQUE;

CREATE CONSTRAINT table_version_identity IF NOT EXISTS
FOR (v:TableVersion) REQUIRE (v.namespace, v.name, v.version) IS UNIQUE;

// ---- Configuration -----------------------------------------------------------------------
// (:NamespaceAlias {alias, canonical}) rows map physical namespaces to one canonical name.
CREATE CONSTRAINT namespace_alias_identity IF NOT EXISTS
FOR (a:NamespaceAlias) REQUIRE a.alias IS UNIQUE;

// ---- Lookup indexes ----------------------------------------------------------------------
CREATE INDEX table_name IF NOT EXISTS FOR (t:Table) ON (t.name);
CREATE INDEX table_platform IF NOT EXISTS FOR (t:Table) ON (t.platform);
CREATE INDEX column_name IF NOT EXISTS FOR (c:Column) ON (c.name);
CREATE INDEX job_name IF NOT EXISTS FOR (j:Job) ON (j.name);
CREATE INDEX run_state IF NOT EXISTS FOR (r:Run) ON (r.state);
CREATE INDEX run_root IF NOT EXISTS FOR (r:Run) ON (r.rootRunId);
CREATE INDEX run_started IF NOT EXISTS FOR (r:Run) ON (r.started_at);
CREATE INDEX run_job IF NOT EXISTS FOR (r:Run) ON (r.jobNamespace, r.jobName);
CREATE INDEX run_last_event IF NOT EXISTS FOR (r:Run) ON (r.last_event_at);

// Table.criticality is written by GDS (docs/gds-impact-analysis.md section 3). Creating the index
// also creates the property key, which the lineage_analyst role may set but not create.
CREATE INDEX table_criticality IF NOT EXISTS FOR (t:Table) ON (t.criticality);

// The sink finds the derived lineage edges of one job through these relationship indexes.
CREATE INDEX feeds_job IF NOT EXISTS FOR ()-[f:FEEDS]-() ON (f.job);
CREATE INDEX influences_job IF NOT EXISTS FOR ()-[i:INFLUENCES]-() ON (i.job);

// Full-text search over table, column and job names (docs/lineage-queries.md section 1.1).
CREATE FULLTEXT INDEX lineage_search IF NOT EXISTS
FOR (n:Table|Column|Job) ON EACH [n.name, n.description];

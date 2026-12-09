// Run-history retention.
//
// Lineage itself (Table, Column, Job, JobVersion and the edges between them) is never deleted
// here: only the run layer (Run, TableVersion) is pruned, which is what grows with every run.
// Spark streaming in particular reports one run per micro-batch.
//
// Schedule it daily (an Airflow task, a Kubernetes CronJob, cron), as a user with write access to
// the lineage database:
//
//   cypher-shell -a neo4j+s://<neo4j-host>:7687 -d lineage -u <user> -f neo4j/maintenance.cypher
//
// Tune the retention values. Each statement deletes in batches, so it is safe on a large graph.

// 1. Runs older than 90 days, except each job's latest run.
MATCH (r:Run)
WHERE r.last_event_at < datetime() - duration('P90D')
  AND EXISTS { MATCH (newer:Run {jobNamespace: r.jobNamespace, jobName: r.jobName})
               WHERE newer.last_event_at > r.last_event_at }
CALL (r) { DETACH DELETE r } IN TRANSACTIONS OF 1000 ROWS;

// 2. At most 500 runs per job (streaming micro-batches, frequently scheduled jobs).
MATCH (r:Run)
WITH r.jobNamespace AS ns, r.jobName AS name, r ORDER BY r.last_event_at DESC
WITH ns, name, collect(r)[500..] AS surplus
UNWIND surplus AS r
CALL (r) { DETACH DELETE r } IN TRANSACTIONS OF 1000 ROWS;

// 3. Table versions no remaining run read or wrote, except each table's newest version.
MATCH (v:TableVersion)
WHERE NOT EXISTS { (v)<-[:READ|WROTE]-(:Run) }
  AND EXISTS { MATCH (v)-[:VERSION_OF]->(:Table)<-[:VERSION_OF]-(newer:TableVersion)
               WHERE newer.created_at > v.created_at }
CALL (v) { DETACH DELETE v } IN TRANSACTIONS OF 1000 ROWS;

// What is left.
MATCH (r:Run) RETURN 'Run' AS label, count(r) AS nodes
UNION ALL
MATCH (v:TableVersion) RETURN 'TableVersion' AS label, count(v) AS nodes;

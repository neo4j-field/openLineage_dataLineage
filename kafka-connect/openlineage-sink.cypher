// =========================================================================================
// OpenLineage -> Neo4j sink query (Neo4j Connector for Kafka, Cypher strategy)
// =========================================================================================
// Kafka Connect runs this once per record on the OpenLineage topic, with the event JSON bound
// to __value. One statement handles every OpenLineage event type:
//
//   RunEvent      START | RUNNING | COMPLETE | FAIL | ABORT | OTHER     (runtime lineage)
//   JobEvent      a job's declared inputs/outputs, no run                (design-time lineage)
//   DatasetEvent  a dataset's metadata only                              (schema, docs, owner)
//
// Graph model: docs/data-model.md and docs/images/lineage_runs_data_model.png
//
// Rules this query keeps:
//   * Idempotent: every write is a MERGE on a constrained key (neo4j/schema.cypher), so
//     replaying the topic is safe and rebuilds the same graph.
//   * Order-tolerant: a late START never overwrites a COMPLETE; timestamps keep min/max.
//   * Null-safe: a Cypher error stops the connector task, so every facet is optional.
//   * Pure Cypher, no APOC: Neo4j 5.26 LTS and 2025.x / 2026.x (Cypher 5 and Cypher 25).
//   * Avoid the variable names e, x and k: the connector's wrapper query uses them.
//
// Full-line // comments are stripped by register_connector.py before the query is registered.
// =========================================================================================

// ---- 0. Classify the event ---------------------------------------------------------------
WITH __value AS ev
WHERE ev IS :: MAP NOT NULL
WITH ev,
     CASE
       WHEN ev.run.runId IS NOT NULL AND ev.job.namespace IS NOT NULL AND ev.job.name IS NOT NULL THEN 'RUN'
       WHEN ev.job.namespace IS NOT NULL AND ev.job.name IS NOT NULL THEN 'JOB'
       WHEN ev.dataset.namespace IS NOT NULL AND ev.dataset.name IS NOT NULL THEN 'DATASET'
     END AS kind,
     CASE
       WHEN ev.eventTime =~ '\\d{4}-\\d{2}-\\d{2}T.+' THEN datetime(ev.eventTime)
       ELSE datetime()
     END AS ts
WHERE kind IS NOT NULL

// ---- 1. Canonical dataset namespaces -----------------------------------------------------
// Every distinct namespace in the event (inputs, outputs, column-lineage sources, dataset) is
// resolved once, in this order:
//   a. an explicit (:NamespaceAlias {alias, canonical}) node (neo4j/namespace-aliases.cypher)
//   b. a Redshift endpoint host is rewritten to the OpenLineage spec form
//      redshift://<cluster>.<region>:<port>  (dbt-ol emits the host as written in profiles.yml,
//      Airflow and the spec use cluster.region, so without this they would not join up)
//   c. unchanged
// nsMap rows are [raw, canonical, caseInsensitive]. Redshift and Postgres fold unquoted
// identifiers to lower case, so their table and column names are lower-cased too.
CALL (ev) {
  WITH coalesce(ev.inputs, []) + coalesce(ev.outputs, []) +
       CASE WHEN ev.dataset IS NULL THEN [] ELSE [ev.dataset] END AS ds
  WITH [d IN ds | d.namespace] +
       reduce(acc = [], d IN ds |
         acc +
         reduce(a = [], fld IN keys(coalesce(d.facets.columnLineage.fields, {})) |
           a + [src IN coalesce(d.facets.columnLineage.fields[fld].inputFields, []) | src.namespace]) +
         [src IN coalesce(d.facets.columnLineage.dataset, []) | src.namespace]) AS namespaces
  UNWIND namespaces AS raw
  WITH DISTINCT raw
  WHERE raw IS NOT NULL
  OPTIONAL MATCH (alias:NamespaceAlias {alias: raw})
  WITH raw, alias,
       CASE WHEN raw STARTS WITH 'redshift://' THEN split(substring(raw, 11), ':') ELSE [] END AS hostPort
  WITH raw, coalesce(alias.canonical,
         CASE
           WHEN hostPort[0] ENDS WITH '.redshift.amazonaws.com' AND size(split(hostPort[0], '.')) = 6
           THEN 'redshift://' + split(hostPort[0], '.')[0] + '.' + split(hostPort[0], '.')[2] +
                ':' + coalesce(hostPort[1], '5439')
           ELSE raw
         END) AS canonical
  RETURN collect([raw, canonical, split(canonical, ':')[0] IN ['redshift', 'postgres']]) AS nsMap
}

// ---- 2. Normalised datasets --------------------------------------------------------------
CALL (ev, nsMap) {
  UNWIND [d IN coalesce(ev.inputs, [])  | {dir: 'IN',  ds: d, io: d.inputFacets}] +
         [d IN coalesce(ev.outputs, []) | {dir: 'OUT', ds: d, io: d.outputFacets}] +
         [d IN CASE WHEN ev.dataset IS NULL THEN [] ELSE [ev.dataset] END | {dir: 'DATASET', ds: d, io: null}]
         AS item
  WITH item
  WHERE item.ds.namespace IS NOT NULL AND item.ds.name IS NOT NULL
  WITH item, head([m IN nsMap WHERE m[0] = item.ds.namespace]) AS resolved
  WITH item, coalesce(resolved[1], item.ds.namespace) AS namespace, coalesce(resolved[2], false) AS ci
  RETURN collect({
    dir:       item.dir,
    namespace: namespace,
    name:      CASE WHEN ci THEN toLower(item.ds.name) ELSE item.ds.name END,
    ci:        ci,
    facets:    coalesce(item.ds.facets, {}),
    io:        coalesce(item.io, {})
  }) AS datasets
}

// ---- 3. Tables and columns (all event types) ---------------------------------------------
CALL (datasets, ts) {
  UNWIND datasets AS d
  MERGE (t:Table {namespace: d.namespace, name: d.name})
  ON CREATE SET t.first_seen = ts,
                t.platform   = split(d.namespace, ':')[0]
  SET t.last_seen      = CASE WHEN t.last_seen > ts THEN t.last_seen ELSE ts END,
      t.description    = coalesce(d.facets.documentation.description, t.description),
      t.dataSource     = coalesce(d.facets.dataSource.uri, t.dataSource),
      t.datasetType    = coalesce(d.facets.datasetType.datasetType, t.datasetType),
      t.owners         = coalesce([o IN d.facets.ownership.owners | o.name], t.owners),
      t.symlinks       = coalesce([s IN d.facets.symlinks.identifiers | s.namespace + '/' + s.name], t.symlinks),
      t.lifecycleState = coalesce(d.facets.lifecycleStateChange.lifecycleStateChange, t.lifecycleState)
  WITH t, d, ts,
       [fld IN coalesce(d.facets.schema.fields, []) WHERE fld.name IS NOT NULL |
         {name: CASE WHEN d.ci THEN toLower(fld.name) ELSE fld.name END,
          type: fld.type, description: fld.description}] AS fields
  // The schema of an output or DatasetEvent is authoritative: flag columns it no longer has.
  CALL (t, d, fields) {
    WITH * WHERE d.dir <> 'IN' AND size(fields) > 0
    MATCH (t)-[:HAS_COLUMN]->(gone:Column)
    WHERE NOT gone.name IN [fld IN fields | fld.name]
    SET gone.active = false
  }
  UNWIND range(0, size(fields) - 1) AS i
  WITH t, ts, i, fields[i] AS fld
  MERGE (c:Column {namespace: t.namespace, table: t.name, name: fld.name})
  ON CREATE SET c.first_seen = ts
  SET c.dataType    = coalesce(fld.type, c.dataType),
      c.description = coalesce(fld.description, c.description),
      c.ordinal     = i,
      c.active      = true,
      c.last_seen   = CASE WHEN c.last_seen > ts THEN c.last_seen ELSE ts END
  MERGE (t)-[:HAS_COLUMN]->(c)
}

// ---- 4. Jobs, versions, lineage and runs (RunEvent and JobEvent) ------------------------
CALL (ev, kind, ts, datasets, nsMap) {
  WITH * WHERE kind IN ['RUN', 'JOB']
  WITH ev, kind, ts, nsMap,
       coalesce(ev.job.facets, {}) AS jf,
       ev.job.namespace + '/' + ev.job.name AS jobKey,
       [d IN datasets WHERE d.dir = 'IN'] AS ins,
       [d IN datasets WHERE d.dir = 'OUT'] AS outs

  // 4a. Job -----------------------------------------------------------------------------
  MERGE (j:Job {namespace: ev.job.namespace, name: ev.job.name})
  ON CREATE SET j.first_seen = ts
  SET j.last_seen      = CASE WHEN j.last_seen > ts THEN j.last_seen ELSE ts END,
      j.integration    = coalesce(jf.jobType.integration, j.integration),
      j.jobType        = coalesce(jf.jobType.jobType, j.jobType),
      j.processingType = coalesce(jf.jobType.processingType, j.processingType),
      j.description    = coalesce(jf.documentation.description, j.description),
      j.owners         = coalesce([o IN jf.ownership.owners | o.name], j.owners),
      j.sourceCodeUrl  = coalesce(jf.sourceCodeLocation.url, j.sourceCodeUrl),
      j.producer       = coalesce(ev.producer, j.producer)
  WITH *   // Cypher 5 needs a WITH between a write clause and CALL

  // 4b. Code-version fingerprint, most specific first: the SQL or source code the job ran,
  //     then a git version, then (for jobs that report neither) its set of inputs/outputs.
  //     An event with none of these (e.g. a Spark application or Airflow DAG event) belongs to
  //     the job's current version, so it never creates a version of its own.
  CALL (ins, outs) {
    UNWIND [d IN ins | 'in:' + d.namespace + '/' + d.name] +
           [d IN outs | 'out:' + d.namespace + '/' + d.name] AS io
    WITH DISTINCT io ORDER BY io
    RETURN reduce(s = '', item IN collect(io) | s + item + ';') AS ioSignature
  }
  WITH *,
       CASE
         WHEN jf.sql.query IS NOT NULL                  THEN 'sql:' + jf.sql.query
         WHEN jf.sourceCode.sourceCode IS NOT NULL      THEN 'source:' + jf.sourceCode.sourceCode
         WHEN jf.sourceCodeLocation.version IS NOT NULL THEN 'git:' + jf.sourceCodeLocation.version
         WHEN ioSignature <> ''                         THEN 'io:' + ioSignature
         ELSE coalesce(head(COLLECT { MATCH (j)-[:HAS_VERSION]->(cur:JobVersion {current: true})
                                      RETURN cur.fingerprint }), 'io:')
       END AS fingerprint

  // 4c. Run node (RunEvent only) ----------------------------------------------------------
  CALL (ev, kind, ts) {
    WITH * WHERE kind = 'RUN'
    MERGE (r:Run {runId: ev.run.runId})
    ON CREATE SET r.first_event_at = ts, r.rootRunId = ev.run.runId
  }
  OPTIONAL MATCH (r:Run {runId: ev.run.runId})

  // 4d. Job version. A run keeps the version it was first linked to; otherwise find or
  //     create the version with this fingerprint (numbered v1, v2, ... per job).
  OPTIONAL MATCH (r)-[:EXECUTED]->(executed:JobVersion)
  CALL (j, executed, fingerprint, jf, ts) {
      WITH * WHERE executed IS NOT NULL
      RETURN executed AS jv
    UNION ALL
      WITH * WHERE executed IS NULL
      WITH *, COUNT { (j)-[:HAS_VERSION]->() } AS known
      MERGE (j)-[:HAS_VERSION]->(jv:JobVersion {fingerprint: fingerprint})
      ON CREATE SET jv.namespace  = j.namespace,
                    jv.name       = j.name,
                    jv.seq        = known + 1,
                    jv.version    = 'v' + toString(known + 1),
                    jv.valid_from = ts
      SET jv.sql           = coalesce(jf.sql.query, jv.sql),
          jv.sqlDialect    = coalesce(jf.sql.dialect, jv.sqlDialect),
          jv.gitVersion    = coalesce(jf.sourceCodeLocation.version, jv.gitVersion),
          jv.sourceCodeUrl = coalesce(jf.sourceCodeLocation.url, jv.sourceCodeUrl)
      RETURN jv
  }
  CALL (r, jv) {
    WITH * WHERE r IS NOT NULL
    MERGE (r)-[:EXECUTED]->(jv)
  }

  // 4e. Version currency: the job's newest event decides which version is current.
  CALL (j, jv, ts) {
    WITH * WHERE ts >= j.last_seen
    OPTIONAL MATCH (j)-[:HAS_VERSION]->(older:JobVersion {current: true})
    WHERE older <> jv
    SET older.current = false, older.valid_to = ts
    WITH DISTINCT j, jv
    SET jv.current = true, jv.valid_to = null, j.currentVersion = jv.version
  }

  // 4f. Reference lineage: (:Table)-[:INPUT_TO]->(:JobVersion)-[:OUTPUTS]->(:Table) ------------
  CALL (jv, ins, ts) {
    UNWIND ins AS d
    MATCH (t:Table {namespace: d.namespace, name: d.name})
    MERGE (t)-[rel:INPUT_TO]->(jv)
    ON CREATE SET rel.first_seen = ts
    SET rel.last_seen = CASE WHEN rel.last_seen > ts THEN rel.last_seen ELSE ts END
  }
  CALL (jv, outs, ts) {
    UNWIND outs AS d
    MATCH (t:Table {namespace: d.namespace, name: d.name})
    MERGE (jv)-[rel:OUTPUTS]->(t)
    ON CREATE SET rel.first_seen = ts
    SET rel.last_seen = CASE WHEN rel.last_seen > ts THEN rel.last_seen ELSE ts END
  }

  // 4g. Derived (:Table)-[:FEEDS {job}]->(:Table) for the job's current version, one edge per
  //     (input, output, job). Edges the current version no longer backs are removed, so impact
  //     analysis and GDS always see today's lineage.
  CALL (jv, jobKey, ts) {
    WITH * WHERE jv.current
    OPTIONAL MATCH (a:Table)-[stale:FEEDS {job: jobKey}]->(b:Table)
    WHERE NOT (EXISTS { (a)-[:INPUT_TO]->(jv) } AND EXISTS { (jv)-[:OUTPUTS]->(b) })
    DELETE stale
    WITH DISTINCT jv, jobKey, ts
    MATCH (a:Table)-[:INPUT_TO]->(jv)-[:OUTPUTS]->(b:Table)
    WHERE a <> b
    MERGE (a)-[f:FEEDS {job: jobKey}]->(b)
    ON CREATE SET f.first_seen = ts
    SET f.last_seen  = CASE WHEN f.last_seen > ts THEN f.last_seen ELSE ts END,
        f.jobVersion = jv.version
  }

  // 4h. Column lineage from each output's columnLineage facet (current version only):
  //       fields  -> (:Column)-[:FEEDS {job, type, subtype}]->(:Column)
  //       dataset -> (:Column)-[:INFLUENCES {job, subtypes}]->(:Table)   JOIN, FILTER, GROUP BY...
  //     A newer report replaces this job's earlier column edges into that output.
  //     Supports the current facet (transformations[]) and the older transformationType form.
  CALL (jv, jobKey, outs, nsMap, ts) {
    WITH * WHERE jv.current
    UNWIND outs AS d
    WITH * WHERE d.facets.columnLineage IS NOT NULL
    MATCH (t:Table {namespace: d.namespace, name: d.name})
    WITH jv, jobKey, nsMap, ts, t, d, d.facets.columnLineage AS cl
    UNWIND reduce(acc = [], fld IN keys(coalesce(cl.fields, {})) |
             acc + [src IN coalesce(cl.fields[fld].inputFields, []) |
                     {kind: 'FIELD', out: fld, src: src,
                      tr: coalesce(src.transformations,
                            CASE WHEN cl.fields[fld].transformationType IS NULL THEN []
                                 ELSE [{type: 'DIRECT', subtype: cl.fields[fld].transformationType}] END)}]) +
           [src IN coalesce(cl.dataset, []) | {kind: 'DATASET', out: null, src: src, tr: coalesce(src.transformations, [])}] +
           [null] AS edge
    WITH jv, jobKey, ts, t, d, edge, head([m IN nsMap WHERE m[0] = edge.src.namespace]) AS resolved
    WITH jv, jobKey, ts, t, d, edge,
         coalesce(resolved[1], edge.src.namespace) AS srcNs, coalesce(resolved[2], false) AS srcCi
    WITH jv, jobKey, ts, t, d, edge, srcNs,
         CASE WHEN srcCi THEN toLower(edge.src.name) ELSE edge.src.name END AS srcTable,
         CASE WHEN srcCi THEN toLower(edge.src.field) ELSE edge.src.field END AS srcCol
    WITH jv, jobKey, ts, t,
         collect(CASE
                   WHEN edge IS NOT NULL AND srcTable IS NOT NULL AND srcCol IS NOT NULL
                        AND NOT (srcNs = t.namespace AND srcTable = t.name)
                   THEN {kind: edge.kind, srcNs: srcNs, srcTable: srcTable, srcCol: srcCol,
                         outCol: CASE WHEN d.ci THEN toLower(edge.out) ELSE edge.out END,
                         tr: [tr IN edge.tr WHERE tr.type IS NOT NULL]}
                 END) AS edges
    // retire this job's column edges into t that the new report no longer contains
    CALL (t, jobKey, edges) {
      WITH t, jobKey,
           [ed IN edges WHERE ed.kind = 'FIELD' | ed.srcNs + '|' + ed.srcTable + '|' + ed.srcCol + '>' + ed.outCol] AS keep
      OPTIONAL MATCH (t)-[:HAS_COLUMN]->(oc:Column)<-[old:FEEDS {job: jobKey}]-(ic:Column)
      WHERE NOT (ic.namespace + '|' + ic.table + '|' + ic.name + '>' + oc.name) IN keep
      DELETE old
    }
    CALL (t, jobKey, edges) {
      WITH t, jobKey,
           [ed IN edges WHERE ed.kind = 'DATASET' | ed.srcNs + '|' + ed.srcTable + '|' + ed.srcCol] AS keep
      OPTIONAL MATCH (ic:Column)-[old:INFLUENCES {job: jobKey}]->(t)
      WHERE NOT (ic.namespace + '|' + ic.table + '|' + ic.name) IN keep
      DELETE old
    }
    // write the reported edges
    CALL (t, jv, jobKey, ts, edges) {
      UNWIND edges AS ed
      MERGE (st:Table {namespace: ed.srcNs, name: ed.srcTable})
      ON CREATE SET st.first_seen = ts, st.last_seen = ts, st.platform = split(ed.srcNs, ':')[0]
      MERGE (sc:Column {namespace: ed.srcNs, table: ed.srcTable, name: ed.srcCol})
      ON CREATE SET sc.first_seen = ts, sc.active = true
      MERGE (st)-[:HAS_COLUMN]->(sc)
      WITH *
      CALL (sc, t, ed, jv, jobKey, ts) {
        WITH * WHERE ed.kind = 'FIELD'
        MERGE (oc:Column {namespace: t.namespace, table: t.name, name: ed.outCol})
        ON CREATE SET oc.first_seen = ts, oc.active = true
        MERGE (t)-[:HAS_COLUMN]->(oc)
        MERGE (sc)-[f:FEEDS {job: jobKey}]->(oc)
        ON CREATE SET f.first_seen = ts
        SET f.last_seen  = CASE WHEN f.last_seen > ts THEN f.last_seen ELSE ts END,
            f.jobVersion = jv.version,
            f.type       = CASE WHEN size(ed.tr) = 0 OR any(tr IN ed.tr WHERE tr.type = 'DIRECT')
                                THEN 'DIRECT' ELSE 'INDIRECT' END,
            f.subtype    = coalesce(head([tr IN ed.tr WHERE tr.type = 'DIRECT' | tr.subtype]),
                                    head([tr IN ed.tr | tr.subtype])),
            f.subtypes   = [tr IN ed.tr WHERE tr.subtype IS NOT NULL | tr.subtype],
            f.masking    = any(tr IN ed.tr WHERE coalesce(tr.masking, false))
      }
      CALL (sc, t, ed, jv, jobKey, ts) {
        WITH * WHERE ed.kind = 'DATASET'
        MERGE (sc)-[infl:INFLUENCES {job: jobKey}]->(t)
        ON CREATE SET infl.first_seen = ts
        SET infl.last_seen  = CASE WHEN infl.last_seen > ts THEN infl.last_seen ELSE ts END,
            infl.jobVersion = jv.version,
            infl.type       = 'INDIRECT',
            infl.subtypes   = [tr IN ed.tr WHERE tr.subtype IS NOT NULL | tr.subtype],
            infl.masking    = any(tr IN ed.tr WHERE coalesce(tr.masking, false))
      }
    }
  }

  // 4i. Run layer (RunEvent only) --------------------------------------------------------
  CALL (ev, kind, ts, r, ins, outs) {
    WITH * WHERE kind = 'RUN'
    WITH ev, ts, r, ins, outs,
         coalesce(ev.eventType, 'OTHER') AS et,
         coalesce(ev.run.facets, {}) AS rf,
         {START: 1, RUNNING: 2, COMPLETE: 3, FAIL: 3, ABORT: 3} AS rank
    // A later lifecycle stage wins; between two terminal states the newer event wins.
    WITH *,
         CASE
           WHEN rank[et] IS NULL THEN coalesce(r.state, et)
           WHEN r.state IS NULL OR rank[r.state] IS NULL THEN et
           WHEN rank[et] > rank[r.state] THEN et
           WHEN rank[et] = rank[r.state] AND ts >= r.last_event_at THEN et
           ELSE r.state
         END AS newState
    SET r.state          = newState,
        r.jobNamespace   = ev.job.namespace,
        r.jobName        = ev.job.name,
        r.producer       = coalesce(ev.producer, r.producer),
        r.started_at     = CASE WHEN et = 'START' THEN ts ELSE r.started_at END,
        r.ended_at       = CASE WHEN et IN ['COMPLETE', 'FAIL', 'ABORT'] AND (r.ended_at IS NULL OR ts > r.ended_at)
                                THEN ts ELSE r.ended_at END,
        r.first_event_at = CASE WHEN r.first_event_at < ts THEN r.first_event_at ELSE ts END,
        r.last_event_at  = CASE WHEN r.last_event_at > ts THEN r.last_event_at ELSE ts END,
        r.nominalTime    = CASE WHEN rf.nominalTime.nominalStartTime =~ '\\d{4}-\\d{2}-\\d{2}T.+'
                                THEN datetime(rf.nominalTime.nominalStartTime) ELSE r.nominalTime END,
        r.errorMessage   = coalesce(rf.errorMessage.message, r.errorMessage),
        r.stackTrace     = coalesce(rf.errorMessage.stackTrace, r.stackTrace),
        r.engine         = coalesce(rf.processing_engine.name + ' ' + rf.processing_engine.version, r.engine),
        r.externalId     = coalesce(rf.dbt_run.invocation_id, rf.spark_applicationDetails.applicationId,
                                    rf.airflowDagRun.dagRun.run_id, r.externalId)
    WITH *

    // Run hierarchy from the parent facet: Airflow task -> dbt / Spark / Python job.
    CALL (r, rf, ts) {
      WITH * WHERE rf.parent.run.runId IS NOT NULL AND rf.parent.run.runId <> r.runId
      MERGE (p:Run {runId: rf.parent.run.runId})
      ON CREATE SET p.first_event_at = ts,
                    p.rootRunId      = coalesce(rf.parent.root.run.runId, rf.parent.run.runId)
      SET p.jobNamespace = coalesce(p.jobNamespace, rf.parent.job.namespace),
          p.jobName      = coalesce(p.jobName, rf.parent.job.name)
      MERGE (r)-[:PARENT]->(p)
      SET r.rootRunId = coalesce(rf.parent.root.run.runId, p.rootRunId, p.runId)
    }

    // READ: which state of each input did the run see? (terminal events)
    //   the dataset's version facet if present, else the newest version written before the
    //   run started, else a 'baseline' version (data that existed before lineage was tracked).
    CALL (r, ins, et, ts) {
      WITH * WHERE et IN ['COMPLETE', 'FAIL', 'ABORT']
      UNWIND ins AS d
      MATCH (t:Table {namespace: d.namespace, name: d.name})
      WITH r, t, d, ts, toString(d.facets.version.datasetVersion) AS declared,
           COLLECT {
             MATCH (t)<-[:VERSION_OF]-(v:TableVersion)
             WHERE v.created_at <= coalesce(r.started_at, r.first_event_at, ts)
             RETURN v ORDER BY v.created_at DESC LIMIT 1
           } AS latest
      CALL (t, declared, latest, ts) {
          WITH * WHERE declared IS NOT NULL
          MERGE (v:TableVersion {namespace: t.namespace, name: t.name, version: declared})
          ON CREATE SET v.created_at = ts
          RETURN v
        UNION ALL
          WITH * WHERE declared IS NULL AND size(latest) > 0
          RETURN latest[0] AS v
        UNION ALL
          WITH * WHERE declared IS NULL AND size(latest) = 0
          MERGE (v:TableVersion {namespace: t.namespace, name: t.name, version: 'baseline'})
          ON CREATE SET v.baseline = true
          RETURN v
      }
      MERGE (v)-[:VERSION_OF]->(t)
      MERGE (r)-[rd:READ]->(v)
      SET rd.rowCount         = coalesce(d.io.inputStatistics.rowCount, d.io.dataQualityMetrics.rowCount, rd.rowCount),
          rd.bytes            = coalesce(d.io.inputStatistics.size, d.io.dataQualityMetrics.bytes, rd.bytes),
          rd.assertionsPassed = coalesce(size([a IN d.io.dataQualityAssertions.assertions WHERE a.success]), rd.assertionsPassed),
          rd.assertionsFailed = coalesce([a IN d.io.dataQualityAssertions.assertions WHERE NOT a.success |
                                          coalesce(a.column + ': ', '') + a.assertion], rd.assertionsFailed)
    }

    // WROTE: every completed run creates a new version of each output.
    CALL (r, outs, et, ts) {
      WITH * WHERE et = 'COMPLETE'
      UNWIND outs AS d
      MATCH (t:Table {namespace: d.namespace, name: d.name})
      MERGE (v:TableVersion {namespace: t.namespace, name: t.name,
                             version: coalesce(toString(d.facets.version.datasetVersion), r.runId)})
      ON CREATE SET v.created_at = ts
      SET v.writtenBy = r.runId,
          v.schema    = CASE WHEN d.facets.schema.fields IS NULL THEN v.schema
                             ELSE [fld IN d.facets.schema.fields | fld.name + ' ' + coalesce(fld.type, '')] END
      MERGE (v)-[:VERSION_OF]->(t)
      MERGE (r)-[w:WROTE]->(v)
      SET w.rowCount          = coalesce(d.io.outputStatistics.rowCount, w.rowCount),
          w.bytes             = coalesce(d.io.outputStatistics.size, w.bytes),
          w.fileCount         = coalesce(d.io.outputStatistics.fileCount, w.fileCount),
          t.last_modified_by  = CASE WHEN t.last_modified_at > ts THEN t.last_modified_by ELSE r.runId END,
          t.last_modified_at  = CASE WHEN t.last_modified_at > ts THEN t.last_modified_at ELSE ts END
    }
  }
}

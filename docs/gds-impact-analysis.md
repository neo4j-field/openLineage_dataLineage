# Impact analysis with Graph Data Science

[lineage-queries.md](lineage-queries.md) answers questions about one table at a time: what is
upstream and downstream of it. Graph Data Science (GDS) scores **every table at once**:
* which tables would hurt most if they broke
* which tables are bottlenecks
* which are single points of failure

**Before you start.** GDS must be installed on the server that hosts `lineage`
([step 2](2-neo4j.md#graph-data-science)). Run the blocks in order in the Enterprise Studio Query
workbench, with the `lineage` database selected. Every block was tested on Neo4j
Enterprise 2026.10 with GDS 2026.10 against the [sample events](../sample-events/), and
`tests/test_docs_queries.py` runs them all. GDS Community is limited to 4 CPU cores per algorithm;
GDS Enterprise lifts that limit. The queries are the same.

**Who can run what.** `lineage_reader` can run everything here except the `write` in section 3,
which needs `lineage_analyst`. Projections live in memory, belong to the user who created them, and
do not change the database.

**How GDS works.** You project the part of the graph an algorithm needs into memory under a name,
run algorithms on the projection, and drop it when done. Projections are snapshots: re-project
after the lineage changes, for example daily or before an analysis session.

---

## 1. Project the table lineage

The `(:Table)-[:FEEDS]->(:Table)` edges hold today's lineage (see
[data-model.md](data-model.md)). One projection holds three views of them:
* `FEEDS`: downstream direction
* `FED_BY`: reversed, for "who feeds this"
* `FEEDS_UNDIRECTED`: for algorithms that ignore direction

`aggregation: 'SINGLE'` merges parallel edges (two jobs writing the same pair of tables) into one.

<!-- test: may be empty -->
```cypher
CALL gds.graph.drop('tableLineage', false) YIELD graphName
RETURN graphName
```

```cypher
CALL gds.graph.project('tableLineage', 'Table', {
  FEEDS:            {type: 'FEEDS', orientation: 'NATURAL',    aggregation: 'SINGLE'},
  FED_BY:           {type: 'FEEDS', orientation: 'REVERSE',    aggregation: 'SINGLE'},
  FEEDS_UNDIRECTED: {type: 'FEEDS', orientation: 'UNDIRECTED', aggregation: 'SINGLE'}
})
YIELD graphName, nodeCount, relationshipCount
RETURN graphName, nodeCount, relationshipCount
```

A native projection like this loads only the `FEEDS` edges between `Table` nodes. Column-level
`FEEDS` edges are not loaded, because `Column` is not projected. To check the memory needed first:
`CALL gds.graph.project.estimate('Table', 'FEEDS')`.

---

## 2. Blast radius: how much depends on each table

All-pairs shortest paths finds every table reachable from every other table. Counting per source
table gives its blast radius: how many tables and dashboards are affected if it breaks, and how far
the damage reaches.

```cypher
CALL gds.allShortestPaths.stream('tableLineage', {relationshipTypes: ['FEEDS']})
YIELD sourceNodeId, targetNodeId, distance
WITH gds.util.asNode(sourceNodeId) AS t, gds.util.asNode(targetNodeId) AS affected, distance
WITH t, count(affected) AS downstreamTables, toInteger(max(distance)) AS maxHops,
     collect(CASE WHEN affected.platform = 'superset' THEN affected.name END) AS dashboards
RETURN t.platform AS platform, t.name AS table, downstreamTables, maxHops, dashboards
ORDER BY downstreamTables DESC, maxHops DESC
LIMIT 10
```

In the sample lineage, the core-banking customers file and `dw.raw.customers` come first, then
the Kafka card-transactions topic, which reaches downstream tables through ClickHouse.

All-pairs output grows with the square of the table count. Above a few tens of thousands of
tables, use `gds.bfs.stream` from the tables you care about, or the single-table query
[2.2](lineage-queries.md#22-everything-upstream-and-downstream-at-any-distance).

---

## 3. Criticality ranking (PageRank)

Blast radius counts dependants. PageRank also weighs how important those dependants are. On the
reversed graph (`FED_BY`), importance flows from consumers back to the tables that feed them, so a
table that feeds critical tables scores high itself.

```cypher
CALL gds.pageRank.stream('tableLineage', {relationshipTypes: ['FED_BY']})
YIELD nodeId, score
WITH gds.util.asNode(nodeId) AS t, score
RETURN t.platform AS platform, t.name AS table, round(score, 3) AS criticality
ORDER BY criticality DESC
LIMIT 10
```

Write the score to the nodes, to use it in other queries:

```cypher
CALL gds.pageRank.write('tableLineage', {relationshipTypes: ['FED_BY'], writeProperty: 'criticality'})
YIELD nodePropertiesWritten
RETURN nodePropertiesWritten
```

```cypher
MATCH (t:Table) WHERE t.criticality IS NOT NULL
RETURN t.name AS table, round(t.criticality, 3) AS criticality, t.owners AS owners
ORDER BY criticality DESC
LIMIT 5
```

---

## 4. Bottlenecks (betweenness centrality)

Betweenness counts how many lineage paths pass through a table. High scores mark the hubs where
several pipelines meet: changes there need the most coordination.

```cypher
CALL gds.betweenness.stream('tableLineage', {relationshipTypes: ['FEEDS']})
YIELD nodeId, score
WHERE score > 0
RETURN gds.util.asNode(nodeId).name AS table, score AS pathsThrough
ORDER BY pathsThrough DESC
LIMIT 10
```

In the sample lineage, `mart_customer_360` and `raw.card_txn_daily` come first. `raw.card_txn_daily`
is the table where the streaming side (Kafka, ClickHouse) joins the warehouse.

---

## 5. Single points of failure

An **articulation point** is a table whose loss would split the lineage into disconnected pieces.
A **bridge** is one job connection whose loss does the same. Both algorithms ignore direction.

```cypher
CALL gds.articulationPoints.stream('tableLineage', {relationshipTypes: ['FEEDS_UNDIRECTED']})
YIELD nodeId
WITH gds.util.asNode(nodeId) AS t
RETURN t.platform AS platform, t.name AS table,
       count { (t)-[:FEEDS]->(:Table) } AS feeds, count { (:Table)-[:FEEDS]->(t) } AS fedBy
ORDER BY platform, table
```

```cypher
CALL gds.bridges.stream('tableLineage', {relationshipTypes: ['FEEDS_UNDIRECTED']})
YIELD from, to
WITH gds.util.asNode(from) AS a, gds.util.asNode(to) AS b
MATCH (x:Table)-[f:FEEDS]->(y:Table) WHERE (x = a AND y = b) OR (x = b AND y = a)
RETURN x.name AS fromTable, y.name AS toTable, collect(f.job) AS jobs
ORDER BY fromTable
```

---

## 6. Clean up

Projections hold memory until they are dropped (or Neo4j restarts). Drop the one this page
created:

```cypher
CALL gds.graph.drop('tableLineage', false) YIELD graphName
RETURN graphName AS dropped
```

## Running this regularly

* **Daily scores.** Schedule sections 1 and 3 (with `write`) after the nightly batch, as a user with
  `lineage_analyst`, so `Table.criticality` is always available to queries and reports.
* **Before a change.** Section 2, or the single-table query in
  [lineage-queries.md](lineage-queries.md#22-everything-upstream-and-downstream-at-any-distance),
  for the table being changed.

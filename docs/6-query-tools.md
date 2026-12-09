# Step 6: Query the lineage in Enterprise Studio

The lineage is queried in the **Query** workbench of your existing Neo4j Enterprise Studio. Studio
needs no configuration for this: it already connects to the Neo4j deployment that hosts the
`lineage` database, and runs each user's queries with that user's own Neo4j credentials. What a
user can see and do is therefore decided by their Neo4j role
([step 2](2-neo4j.md#24-give-people-access)):

| Neo4j role | In the Query workbench |
|---|---|
| `lineage_reader` | every query in [lineage-queries.md](lineage-queries.md), and the GDS algorithms in stream mode |
| `lineage_analyst` | the same, plus writing the GDS criticality score ([GDS section 3](gds-impact-analysis.md#3-criticality-ranking-pagerank)) |

Only the connector writes the lineage itself.

## Run a query

1. Sign in to Enterprise Studio and open **Query**.
2. Pick the deployment that hosts the lineage, and select the **`lineage`** database
   (`lineagetest` while [verifying](5-verify.md)). Queries run against the selected database. On
   any other database they return nothing.
3. Paste a query and run it. Results show as **Graph**, **Table** or **RAW**. Queries that return
   paths (`RETURN p`) read best in the Graph view; the rest in the Table view.

A first check, the tables per platform:

```cypher
MATCH (t:Table)
RETURN t.platform AS platform, count(*) AS tables
ORDER BY tables DESC
```

## Parameters

The queries in [lineage-queries.md](lineage-queries.md) start with
`WITH '<namespace>' AS ns, '<name>' AS name`: edit those values to your table. For a query you
rerun with different tables, use parameters instead. Set them in the **Parameters** drawer, or with
the `:param` command:

```
:param ns => 'redshift://bank-dw.ap-southeast-1:5439'
:param name => 'dw.marts.mart_customer_360'
```

Then, for example, the lineage around that table as a graph:

<!-- test: params {"ns": "redshift://bank-dw.ap-southeast-1:5439", "name": "dw.marts.mart_customer_360"} -->
```cypher
MATCH (t:Table {namespace: $ns, name: $name})
CALL (t) {
  MATCH p = (t) RETURN p
  UNION
  MATCH p = (:Table)-[:FEEDS]->{1,10}(t) RETURN p
  UNION
  MATCH p = (t)-[:FEEDS]->{1,10}(:Table) RETURN p
}
RETURN p
```

## Save the team's queries

Keep the queries the team reruns in the **Saved Cypher** drawer. A good starting set:

| Question | Query |
|---|---|
| What is upstream and downstream of this table? | [2.2](lineage-queries.md#22-everything-upstream-and-downstream-at-any-distance), or the graph query above |
| Which jobs sit between this table and its sources? | [2.4](lineage-queries.md#24-upstream-with-the-jobs-as-nodes) |
| Where does this column go (personal data)? | [3.2](lineage-queries.md#32-where-does-a-column-go-pii-propagation) |
| What breaks if I change or drop this column? | [3.4](lineage-queries.md#34-impact-of-changing-or-dropping-a-column) |
| Who writes this table? | [4.2](lineage-queries.md#42-who-writes-a-table) |
| Which runs failed, and which tables are stale because of them? | [5.2](lineage-queries.md#52-failed-runs-and-the-tables-they-leave-stale) |
| What did last night's DAG run do? | [5.3](lineage-queries.md#53-one-orchestration-run-as-a-tree) |
| Which tables are older than their upstream? | [5.5](lineage-queries.md#55-freshness-tables-older-than-their-upstream) |
| Which tables hurt most if they break? | [GDS 2 and 3](gds-impact-analysis.md#2-blast-radius-how-much-depends-on-each-table) |

## Tips

* Keep path lengths bounded (`{1,10}`, `{1,20}`), as the documented queries do. Unbounded
  patterns on a large lineage graph can return a very large number of paths.
* GDS projections stay in memory and belong to the user who created them. Drop them when you are
  done ([GDS section 10](gds-impact-analysis.md#10-clean-up)).
* The full-text index `lineage_search` finds tables, columns and jobs by part of their name
  ([query 1.1](lineage-queries.md#11-search-by-name-full-text-index)), which helps when you don't
  know a table's exact namespace.

## Neo4j Desktop

The same queries run in Neo4j Desktop's Query tool. Add a remote connection to
`neo4j+s://neo4j.internal:7687` with your own Neo4j credentials, and select the `lineage` database.
Desktop connects over Bolt, so your machine must reach port 7687.

## What next

* [lineage-queries.md](lineage-queries.md): upstream and downstream lineage, column lineage and
  personal-data propagation, job versions, run trees, failed runs, freshness, governance checks
* [gds-impact-analysis.md](gds-impact-analysis.md): blast radius, criticality, bottlenecks, single
  points of failure, rebuild order after an incident
* [data-model.md](data-model.md): what every node, relationship and property means

Next: [step 7, operate the pipeline](7-operations.md).

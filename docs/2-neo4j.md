# Step 2: Neo4j Enterprise

The lineage graph lives in its own database, `lineage`, on your Neo4j Enterprise deployment. This
step creates that database, the roles that control who can read and write it, and the schema the
sink relies on. Everything is plain Cypher, run with `cypher-shell` by an administrator.

**Requirements**

| | |
|---|---|
| Neo4j | Enterprise Edition, 5.26 LTS or 2025.x / 2026.x, standalone or cluster. Tested on 2026.10.1 |
| Plugins | none for the pipeline: the sink is plain Cypher with no APOC. [Graph Data Science](#graph-data-science) only for the impact analysis in [gds-impact-analysis.md](gds-impact-analysis.md) |
| Network | the Kafka Connect workers need Bolt (`7687`). Your Enterprise Studio already reaches the deployment. Neo4j Desktop users need Bolt |
| Tools | `cypher-shell` matching your Neo4j version, for the scripts below |

## 2.1 Database, roles and the connector user

[`neo4j/database-and-users.cypher`](../neo4j/database-and-users.cypher) runs against the `system`
database. The connector's password is passed as a parameter, so it never sits in a file:

```bash
cypher-shell -a neo4j+s://neo4j.internal:7687 -d system -u <admin> \
  -P "connectorPassword => '<from your secrets manager>'" \
  -f neo4j/database-and-users.cypher
```

It creates:

| Object | What it can do | Who gets it |
|---|---|---|
| database `lineage` | | In a cluster, add a topology to the `CREATE DATABASE` line, for example `TOPOLOGY 3 PRIMARIES` |
| role `lineage_writer` | read and write the `lineage` graph, and create new labels, relationship types and property keys (`NAME MANAGEMENT`) | the connector user only |
| role `lineage_reader` | read the `lineage` graph, and run GDS in stream mode | everyone who queries lineage in Enterprise Studio (or Neo4j Desktop) |
| role `lineage_analyst` | read, plus set one property: `Table.criticality`, written by GDS PageRank | people who run the [GDS impact analysis](gds-impact-analysis.md) |
| user `kafka_connect_lineage` | role `lineage_writer` | the Neo4j sink connector ([step 3](3-kafka-connect.md)) |

If you prefer another database name, change it throughout the script and pass the same name to
the connector (`NEO4J_DATABASE`). Database names may contain letters, digits, dots and dashes but
not underscores.

The script is safe to re-run. It does not change the password of an existing user. Rotate it
with `ALTER USER kafka_connect_lineage SET PASSWORD ...`, then update the secret the Connect
workers read.

## 2.2 Schema

[`neo4j/schema.cypher`](../neo4j/schema.cypher) runs against the `lineage` database, before the
connector starts:

```bash
cypher-shell -a neo4j+s://neo4j.internal:7687 -d lineage -u <admin> -f neo4j/schema.cypher
```

It creates:
* **Uniqueness constraints** on the keys the sink `MERGE`s on: `Table(namespace, name)`,
  `Column(namespace, table, name)`, `Job(namespace, name)`, `Run(runId)`,
  `TableVersion(namespace, name, version)` and `NamespaceAlias(alias)`. They make replays safe and
  the `MERGE`s fast. Without them, concurrent connector tasks could create duplicates.
* **Lookup indexes**, and relationship indexes on `FEEDS.job` and `INFLUENCES.job`, which the sink
  uses to find a job's current edges.
* **`lineage_search`**, a full-text index over table, column and job names and descriptions
  ([query 1.1](lineage-queries.md#11-search-by-name-full-text-index)).
* **`table_criticality`**, an index on `Table.criticality`. Creating it also creates the property key,
  which `lineage_analyst` may set but not create.

`IF NOT EXISTS` makes it safe to re-run. Run it again after upgrading this repository, because
new versions may add indexes.

## 2.3 Namespace aliases (optional)

A table is identified by its OpenLineage `namespace` and `name`. If two tools spell the same data
source differently, for example a DNS alias instead of the Redshift cluster name, or the native
ClickHouse port instead of the HTTP port, they produce two unconnected tables.
[`neo4j/namespace-aliases.cypher`](../neo4j/namespace-aliases.cypher) maps every spelling to one
canonical namespace:

```bash
cypher-shell -a neo4j+s://neo4j.internal:7687 -d lineage -u <admin> -f neo4j/namespace-aliases.cypher
```

The rows in the file are examples that match the [sample events](../sample-events/). Replace them
with your own. You usually find the need for an alias after the first producers are connected: the
[lineage islands](gds-impact-analysis.md#8-lineage-islands-weakly-connected-components) query, or
listing `Table.namespace` per platform, shows the same database under two names. Aliases apply to
events that arrive afterwards. [Replay the topic](7-operations.md#replays-and-changes-to-the-sink)
to apply them to past events.

One case needs no alias. dbt names Redshift tables after the cluster endpoint, and the sink
rewrites that endpoint form to the `<cluster>.<region>` form that Airflow, Spark and the OpenLineage
spec use ([details](4-producers.md#redshift)).

## 2.4 Give people access

Grant `lineage_reader` or `lineage_analyst` through your identity provider, so that access follows
group membership. In `neo4j.conf`, map the groups to the roles:

```properties
# OIDC (for example Microsoft Entra ID, Okta): <provider> is the name you configured
dbms.security.oidc.<provider>.authorization.group_to_role_mapping="lineage-readers" = lineage_reader; \
  "lineage-analysts" = lineage_analyst

# LDAP / Active Directory
dbms.security.ldap.authorization.group_to_role_mapping="cn=lineage-readers,ou=groups,dc=bank,dc=internal" = lineage_reader; \
  "cn=lineage-analysts,ou=groups,dc=bank,dc=internal" = lineage_analyst
```

For native users, run this as an admin against `system`:
`GRANT ROLE lineage_reader TO <user>`.

Enterprise Studio runs each user's queries with their own Neo4j credentials, so these roles are
exactly what people can see and do in the Query workbench ([step 6](6-query-tools.md)). Nothing
needs to change in Studio.

## Graph Data Science

The [impact analysis queries](gds-impact-analysis.md) need the GDS plugin on the server that hosts
the `lineage` database. In a cluster, that means every server that can host it.
1. Download the GDS release that matches your Neo4j version (see the GDS compatibility matrix) and
   put the jar in `plugins/`. Container images can use `NEO4J_PLUGINS='["graph-data-science"]'`.
   Tested: GDS 2026.10.1 on Neo4j 2026.10.1.
2. In `neo4j.conf`:
   ```properties
   dbms.security.procedures.unrestricted=gds.*
   # only if you use an allowlist:
   dbms.security.procedures.allowlist=gds.*
   # GDS Enterprise (more than 4 CPU cores per algorithm, and other features):
   gds.enterprise.license_file=/path/to/gds.license
   ```
3. Restart, and check with `RETURN gds.version()`.

`lineage_reader` can run every GDS algorithm in `stream` mode. Projections are kept in memory per
user and do not change the database. Only `lineage_analyst` can run `gds.pageRank.write` into
`Table.criticality`.

## Check

As the admin, against `system`:

```bash
cypher-shell -a neo4j+s://neo4j.internal:7687 -d system -u <admin> \
  "SHOW DATABASE lineage YIELD name, currentStatus; SHOW ROLES YIELD role WHERE role STARTS WITH 'lineage_'"
```

Then, against `lineage`:

```bash
cypher-shell -a neo4j+s://neo4j.internal:7687 -d lineage -u <admin> \
  "SHOW CONSTRAINTS YIELD name RETURN count(*) AS constraints; SHOW INDEXES YIELD name RETURN count(*) AS indexes"
```

Expect `online` status, the three roles, 6 constraints and 22 indexes. The 22 include the
constraints' own indexes and Neo4j's two built-in token lookup indexes.

Next: [step 3, Kafka Connect](3-kafka-connect.md).

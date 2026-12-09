// Neo4j Enterprise: the lineage database, its roles and the Kafka Connect service user.
//
// Run once, as an administrator, against the `system` database, BEFORE neo4j/schema.cypher:
//
//   cypher-shell -a neo4j+s://<neo4j-host>:7687 -d system -u <admin> \
//     -P "connectorPassword => '<password from your secrets manager>'" \
//     -f neo4j/database-and-users.cypher
//
// Safe to re-run. Rename `lineage` throughout if you use another database name (letters, digits,
// dots and dashes only: no underscores), and pass the same name to the connector (NEO4J_DATABASE)
// and select it in the Enterprise Studio Query workbench. See docs/2-neo4j.md.

// ---- The database ---------------------------------------------------------------------------
// In a cluster, add a topology, for example: TOPOLOGY 3 PRIMARIES
CREATE DATABASE lineage IF NOT EXISTS WAIT;

// ---- lineage_writer: the Kafka Connect sink ------------------------------------------------
// Reads and writes the lineage graph and nothing else. NAME MANAGEMENT lets it create the labels,
// relationship types and property keys it writes the first time (for example a new facet).
CREATE ROLE lineage_writer IF NOT EXISTS;
GRANT ACCESS ON DATABASE lineage TO lineage_writer;
GRANT MATCH {*} ON GRAPH lineage TO lineage_writer;
GRANT WRITE ON GRAPH lineage TO lineage_writer;
GRANT NAME MANAGEMENT ON DATABASE lineage TO lineage_writer;

// ---- lineage_reader: people who query lineage ----------------------------------------------
// The Enterprise Studio Query workbench, and the read-only GDS procedures (stream mode).
CREATE ROLE lineage_reader IF NOT EXISTS;
GRANT ACCESS ON DATABASE lineage TO lineage_reader;
GRANT MATCH {*} ON GRAPH lineage TO lineage_reader;

// ---- lineage_analyst: readers who also write GDS scores back -------------------------------
// docs/gds-impact-analysis.md section 3 writes Table.criticality with gds.pageRank.write. The
// role may set that one property but not create the property key: schema.cypher creates it (the
// table_criticality index).
CREATE ROLE lineage_analyst IF NOT EXISTS;
GRANT ACCESS ON DATABASE lineage TO lineage_analyst;
GRANT MATCH {*} ON GRAPH lineage TO lineage_analyst;
GRANT SET PROPERTY {criticality} ON GRAPH lineage NODES Table TO lineage_analyst;

// ---- The connector's service user ----------------------------------------------------------
CREATE USER kafka_connect_lineage IF NOT EXISTS SET PASSWORD $connectorPassword CHANGE NOT REQUIRED;
GRANT ROLE lineage_writer TO kafka_connect_lineage;

// People get lineage_reader or lineage_analyst through your identity provider (OIDC or LDAP group
// mapping in neo4j.conf), or directly:  GRANT ROLE lineage_reader TO <user>;

SHOW ROLES YIELD role WHERE role STARTS WITH 'lineage_' RETURN role ORDER BY role;

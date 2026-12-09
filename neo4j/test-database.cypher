// A separate database for verifying the pipeline and running the test suite (docs/5-verify.md).
//
// Run as an administrator against the `system` database, after database-and-users.cypher:
//
//   cypher-shell -a neo4j+s://<neo4j-host>:7687 -d system -u <admin> \
//     -P "testerPassword => '<password from your secrets manager>'" \
//     -f neo4j/test-database.cypher
//
// then create the schema in it:
//
//   cypher-shell -a neo4j+s://<neo4j-host>:7687 -d lineagetest -u <admin> -f neo4j/schema.cypher
//
// Safe to re-run. Drop it when you no longer need it:  DROP DATABASE lineagetest;
// (Neo4j database names allow letters, digits, dots and dashes, not underscores.)

CREATE DATABASE lineagetest IF NOT EXISTS WAIT;

// The connector's role may load it too, so the sample events can go through Kafka Connect into
// this database instead of the production one.
GRANT ACCESS ON DATABASE lineagetest TO lineage_writer;
GRANT MATCH {*} ON GRAPH lineagetest TO lineage_writer;
GRANT WRITE ON GRAPH lineagetest TO lineage_writer;
GRANT NAME MANAGEMENT ON DATABASE lineagetest TO lineage_writer;

// Readers can query it in the Enterprise Studio Query workbench.
GRANT ACCESS ON DATABASE lineagetest TO lineage_reader;
GRANT MATCH {*} ON GRAPH lineagetest TO lineage_reader;

// The test suite (tests/) writes, checks and deletes its own data here.
CREATE ROLE lineage_tester IF NOT EXISTS;
GRANT ACCESS ON DATABASE lineagetest TO lineage_tester;
GRANT MATCH {*} ON GRAPH lineagetest TO lineage_tester;
GRANT WRITE ON GRAPH lineagetest TO lineage_tester;
GRANT NAME MANAGEMENT ON DATABASE lineagetest TO lineage_tester;

CREATE USER lineage_test_runner IF NOT EXISTS SET PASSWORD $testerPassword CHANGE NOT REQUIRED;
GRANT ROLE lineage_tester TO lineage_test_runner;

SHOW DATABASE lineagetest YIELD name, currentStatus RETURN name, currentStatus;

// Namespace aliases: map every spelling of a data source to one canonical OpenLineage namespace.
//
// Different tools can name the same database differently (a DNS alias, a native vs HTTP port, a
// different first broker in a bootstrap list). Tables are identified by (namespace, name), so two
// spellings would make two unconnected tables. Before it writes anything, the sink looks each
// namespace up in (:NamespaceAlias {alias}) and uses `canonical` instead.
//
// Run against the lineage database:
//
//   cypher-shell -a neo4j+s://<neo4j-host>:7687 -d lineage -u <user> -f neo4j/namespace-aliases.cypher
//
// Aliases apply to events that arrive afterwards. To re-resolve earlier events, rebuild the graph
// from the topic (scripts/replay.sh, see docs/7-operations.md).
//
// Built in, no alias needed: a Redshift endpoint host
//   redshift://<cluster>.<id>.<region>.redshift.amazonaws.com:5439  ->  redshift://<cluster>.<region>:5439
//
// The rows below are EXAMPLES that match the example events in sample-events/. Replace them with
// your own: find candidates with the "lineage islands" query in docs/gds-impact-analysis.md, or by
// comparing Table.namespace values per platform.

// A Redshift cluster reached through an internal DNS name (dbt profiles.yml, some Airflow connections).
MERGE (a:NamespaceAlias {alias: 'redshift://dw.bank.internal:5439'})
SET a.canonical = 'redshift://bank-dw.ap-southeast-1:5439';

// ClickHouse: Spark JDBC reports the HTTP port (8123); a client on the native protocol reports 9000.
MERGE (a:NamespaceAlias {alias: 'clickhouse://bank-clickhouse:9000'})
SET a.canonical = 'clickhouse://bank-clickhouse:8123';

// Kafka: the namespace is the FIRST broker of the client's bootstrap list, so two clients that
// list the brokers in a different order name the same topic differently.
MERGE (a:NamespaceAlias {alias: 'kafka://bank-kafka-2:9092'})
SET a.canonical = 'kafka://bank-kafka:9092';

MATCH (a:NamespaceAlias) RETURN a.alias AS alias, a.canonical AS canonical ORDER BY alias;

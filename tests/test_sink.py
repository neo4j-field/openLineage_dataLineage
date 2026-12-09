"""Behaviour of the sink Cypher (kafka-connect/openlineage-sink.cypher), run exactly as the
connector wraps it, against NEO4J_DATABASE (see conftest.py and docs/5-verify.md). Needs only Neo4j."""
from __future__ import annotations

import pytest

from conftest import (dataset, dataset_event, job_event, parent_facet, query, run_event, scalar,
                      tokenized_sample_events)

# What sample-events/01..09 produce (documented in sample-events/README.md).
SAMPLE_NODES = {"Table": 5, "Column": 17, "Job": 3, "JobVersion": 3, "Run": 3, "TableVersion": 2}
SAMPLE_RELS = {"HAS_COLUMN": 17, "HAS_VERSION": 3, "INPUT_TO": 3, "OUTPUTS": 2, "FEEDS": 12,
               "INFLUENCES": 3, "EXECUTED": 3, "PARENT": 1, "VERSION_OF": 2, "READ": 2, "WROTE": 1}

IN_TOKEN = ("any(p IN ['namespace', 'jobNamespace'] WHERE {v}[p] IS :: STRING AND {v}[p] CONTAINS $token)")


def counts(driver, token):
    nodes = query(driver, f"MATCH (n) WHERE {IN_TOKEN.format(v='n')} "
                          "UNWIND labels(n) AS label RETURN label, count(*) AS n", token=token)
    rels = query(driver, f"MATCH (a)-[r]->(b) WHERE {IN_TOKEN.format(v='a')} AND {IN_TOKEN.format(v='b')} "
                         "RETURN type(r) AS type, count(*) AS n", token=token)
    return {r["label"]: r["n"] for r in nodes}, {r["type"]: r["n"] for r in rels}


# ------------------------------------------------------------------ the sample events
def test_sample_events_build_the_documented_graph(sink, driver):
    sink.send(*tokenized_sample_events(sink.token))
    nodes, rels = counts(driver, sink.token)
    assert nodes == SAMPLE_NODES
    assert rels == SAMPLE_RELS


def test_one_batch_equals_one_by_one_and_replay_is_idempotent(sink, driver):
    events = tokenized_sample_events(sink.token)
    sink.send(*events, batch=True)              # all nine in one connector batch
    first = counts(driver, sink.token)
    sink.send(*events)                          # replay, one by one
    sink.send(*reversed(events), batch=True)    # replay, reversed order
    assert counts(driver, sink.token) == first == (SAMPLE_NODES, SAMPLE_RELS)
    states = query(driver, "MATCH (r:Run) WHERE r.jobNamespace CONTAINS $token "
                           "WITH r ORDER BY r.state "
                           "RETURN r.jobName AS job, collect(r.state) AS states", token=sink.token)
    assert {s["job"]: s["states"] for s in states} == {
        "loan_daily.dbt_build": ["COMPLETE"],                     # Airflow parent run
        "bank_warehouse.mart_loan_risk": ["COMPLETE", "FAIL"],    # dbt run 1 completes, run 2 fails
    }


# ------------------------------------------------------------------------ run states
def test_late_start_does_not_override_complete(sink, driver):
    rid, ns = sink.run_id("r"), sink.ns("app")
    sink.send(run_event("COMPLETE", rid, ns, "job", 10), run_event("START", rid, ns, "job", 1))
    r = query(driver, "MATCH (r:Run {runId: $id}) RETURN r.state AS state, r.started_at IS NOT NULL AS started, "
                      "r.ended_at IS NOT NULL AS ended", id=rid)[0]
    assert r == {"state": "COMPLETE", "started": True, "ended": True}


def test_fail_without_start_is_recorded(sink, driver):
    rid, ns = sink.run_id("r"), sink.ns("app")
    db = sink.uri("postgres", "db", 5432)
    sink.send(run_event("FAIL", rid, ns, "job", 5, inputs=[dataset(db, "s.src")], outputs=[dataset(db, "s.dst")],
                        run_facets={"errorMessage": {"message": "division by zero", "programmingLanguage": "SQL"}}))
    r = query(driver, "MATCH (r:Run {runId: $id}) RETURN r.state AS state, r.errorMessage AS msg, "
                      "COUNT { (r)-[:WROTE]->() } AS wrote, COUNT { (r)-[:READ]->() } AS read", id=rid)[0]
    assert r == {"state": "FAIL", "msg": "division by zero", "wrote": 0, "read": 1}


def test_unknown_event_type_and_bad_event_time_do_not_break_the_sink(sink, driver):
    rid, ns = sink.run_id("r"), sink.ns("app")
    ev = run_event("WHATEVER", rid, ns, "job", 0)
    ev["eventTime"] = "yesterday"
    sink.send(ev)
    assert scalar(driver, "MATCH (r:Run {runId: $id}) RETURN r.state", id=rid) == "WHATEVER"


@pytest.mark.parametrize("value", [None, "not an event", 42, [], {}, {"run": {}}, {"job": {"name": "no namespace"}}])
def test_malformed_values_are_skipped(sink, driver, value):
    # must not raise (a Cypher error would stop the connector task) and must write nothing
    assert not sink.send(value).contains_updates


# ------------------------------------------------------------------------ hierarchy
def test_child_before_parent_links_up_and_keeps_root(sink, driver):
    ns = sink.ns("orchestrator")
    dag, task, child = sink.run_id("dag"), sink.run_id("task"), sink.run_id("child")
    sink.send(
        run_event("COMPLETE", child, sink.ns("dbt"), "model", 3,
                  run_facets=parent_facet(task, ns, "dag.task", root=(dag, ns, "dag"))),
        run_event("START", task, ns, "dag.task", 1, run_facets=parent_facet(dag, ns, "dag", root=(dag, ns, "dag"))),
        run_event("START", dag, ns, "dag", 0),
    )
    rows = query(driver, "MATCH p = (c:Run {runId: $child})-[:PARENT]->(t:Run)-[:PARENT]->(d:Run) "
                         "RETURN t.jobName AS task, t.state AS taskState, d.jobName AS dag, "
                         "c.rootRunId AS childRoot, t.rootRunId AS taskRoot", child=child)
    assert rows == [{"task": "dag.task", "taskState": "START", "dag": "dag", "childRoot": dag, "taskRoot": dag}]


# --------------------------------------------------------------------- job versions
def two_versions(sink):
    db = sink.uri("postgres", "db", 5432)
    ns = sink.ns("etl")
    v1 = run_event("COMPLETE", sink.run_id("v1"), ns, "load", 10, sql="INSERT INTO s.out SELECT x FROM s.a",
                   inputs=[dataset(db, "s.a", fields=["x"])],
                   outputs=[dataset(db, "s.out", fields=["x"], lineage={"x": [(db, "s.a", "x", "DIRECT", "IDENTITY")]})])
    v2 = run_event("COMPLETE", sink.run_id("v2"), ns, "load", 20, sql="INSERT INTO s.out SELECT y AS x FROM s.c",
                   inputs=[dataset(db, "s.c", fields=["y"])],
                   outputs=[dataset(db, "s.out", fields=["x"], lineage={"x": [(db, "s.c", "y", "DIRECT", "IDENTITY")]})])
    return db, ns, v1, v2


def test_new_sql_creates_a_version_and_moves_current_lineage(sink, driver):
    db, ns, v1, v2 = two_versions(sink)
    sink.send(v1, v2)
    versions = query(driver, "MATCH (:Job {namespace: $ns, name: 'load'})-[:HAS_VERSION]->(v) "
                             "RETURN v.version AS v, v.current AS current, v.valid_to IS NOT NULL AS closed ORDER BY v",
                     ns=ns)
    assert versions == [{"v": "v1", "current": False, "closed": True}, {"v": "v2", "current": True, "closed": False}]
    # table-level FEEDS follows the current version only
    feeds = query(driver, "MATCH (a:Table)-[f:FEEDS {job: $job}]->(b:Table) RETURN a.name AS src, b.name AS dst, "
                          "f.jobVersion AS v", job=f"{ns}/load")
    assert feeds == [{"src": "s.c", "dst": "s.out", "v": "v2"}]
    # column lineage into s.out was replaced, not added to
    cols = query(driver, "MATCH (s:Column)-[:FEEDS {job: $job}]->(o:Column) RETURN s.table + '.' + s.name AS src, "
                         "o.name AS dst", job=f"{ns}/load")
    assert cols == [{"src": "s.c.y", "dst": "x"}]
    # the version history keeps the old reference lineage
    assert scalar(driver, "MATCH (:Table {name: 's.a', namespace: $db})-[:INPUT_TO]->(v:JobVersion {version: 'v1'}) "
                          "RETURN count(v)", db=db) == 1


def test_late_event_from_an_old_version_does_not_become_current(sink, driver):
    _, ns, v1, v2 = two_versions(sink)
    sink.send(v2, v1)                   # v1 is older but arrives last
    current = query(driver, "MATCH (:Job {namespace: $ns})-[:HAS_VERSION]->(v {current: true}) RETURN v.sql AS sql", ns=ns)
    assert current == [{"sql": v2["job"]["facets"]["sql"]["query"]}]
    assert scalar(driver, "MATCH (a:Table)-[:FEEDS {job: $job}]->() RETURN collect(a.name)", job=f"{ns}/load") == ["s.c"]


def test_events_without_io_or_code_reuse_the_current_version(sink, driver):
    _, ns, v1, _ = two_versions(sink)
    app = sink.run_id("app")
    sink.send(v1, run_event("START", app, ns, "load", 30), run_event("COMPLETE", app, ns, "load", 31))
    assert scalar(driver, "MATCH (:Job {namespace: $ns})-[:HAS_VERSION]->(v) RETURN count(v)", ns=ns) == 1
    assert scalar(driver, "MATCH (:Run {runId: $id})-[:EXECUTED]->(v) RETURN v.version", id=app) == "v1"


def test_job_event_declares_lineage_without_a_run(sink, driver):
    db, ns = sink.uri("postgres", "db", 5432), sink.ns("legacy")
    sink.send(job_event(ns, "sp_refresh", 0, sql="CALL sp_refresh()",
                        inputs=[dataset(db, "s.a")], outputs=[dataset(db, "s.b")]))
    assert scalar(driver, "MATCH (:Table {namespace: $db, name: 's.a'})-[f:FEEDS]->(:Table {name: 's.b'}) "
                          "RETURN f.job", db=db) == f"{ns}/sp_refresh"
    assert scalar(driver, "MATCH (r:Run) WHERE r.jobNamespace = $ns RETURN count(r)", ns=ns) == 0


# ---------------------------------------------------------------- column lineage detail
def test_transformation_types_and_masking(sink, driver):
    db, ns = sink.uri("postgres", "db", 5432), sink.ns("etl")
    out = dataset(db, "s.customer", fields=["id_hash", "segment"],
                  lineage={"id_hash": [(db, "s.raw", "national_id", "DIRECT", "TRANSFORMATION", True)],
                           "segment": [(db, "s.raw", "balance", "INDIRECT", "CONDITIONAL")]},
                  dataset_lineage=[(db, "s.raw", "status", "INDIRECT", "FILTER")])
    sink.send(run_event("COMPLETE", sink.run_id(), ns, "mask", 1, inputs=[dataset(db, "s.raw")], outputs=[out]))
    rows = query(driver, "MATCH (s:Column)-[f:FEEDS]->(o:Column) WHERE f.job = $job "
                         "RETURN s.name AS src, o.name AS dst, f.type AS type, f.subtype AS subtype, f.masking AS masking "
                         "ORDER BY dst", job=f"{ns}/mask")
    assert rows == [
        {"src": "national_id", "dst": "id_hash", "type": "DIRECT", "subtype": "TRANSFORMATION", "masking": True},
        {"src": "balance", "dst": "segment", "type": "INDIRECT", "subtype": "CONDITIONAL", "masking": False},
    ]
    assert query(driver, "MATCH (c:Column)-[i:INFLUENCES {job: $job}]->(t:Table) RETURN c.name AS col, i.subtypes AS st",
                 job=f"{ns}/mask") == [{"col": "status", "st": ["FILTER"]}]


# ------------------------------------------------------------------------- namespaces
def test_redshift_endpoint_and_cluster_namespaces_resolve_to_one_table(sink, driver):
    cluster = f"{sink.token}-dw"
    endpoint = f"redshift://{cluster}.c1a2b3c4d5e6.ap-southeast-1.redshift.amazonaws.com:5439"
    canonical = f"redshift://{cluster}.ap-southeast-1:5439"
    sink.send(run_event("COMPLETE", sink.run_id("dbt"), sink.ns("dbt"), "m", 1,
                        outputs=[dataset(endpoint, "DEV.Marts.Loans", fields=["Loan_ID"])]),
              run_event("COMPLETE", sink.run_id("af"), sink.ns("airflow"), "t", 2,
                        inputs=[dataset(canonical, "dev.marts.loans")]))
    tables = query(driver, "MATCH (t:Table) WHERE t.namespace CONTAINS $token RETURN t.namespace AS ns, t.name AS name, "
                           "[(t)-[:HAS_COLUMN]->(c) | c.name] AS cols", token=sink.token)
    assert tables == [{"ns": canonical, "name": "dev.marts.loans", "cols": ["loan_id"]}]


def test_namespace_alias(sink, driver):
    alias, canonical = sink.uri("postgresql", "db", 5432), sink.uri("postgres", "db", 5432)
    driver.execute_query("MERGE (:NamespaceAlias {alias: $a, canonical: $c})", {"a": alias, "c": canonical})
    sink.send(run_event("COMPLETE", sink.run_id(), sink.ns("py"), "j", 1, outputs=[dataset(alias, "s.t")]))
    assert scalar(driver, "MATCH (t:Table) WHERE t.namespace CONTAINS $token RETURN collect(t.namespace)",
                  token=sink.token) == [canonical]


# ----------------------------------------------------------------------- dataset events
def test_dataset_event_schema_drift_and_drop(sink, driver):
    db = sink.uri("postgres", "db", 5432)
    sink.send(dataset_event(dataset(db, "s.t", fields=["a", "b", "c"]), 0),
              dataset_event(dataset(db, "s.t", fields=["a", "b"]), 1))
    cols = query(driver, "MATCH (:Table {namespace: $db})-[:HAS_COLUMN]->(c) RETURN c.name AS c, c.active AS active "
                         "ORDER BY c", db=db)
    assert cols == [{"c": "a", "active": True}, {"c": "b", "active": True}, {"c": "c", "active": False}]
    sink.send(dataset_event(dataset(db, "s.t", lifecycleStateChange={"lifecycleStateChange": "DROP"}), 2))
    assert scalar(driver, "MATCH (t:Table {namespace: $db}) RETURN t.lifecycleState", db=db) == "DROP"


# ------------------------------------------------------------------- table versions
def test_reads_resolve_to_the_version_the_run_saw(sink, driver):
    db, ns = sink.uri("postgres", "db", 5432), sink.ns("etl")
    writer1, writer2, reader = sink.run_id("w1"), sink.run_id("w2"), sink.run_id("rd")
    sink.send(
        run_event("COMPLETE", writer1, ns, "writer", 10, outputs=[dataset(db, "s.t", rows=100)]),
        run_event("START", reader, ns, "reader", 15),
        run_event("COMPLETE", writer2, ns, "writer", 20, outputs=[dataset(db, "s.t", rows=120)]),
        run_event("COMPLETE", reader, ns, "reader", 25,
                  inputs=[dataset(db, "s.t"), dataset(db, "s.never_written"), dataset(db, "s.versioned", version="42")]),
    )
    reads = query(driver, "MATCH (:Run {runId: $id})-[:READ]->(v)-[:VERSION_OF]->(t) "
                          "RETURN t.name AS table, v.version AS version ORDER BY table", id=reader)
    assert reads == [{"table": "s.never_written", "version": "baseline"},
                     {"table": "s.t", "version": writer1},          # written before the reader started
                     {"table": "s.versioned", "version": "42"}]
    t = query(driver, "MATCH (t:Table {namespace: $db, name: 's.t'}) RETURN t.last_modified_by AS by", db=db)
    assert t == [{"by": writer2}]
    # a late COMPLETE from the older writer does not take last_modified_by back
    sink.send(run_event("COMPLETE", writer1, ns, "writer", 10, outputs=[dataset(db, "s.t", rows=100)]))
    assert scalar(driver, "MATCH (t:Table {namespace: $db, name: 's.t'}) RETURN t.last_modified_by", db=db) == writer2

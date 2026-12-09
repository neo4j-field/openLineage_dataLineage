"""Shared fixtures.

Connection (environment):
    NEO4J_URI       neo4j+s://neo4j-dev.example.internal:7687   (required)
    NEO4J_USER      a user that can write and create labels in the database (required)
    NEO4J_PASSWORD  (required)
    NEO4J_DATABASE  [lineagetest]

Run them against a non-production database (for example lineagetest, created like lineage in
neo4j/database-and-users.cypher). Every test writes under a random token (in namespaces and run
ids) and deletes exactly those nodes afterwards, but the cleanup scans the whole database.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import pathlib
import re
import sys
import uuid

import pytest
from neo4j import GraphDatabase

ROOT = pathlib.Path(__file__).resolve().parent
REPO = ROOT.parent
KAFKA_CONNECT_DIR = REPO / "kafka-connect"
SAMPLE_EVENTS_DIR = REPO / "sample-events"
EVENT_TYPES_DIR = SAMPLE_EVENTS_DIR / "event-types"
EXAMPLE_PIPELINE = SAMPLE_EVENTS_DIR / "example-pipeline.jsonl"
DOCS_DIR = REPO / "docs"
DATABASE = os.environ.get("NEO4J_DATABASE", "lineagetest")

sys.path.insert(0, str(KAFKA_CONNECT_DIR))
from register_connector import load_cypher  # noqa: E402  (the exact query the connector runs)


# ---------------------------------------------------------------------------------- Neo4j
class Database:
    """The driver, bound to NEO4J_DATABASE."""

    def __init__(self, drv, database: str):
        self._driver, self.name = drv, database

    def execute_query(self, cypher, parameters=None, **kwargs):
        return self._driver.execute_query(cypher, parameters, database_=self.name, **kwargs)

    def session(self, **kwargs):
        return self._driver.session(database=self.name, **kwargs)


@pytest.fixture(scope="session")
def driver():
    missing = [v for v in ("NEO4J_URI", "NEO4J_USER", "NEO4J_PASSWORD") if not os.environ.get(v)]
    if missing:
        pytest.skip(f"set {', '.join(missing)} to run the Neo4j tests")
    drv = GraphDatabase.driver(os.environ["NEO4J_URI"],
                               auth=(os.environ["NEO4J_USER"], os.environ["NEO4J_PASSWORD"]))
    drv.verify_connectivity()
    yield Database(drv, DATABASE)
    drv.close()


def query(driver, cypher: str, **params) -> list[dict]:
    records, _, _ = driver.execute_query(cypher, params)
    return [r.data() for r in records]


def scalar(driver, cypher: str, **params):
    rows = query(driver, cypher, **params)
    return next(iter(rows[0].values())) if rows else None


# ------------------------------------------------------------- the connector's statement
_PROJECTION = "e.timestamp AS __timestamp, e.header AS __header, e.key AS __key, e.value AS __value"


def connector_statement(sink_query: str, cypher25: bool) -> str:
    """Wrap the sink query the way the Neo4j Connector for Kafka 6.x does for a batch of records."""
    if cypher25:
        return ("CYPHER 25\nUNWIND $events AS e\nWITH e ORDER BY e.offset ASC\nCALL (e) {\n"
                f"  WHEN e.q = $q0 THEN {{\n    WITH {_PROJECTION} {sink_query}\n  }}\n}}\nFINISH")
    return ("UNWIND $events AS e\nWITH e ORDER BY e.offset ASC\nCALL (e) {\n"
            f"  WITH e WHERE e.q = $q0\n  WITH {_PROJECTION} {sink_query}\n  RETURN 0 AS x\n}}\n"
            "RETURN count(1) AS total")


class Sink:
    """Applies events with the sink Cypher, isolated under a random token."""

    def __init__(self, driver):
        self.driver = driver
        self.token = "selftest" + uuid.uuid4().hex[:8]
        version = scalar(driver, "CALL dbms.components() YIELD versions RETURN versions[0]")
        self.cypher25 = int(version.split(".")[0]) >= 2025
        self.statement = connector_statement(load_cypher(), self.cypher25)
        self._offset = 0

    # namespaces and ids carrying the token, so cleanup finds everything the test created
    def ns(self, name: str) -> str:
        return f"{self.token}-{name}"

    def uri(self, scheme: str, host: str, port: int | None = None) -> str:
        return f"{scheme}://{self.token}-{host}" + (f":{port}" if port else "")

    def run_id(self, label: str = "") -> str:
        return str(uuid.uuid5(uuid.NAMESPACE_URL, f"{self.token}/{label or uuid.uuid4()}"))

    def _records(self, events):
        out = []
        for ev in events:
            out.append({"q": "s0", "offset": self._offset, "header": {}, "key": None, "value": ev,
                        "timestamp": dt.datetime.now(dt.timezone.utc)})
            self._offset += 1
        return out

    def send(self, *events, batch: bool = False):
        """One transaction per event (batch=False) or all events in one connector batch.
        Returns the update counters of the last transaction."""
        groups = [list(events)] if batch else [[ev] for ev in events]
        for group in groups:
            summary = self.driver.execute_query(self.statement, {"events": self._records(group), "q0": "s0"}).summary
        return summary.counters

    def cleanup(self) -> None:
        self.driver.execute_query(
            "MATCH (n) WHERE any(p IN ['namespace', 'jobNamespace', 'alias', 'canonical'] "
            "WHERE n[p] IS :: STRING AND n[p] CONTAINS $token) DETACH DELETE n",
            {"token": self.token})


@pytest.fixture
def sink(driver):
    s = Sink(driver)
    yield s
    s.cleanup()


# ------------------------------------------------------------------------------ events
T0 = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
PRODUCER = "https://example.com/openlineage-neo4j-reference/tests"
RUN_EVENT = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
JOB_EVENT = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent"
DATASET_EVENT = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetEvent"


def at(minutes: float) -> str:
    return (T0 + dt.timedelta(minutes=minutes)).isoformat().replace("+00:00", "Z")


def dataset(namespace: str, name: str, *, fields=None, lineage=None, dataset_lineage=None,
            version=None, rows=None, **facets) -> dict:
    """An input/output dataset. fields: column names; lineage: {out_col: [(ns, table, col, type, subtype, masking?)]}."""
    f = dict(facets)
    if fields is not None:
        f["schema"] = {"fields": [{"name": c, "type": "varchar"} for c in fields]}
    if lineage is not None or dataset_lineage is not None:
        def src(s):
            tr = {"type": s[3], "subtype": s[4]}
            if len(s) > 5:
                tr["masking"] = s[5]
            return {"namespace": s[0], "name": s[1], "field": s[2], "transformations": [tr]}
        f["columnLineage"] = {
            "fields": {out: {"inputFields": [src(s) for s in srcs]} for out, srcs in (lineage or {}).items()},
            "dataset": [src(s) for s in (dataset_lineage or [])],
        }
    if version is not None:
        f["version"] = {"datasetVersion": version}
    d = {"namespace": namespace, "name": name, "facets": f}
    if rows is not None:
        d["outputFacets"] = {"outputStatistics": {"rowCount": rows}}
    return d


def run_event(event_type: str, run_id: str, job_ns: str, job_name: str, minutes: float, *,
              inputs=(), outputs=(), sql=None, run_facets=None, job_facets=None) -> dict:
    jf = dict(job_facets or {})
    if sql is not None:
        jf["sql"] = {"query": sql}
    return {"eventType": event_type, "eventTime": at(minutes), "producer": PRODUCER, "schemaURL": RUN_EVENT,
            "run": {"runId": run_id, "facets": run_facets or {}},
            "job": {"namespace": job_ns, "name": job_name, "facets": jf},
            "inputs": list(inputs), "outputs": list(outputs)}


def job_event(job_ns: str, job_name: str, minutes: float, *, inputs=(), outputs=(), sql=None) -> dict:
    jf = {"sql": {"query": sql}} if sql is not None else {}
    return {"eventTime": at(minutes), "producer": PRODUCER, "schemaURL": JOB_EVENT,
            "job": {"namespace": job_ns, "name": job_name, "facets": jf},
            "inputs": list(inputs), "outputs": list(outputs)}


def dataset_event(ds: dict, minutes: float) -> dict:
    return {"eventTime": at(minutes), "producer": PRODUCER, "schemaURL": DATASET_EVENT, "dataset": ds}


def parent_facet(run_id: str, job_ns: str, job_name: str, root: tuple[str, str, str] | None = None) -> dict:
    p = {"run": {"runId": run_id}, "job": {"namespace": job_ns, "name": job_name}}
    if root:
        p["root"] = {"run": {"runId": root[0]}, "job": {"namespace": root[1], "name": root[2]}}
    return {"parent": p}


_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def read_events(path: pathlib.Path) -> list[str]:
    """The raw JSON text of each event in a .json file (one event) or a .jsonl file (one per line)."""
    if path.suffix == ".jsonl":
        return [line for line in path.read_text().splitlines() if line.strip()]
    return [path.read_text()]


def tokenize(text: str, token: str) -> str:
    """Moves every bank- namespace and every run id under the token."""
    text = text.replace("bank-", f"{token}-")
    return _UUID.sub(lambda m: str(uuid.uuid5(uuid.NAMESPACE_URL, token + m.group(0))), text)


def tokenized_events(token: str, *paths: pathlib.Path) -> list[dict]:
    return [json.loads(tokenize(text, token)) for path in paths for text in read_events(path)]


def tokenized_sample_events(token: str) -> list[dict]:
    """sample-events/event-types/*.json, under the token."""
    return tokenized_events(token, *sorted(EVENT_TYPES_DIR.glob("*.json")))

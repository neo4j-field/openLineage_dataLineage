"""Runs every ```cypher block in docs/*.md, in document order, against the sample lineage.

The fixture loads sample-events/event-types/*.json and sample-events/example-pipeline.jsonl
through the sink Cypher under a random token (every "bank-" becomes "<token>-", in the events
and in the queries), runs the blocks, then deletes what it loaded.

A block must run without error and return at least one row. The text between a block and the
previous one can carry markers:
    <!-- test: may be empty -->          no rows is fine
    <!-- test: skip -->                  not run (admin commands, other databases, examples)
    <!-- test: params {"name": "..."} --> parameters for $name (JSON; "bank-" is tokenized too)
Blocks that call gds.* are skipped when Graph Data Science is not installed."""
from __future__ import annotations

import json
import re

import pytest

from conftest import DOCS_DIR, EVENT_TYPES_DIR, EXAMPLE_PIPELINE, Sink, scalar, tokenize, tokenized_events

BLOCK = re.compile(r"```cypher\n(.*?)```", re.S)
HEADING = re.compile(r"^#+ (.+)$", re.M)
MAY_BE_EMPTY = "<!-- test: may be empty -->"
SKIP = "<!-- test: skip -->"
PARAMS = re.compile(r"<!-- test: params (\{.*?\}) -->", re.S)


def doc_blocks():
    for md in sorted(DOCS_DIR.glob("*.md")):
        text, previous_end, n = md.read_text(), 0, 0
        for m in BLOCK.finditer(text):
            n += 1
            between = text[previous_end:m.start()]
            headings = HEADING.findall(text[:m.start()])
            params = PARAMS.search(between)
            label = f"{md.stem}#{n}:{headings[-1][:40] if headings else ''}"
            marks = [pytest.mark.skip(reason="marked <!-- test: skip -->")] if SKIP in between else []
            yield pytest.param(m.group(1), MAY_BE_EMPTY in between, params.group(1) if params else None,
                               id=label, marks=marks)
            previous_end = m.end()


@pytest.fixture(scope="module")
def token(driver):
    sink = Sink(driver)
    sink.send(*tokenized_events(sink.token, *sorted(EVENT_TYPES_DIR.glob("*.json")), EXAMPLE_PIPELINE))
    yield sink.token
    sink.cleanup()


@pytest.fixture(scope="module")
def has_gds(driver):
    return bool(scalar(driver, "SHOW PROCEDURES YIELD name WHERE name STARTS WITH 'gds.' RETURN count(*) > 0"))


@pytest.mark.parametrize("cypher, may_be_empty, params", list(doc_blocks()))
def test_documented_query(driver, token, has_gds, cypher, may_be_empty, params):
    if "gds." in cypher and not has_gds:
        pytest.skip("Graph Data Science is not installed")
    parameters = json.loads(tokenize(params, token)) if params else {}
    with driver.session() as session:            # auto-commit, like the Query tool
        rows = session.run(tokenize(cypher, token), parameters).data()
    assert rows or may_be_empty, "query returned no rows on the sample lineage"

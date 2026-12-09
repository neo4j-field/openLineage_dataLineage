"""The sample events are valid OpenLineage 2-0-2 events, and their facets match the published schemas.

No Neo4j needed. event-types/*.json must use standard facets only; example-pipeline.jsonl was
captured from real producers, so custom facets whose schema is not on openlineage.io (dbt's) are
not checked."""
from __future__ import annotations

import json
import pathlib

import pytest
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

from conftest import EVENT_TYPES_DIR, EXAMPLE_PIPELINE, read_events

SPEC_DIR = pathlib.Path(__file__).resolve().parent / "openlineage-spec"
OPENLINEAGE_IO = "https://openlineage.io/"


def _registry() -> tuple[Registry, set[str]]:
    docs = [json.loads(p.read_text()) for p in [SPEC_DIR / "OpenLineage.json", *sorted(SPEC_DIR.glob("facets/*.json"))]]
    registry = Registry().with_resources((d["$id"], Resource.from_contents(d)) for d in docs)
    return registry, {d["$id"] for d in docs}


REGISTRY, KNOWN = _registry()


def _facets(obj):
    """Every object carrying a _schemaURL, anywhere in the event."""
    if isinstance(obj, dict):
        if "_schemaURL" in obj:
            yield obj
        for v in obj.values():
            yield from _facets(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _facets(v)


def _errors(event: dict, *, custom_facets_allowed: bool) -> list[str]:
    errors = list(Draft202012Validator({"$ref": event["schemaURL"]}, registry=REGISTRY).iter_errors(event))
    for facet in _facets(event):
        url = facet["_schemaURL"]
        if url.split("#")[0] not in KNOWN:
            assert custom_facets_allowed and not url.startswith(OPENLINEAGE_IO), \
                f"facet schema not vendored or not standard: {url}"
            continue
        errors += Draft202012Validator({"$ref": url}, registry=REGISTRY).iter_errors(facet)
    return [f"{'/'.join(map(str, e.absolute_path))}: {e.message}" for e in errors]


@pytest.mark.parametrize("path", sorted(EVENT_TYPES_DIR.glob("*.json")), ids=lambda p: p.name)
def test_event_type_sample_is_valid(path):
    errors = _errors(json.loads(path.read_text()), custom_facets_allowed=False)
    assert not errors, "\n".join(errors)


def test_example_pipeline_is_valid():
    events = [json.loads(text) for text in read_events(EXAMPLE_PIPELINE)]
    assert events, "example-pipeline.jsonl is empty"
    problems = [f"line {n}: {e}" for n, event in enumerate(events, 1)
                for e in _errors(event, custom_facets_allowed=True)]
    assert not problems, "\n".join(problems[:20])
    times = [e["eventTime"] for e in events]
    assert times == sorted(times), "events must be in eventTime order (the order a topic would hold them)"

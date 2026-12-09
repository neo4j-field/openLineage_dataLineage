#!/usr/bin/env python3
"""Publish OpenLineage events from files to Kafka, keyed the way OpenLineage clients key them.

    python scripts/publish_events.py sample-events/event-types/ \\
        --bootstrap b-1.kafka.internal:9096 --kafka-config client.properties

    python scripts/publish_events.py sample-events/example-pipeline.jsonl --topic openlineage.events

Accepts .json files (one event each), .jsonl files (one event per line) and directories of both.
Use it to check the pipeline end to end (docs/5-verify.md), to replay archived events, or to load
events from a tool that cannot write to Kafka itself.

Keys follow the OpenLineage Kafka transport defaults, so a job's events (and its children's) land
on one partition and stay in order:
    run:<root or parent job namespace>/<name>   RunEvent
    job:<namespace>/<name>                      JobEvent
    dataset:<namespace>/<name>                  DatasetEvent

--kafka-config is a properties file of librdkafka settings (key=value per line), for example:
    security.protocol=SASL_SSL
    sasl.mechanism=SCRAM-SHA-512
    sasl.username=<user>
    sasl.password=<password>

Environment: KAFKA_BOOTSTRAP_SERVERS, KAFKA_CLIENT_CONFIG, OPENLINEAGE_TOPIC (default openlineage.events).
Needs: pip install confluent-kafka
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys

from confluent_kafka import Producer


def message_key(event: dict) -> str | None:
    if "run" in event and "job" in event:
        parent = (event["run"].get("facets") or {}).get("parent") or {}
        job = (parent.get("root") or {}).get("job") or parent.get("job") or event["job"]
        return f"run:{job['namespace']}/{job['name']}"
    if "job" in event:
        return f"job:{event['job']['namespace']}/{event['job']['name']}"
    if "dataset" in event:
        return f"dataset:{event['dataset']['namespace']}/{event['dataset']['name']}"
    return None


def read_events(paths: list[str]):
    files: list[pathlib.Path] = []
    for p in map(pathlib.Path, paths):
        files.extend(sorted([*p.glob("*.json"), *p.glob("*.jsonl")]) if p.is_dir() else [p])
    for f in files:
        if f.suffix == ".jsonl":
            for n, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
                if line.strip():
                    yield f"{f.name}:{n}", json.loads(line)
        else:
            yield f.name, json.loads(f.read_text(encoding="utf-8"))


def read_properties(path: str | None) -> dict[str, str]:
    props: dict[str, str] = {}
    if path:
        for line in pathlib.Path(path).read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#"):
                key, _, value = line.partition("=")
                props[key.strip()] = value.strip()
    return props


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("paths", nargs="+", help="event .json / .jsonl files or directories")
    ap.add_argument("--topic", default=os.environ.get("OPENLINEAGE_TOPIC", "openlineage.events"))
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS"))
    ap.add_argument("--kafka-config", default=os.environ.get("KAFKA_CLIENT_CONFIG"),
                    help="librdkafka properties file (TLS, SASL...)")
    ap.add_argument("--quiet", action="store_true", help="print only the summary")
    args = ap.parse_args()
    if not args.bootstrap:
        ap.error("set --bootstrap or KAFKA_BOOTSTRAP_SERVERS")

    config = {"acks": "all", "message.max.bytes": 5242880, "compression.type": "zstd",
              **read_properties(args.kafka_config), "bootstrap.servers": args.bootstrap}
    producer = Producer(config)
    failures: list[str] = []

    def delivered(err, msg):
        if err:
            failures.append(str(err))

    count = 0
    for label, event in read_events(args.paths):
        key = message_key(event)
        producer.produce(args.topic, key=key, value=json.dumps(event).encode(), on_delivery=delivered)
        producer.poll(0)
        count += 1
        if not args.quiet:
            print(f"{label:45s} key={key}")
    producer.flush(60)
    if failures:
        print("delivery failures:", *failures, sep="\n  ", file=sys.stderr)
        return 1
    print(f"published {count} event(s) to {args.topic}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

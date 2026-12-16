"""The schema at the door (slice 1's third "done when"): messages that break the contract are
refused at publish.

Each probe is bytes that the topic's schema (the generated contract, BINARY) can't read, built
the way a real mistake would make them:

- **`mcc-as-long`:** a producer whose schema retyped `mcc` from string to long, the change the
  Glue registry refused in phase 3 slice 4 (ADR 0041). Its bytes are valid Avro for its own
  schema, and not for the topic's.
- **`json`:** a JSON value sent to an Avro topic, phase 2's v1 envelope (ADR 0030).

Pub/Sub should answer each with INVALID_ARGUMENT and publish nothing (G6). A probe that gets
through is a failure, and its message will reach the BigQuery subscription (and from there the
dead-letter topic).
"""

from __future__ import annotations

import copy
import io
import json
from dataclasses import dataclass

import fastavro

TOPIC = "lhs-transactions"


def _retyped(schema: dict, name: str, avro_type: str) -> dict:
    out = copy.deepcopy(schema)
    for f in out["fields"]:
        if f["name"] == name:
            f["type"] = ["null", avro_type]
    return out


def probes(schema_json: str) -> dict[str, bytes]:
    schema = json.loads(schema_json)
    wrong = fastavro.parse_schema(_retyped(schema, "mcc", "long"))
    buf = io.BytesIO()
    record = {
        "id": "00000000-0000-4000-8000-000000000000",
        "mcc": 5411,
        "_landing_date": None,
    }
    fastavro.schemaless_writer(buf, wrong, record)
    return {
        "mcc-as-long": buf.getvalue(),
        "json": json.dumps({"id": "00000000-0000-4000-8000-000000000000", "mcc": "5411"}).encode(),
    }


@dataclass
class ProbeResult:
    name: str
    refused: bool
    detail: str


def run(publisher, project: str, schema_json: str, timeout_s: float = 30) -> list[ProbeResult]:
    """Publish each probe and wait for the answer; refused means INVALID_ARGUMENT."""
    from google.api_core import exceptions

    path = f"projects/{project}/topics/{TOPIC}"
    out = []
    for name, data in probes(schema_json).items():
        future = publisher.publish(path, data, probe=name)
        try:
            message_id = future.result(timeout=timeout_s)
        except exceptions.InvalidArgument as e:
            out.append(ProbeResult(name, True, str(e)))
        else:
            out.append(ProbeResult(name, False, f"published as message {message_id}"))
    return out


# --- slice 2: a message the schema accepts and a warehouse can't store ---------------------------

DEAD_SUBSCRIPTION = "lhs-transactions-dead"
PROBE_DAY = 10957  # 2000-01-01 as Avro's days since the epoch: a day no replay publishes
# 2026-12-16T00:00:00Z in nanoseconds. A producer that writes nanoseconds into a timestamp-micros
# field (Java's Instant, Go's UnixNano) sends a long, which Avro and so Pub/Sub accept, and which
# means the year 58,926: beyond BigQuery's TIMESTAMP (year 9999) and Snowflake's.
NANOS = 1_797_379_200 * 1_000_000_000


def dead_letter_record(probe_id: str) -> dict:
    return {
        "id": probe_id,
        "mcc": "5411",
        "authorized_at": NANOS,  # in microseconds' place: the bug
        "_landing_date": PROBE_DAY,
        "_event_seq": 0,
    }


def dead_letter_bytes(schema_json: str, probe_id: str) -> bytes:
    """Valid Avro for the topic's own schema: Pub/Sub must accept it (that's the point)."""
    schema = fastavro.parse_schema(json.loads(schema_json))
    record = {f["name"]: None for f in json.loads(schema_json)["fields"]}
    record.update(dead_letter_record(probe_id))
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, schema, record)
    return buf.getvalue()


@dataclass
class DeadLetter:
    published_id: str
    found: bool
    attributes: dict[str, str]
    waited_s: float


def is_probe(attributes: dict[str, str], probe_id: str) -> bool:
    return attributes.get("probe_id") == probe_id


def dead_letter(
    publisher, subscriber, project: str, schema_json: str, probe_id: str, replay_id: str,
    timeout_s: float = 900, poll_s: float = 15, log=print,
) -> DeadLetter:  # fmt: skip
    """Publish the probe, then pull the dead-letter subscription until it arrives there. Only
    the probe is acknowledged; anything else is handed back at once (ack deadline 0)."""
    import time

    topic = f"projects/{project}/topics/{TOPIC}"
    data = dead_letter_bytes(schema_json, probe_id)
    published = publisher.publish(
        topic, data, transaction_id=probe_id, replay_id=replay_id, probe_id=probe_id,
        probe="nanos-in-micros",
    ).result(timeout=30)  # fmt: skip
    log(f"published {published} (probe {probe_id}); waiting for the dead-letter topic")
    sub = subscriber.subscription_path(project, DEAD_SUBSCRIPTION)
    start = time.monotonic()
    while time.monotonic() - start < timeout_s:
        resp = subscriber.pull(subscription=sub, max_messages=50, timeout=30)
        mine = [m for m in resp.received_messages if is_probe(dict(m.message.attributes), probe_id)]
        others = [m.ack_id for m in resp.received_messages if m not in mine]
        if others:
            subscriber.modify_ack_deadline(subscription=sub, ack_ids=others, ack_deadline_seconds=0)
        if mine:
            subscriber.acknowledge(subscription=sub, ack_ids=[m.ack_id for m in mine])
            attrs = dict(mine[0].message.attributes)
            return DeadLetter(published, True, attrs, time.monotonic() - start)
        time.sleep(poll_s)
    return DeadLetter(published, False, {}, time.monotonic() - start)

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

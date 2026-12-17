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
from decimal import Decimal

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


def _encode(schema: dict, values: dict) -> bytes:
    record = {f["name"]: None for f in schema["fields"]}
    record.update(values)
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, fastavro.parse_schema(schema), record)
    return buf.getvalue()


def dead_letter_bytes(schema_json: str, probe_id: str) -> bytes:
    """Valid Avro for the topic's own schema: Pub/Sub must accept it (that's the point)."""
    return _encode(json.loads(schema_json), dead_letter_record(probe_id))


# A producer on decimal(38,2) where the contract says decimal(18,2). Avro's binary decimal is the
# unscaled value's bytes and carries no precision, so the bytes are valid for the topic's schema
# and Pub/Sub accepts them. BigQuery's NUMERIC (29 integer digits) stores 10^17; Snowflake's
# NUMBER(18,2) (16) can't, so the pipe refuses the file: the opposite split from the timestamp.
REFUSAL_DAY = PROBE_DAY + 1  # 2000-01-02
TOO_BIG = Decimal("100000000000000000.00")  # 10^17, 18 integer digits


def refusal_bytes(schema_json: str, probe_id: str) -> bytes:
    wide = _retyped_decimal(json.loads(schema_json), "amount", precision=38)
    values = {
        "id": probe_id,
        "amount": TOO_BIG,
        "currency": "USD",
        "_landing_date": REFUSAL_DAY,
        "_event_seq": 0,
    }
    return _encode(wide, values)


def _retyped_decimal(schema: dict, name: str, precision: int) -> dict:
    out = copy.deepcopy(schema)
    for f in out["fields"]:
        if f["name"] == name:
            f["type"] = [dict(t, precision=precision) if isinstance(t, dict) else t
                         for t in f["type"]]  # fmt: skip
    return out


def publish_refusal(publisher, project: str, schema_json: str, probe_id: str, replay_id: str):
    topic = f"projects/{project}/topics/{TOPIC}"
    return publisher.publish(
        topic, refusal_bytes(schema_json, probe_id), transaction_id=probe_id,
        replay_id=replay_id, probe_id=probe_id, probe="decimal-38-in-18",
    ).result(timeout=30)  # fmt: skip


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


# --- slice 3: the stall drill's message ----------------------------------------------------------

# A stalled subscription with nothing to deliver has no backlog, so the stall alert's drill needs a
# message in flight. This one is valid everywhere: both warehouses store it, on a landing day no
# replay publishes (2000-01-03), so no checked day is touched. It shows the stall lost nothing:
# BigQuery has it at once, Snowflake only after the grant is back.
STALL_DAY = PROBE_DAY + 2  # 2000-01-03
STALL_AT = 946_857_600 * 1_000_000  # 2000-01-03T00:00:00Z in microseconds, as the contract says
# Snowflake is checked every 5 minutes, not every 30 s. This was chosen believing LHS_WH a
# standard X-Small with a 60 s auto-suspend, which a 30 s poll keeps up (estimated 0.47 credits
# for the first drill). LHS_WH is in fact an adaptive warehouse billed per query: the first
# drill's 63 queries used 0.035 credits (docs/cost.md 3c, "Correction"). Five minutes stays: it
# costs nothing in detection, and it is right for a standard warehouse on a rebuilt account.
SNOWFLAKE_EVERY = 300


def stall_record(probe_id: str) -> dict:
    return {
        "id": probe_id,
        "mcc": "5411",
        "type": "purchase",
        "amount": Decimal("1.00"),
        "currency": "USD",
        "authorized_at": STALL_AT,
        "_landing_date": STALL_DAY,
        "_event_seq": 0,
    }


def stall_bytes(schema_json: str, probe_id: str) -> bytes:
    return _encode(json.loads(schema_json), stall_record(probe_id))


def publish_stall(publisher, project: str, schema_json: str, probe_id: str, replay_id: str) -> str:
    topic = f"projects/{project}/topics/{TOPIC}"
    return publisher.publish(
        topic, stall_bytes(schema_json, probe_id), transaction_id=probe_id,
        replay_id=replay_id, probe_id=probe_id, probe="stall-drill",
    ).result(timeout=30)  # fmt: skip


def wait_for(
    found: dict, timeout_s: float, poll_s: float = 30, every: dict | None = None, log=print,
    clock=None, sleep=None,
):  # fmt: skip
    """Poll each side's `found()` until it is true or time runs out; the seconds each took to
    arrive, None for a side that never did. `every` spaces one side's checks further apart than
    `poll_s` (Snowflake: each check resumes the warehouse, see SNOWFLAKE_EVERY). `clock` and
    `sleep` are for tests."""
    import time

    clock, sleep = clock or time.monotonic, sleep or time.sleep
    every = every or {}
    start, arrived = clock(), dict.fromkeys(found)
    last: dict = {}
    while True:
        for side, check in found.items():
            due = side not in last or clock() - last[side] >= every.get(side, 0)
            if arrived[side] is None and due:
                last[side] = clock()
            else:
                continue
            if check():
                arrived[side] = clock() - start
                log(f"{side}: arrived after {arrived[side]:.0f} s")
        if all(v is not None for v in arrived.values()) or clock() - start >= timeout_s:
            return arrived
        sleep(poll_s)

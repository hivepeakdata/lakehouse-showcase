"""`gcp refuse`'s probes are bytes the contract can't read, and the verdict follows the answer."""

from __future__ import annotations

import io
import json

import fastavro
import pytest
from expense_sim.avro import SCHEMA_PATH
from google.api_core import exceptions

from lhs_gcp import probe

SCHEMA = SCHEMA_PATH.read_text()


@pytest.mark.parametrize("name", ["mcc-as-long", "json"])
def test_each_probe_breaks_the_contract(name):
    """Unreadable with the topic's schema: decoding fails, or leaves bytes over."""
    data = probe.probes(SCHEMA)[name]
    buf = io.BytesIO(data)
    try:
        fastavro.schemaless_reader(buf, fastavro.parse_schema(json.loads(SCHEMA)), None)
    except Exception:  # noqa: BLE001 - fastavro raises whatever the bytes cause
        return
    assert buf.tell() != len(data), "the probe is a valid message for the contract"


def test_the_mcc_probe_is_valid_for_the_producers_own_schema():
    wrong = fastavro.parse_schema(probe._retyped(json.loads(SCHEMA), "mcc", "long"))
    data = probe.probes(SCHEMA)["mcc-as-long"]
    assert fastavro.schemaless_reader(io.BytesIO(data), wrong, None)["mcc"] == 5411


class FakeFuture:
    def __init__(self, error: Exception | None) -> None:
        self.error = error

    def result(self, timeout: float) -> str:
        if self.error:
            raise self.error
        return "123"


class FakePublisher:
    def __init__(self, error: Exception | None) -> None:
        self.error, self.sent = error, []

    def publish(self, topic: str, data: bytes, **attrs: str) -> FakeFuture:
        self.sent.append((topic, attrs["probe"]))
        return FakeFuture(self.error)


def test_refused_means_invalid_argument():
    publisher = FakePublisher(exceptions.InvalidArgument("Invalid data in message"))
    results = probe.run(publisher, "p", SCHEMA)
    assert [r.refused for r in results] == [True, True]
    assert publisher.sent == [
        ("projects/p/topics/lhs-transactions", "mcc-as-long"),
        ("projects/p/topics/lhs-transactions", "json"),
    ]


def test_a_published_probe_is_a_failure_and_other_errors_propagate():
    assert not any(r.refused for r in probe.run(FakePublisher(None), "p", SCHEMA))
    with pytest.raises(exceptions.PermissionDenied):
        probe.run(FakePublisher(exceptions.PermissionDenied("no")), "p", SCHEMA)


def test_the_dead_letter_probe_is_valid_for_the_topics_schema():
    """It must pass the schema at publish (unlike the refusal probes): it is the topic's own
    schema's bytes. Read back without logical types, it carries nanoseconds where micros go."""
    from expense_sim import avro as _avro
    from expense_sim.config import load_spec

    spec = load_spec()
    (platform,) = spec.platforms
    schema_json = _avro.avro_schema_json(spec, platform)
    data = probe.dead_letter_bytes(schema_json, "p-1")
    plain = json.loads(schema_json)
    for f in plain["fields"]:  # the same schema with logical types dropped: raw longs and ints
        f["type"] = [t["type"] if isinstance(t, dict) else t for t in f["type"]]
    rec = fastavro.schemaless_reader(io.BytesIO(data), fastavro.parse_schema(plain))
    assert rec["id"] == "p-1" and rec["_landing_date"] == probe.PROBE_DAY == 10957
    assert rec["authorized_at"] == probe.NANOS
    # As microseconds it is beyond year 9999, BigQuery's last TIMESTAMP.
    assert probe.NANOS > 253_402_300_799_999_999


def test_only_the_probe_is_matched():
    assert probe.is_probe({"probe_id": "a"}, "a")
    assert not probe.is_probe({"probe_id": "b"}, "a") and not probe.is_probe({}, "a")


def test_the_refusal_probe_is_valid_for_the_topics_schema_and_too_big_for_its_precision():
    """Avro's binary decimal carries no precision: the topic's own schema reads it back."""
    from decimal import Decimal

    from expense_sim import avro as _avro
    from expense_sim.config import load_spec

    spec = load_spec()
    (platform,) = spec.platforms
    schema_json = _avro.avro_schema_json(spec, platform)
    data = probe.refusal_bytes(schema_json, "p-2")
    rec = fastavro.schemaless_reader(
        io.BytesIO(data), fastavro.parse_schema(json.loads(schema_json))
    )
    assert rec["id"] == "p-2" and rec["amount"] == Decimal("100000000000000000.00")
    assert len(str(int(rec["amount"]))) == 18 > 18 - 2  # more integer digits than NUMBER(18,2)


def test_the_stall_probe_is_valid_and_on_its_own_day():
    """Both warehouses must store it: the contract's own schema reads it back with real values."""
    from datetime import UTC, date, datetime
    from decimal import Decimal

    from expense_sim import avro as _avro
    from expense_sim.config import load_spec

    spec = load_spec()
    (platform,) = spec.platforms
    schema_json = _avro.avro_schema_json(spec, platform)
    rec = fastavro.schemaless_reader(
        io.BytesIO(probe.stall_bytes(schema_json, "p-3")),
        fastavro.parse_schema(json.loads(schema_json)),
    )
    assert rec["id"] == "p-3" and rec["amount"] == Decimal("1.00")
    assert rec["_landing_date"] == date(2000, 1, 3)
    assert rec["authorized_at"] == datetime(2000, 1, 3, tzinfo=UTC)
    # Not a day another probe uses.
    assert probe.STALL_DAY not in (probe.PROBE_DAY, probe.REFUSAL_DAY)


def test_wait_for_reports_each_side_and_gives_up():
    now = [0.0]
    seen = {"bigquery": iter([True]), "snowflake": iter([False, False, True])}
    arrived = probe.wait_for(
        {k: (lambda it=it: next(it)) for k, it in seen.items()},
        timeout_s=1000, poll_s=30, log=lambda _: None,
        clock=lambda: now[0], sleep=lambda s: now.__setitem__(0, now[0] + s),
    )  # fmt: skip
    assert arrived == {"bigquery": 0.0, "snowflake": 60.0}

    now[0] = 0.0
    never = probe.wait_for(
        {"snowflake": lambda: False}, timeout_s=90, poll_s=30, log=lambda _: None,
        clock=lambda: now[0], sleep=lambda s: now.__setitem__(0, now[0] + s),
    )  # fmt: skip
    assert never == {"snowflake": None}


def test_wait_for_spaces_a_sides_checks():
    """Snowflake checked every 300 s while BigQuery is checked every 30 s: each Snowflake check
    resumes a warehouse whose auto-suspend is 60 s."""
    now, calls = [0.0], []

    def sf():
        calls.append(now[0])
        return now[0] >= 600

    arrived = probe.wait_for(
        {"bigquery": lambda: False, "snowflake": sf}, timeout_s=650, poll_s=30,
        every={"snowflake": 300}, log=lambda _: None,
        clock=lambda: now[0], sleep=lambda s: now.__setitem__(0, now[0] + s),
    )  # fmt: skip
    assert calls == [0.0, 300.0, 600.0]
    assert arrived == {"bigquery": None, "snowflake": 600.0}

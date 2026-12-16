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

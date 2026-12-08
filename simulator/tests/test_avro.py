"""The Kafka contract (phase 3 slice 4, ADR 0041): Avro generated from the spec, framed in the
Glue Schema Registry's wire format. No broker, no AWS: the registry's id is a fixed UUID here.
"""

from __future__ import annotations

import json
import uuid
from datetime import date

import pytest
from typer.testing import CliRunner

from expense_sim import avro, cli
from expense_sim import stream as st
from expense_sim.config import load_spec

from .conftest import PLATFORM, Run
from .test_stream import BEFORE_RENAME, DAY, RENAME, FakeSink, landing_day

VERSION = uuid.UUID("0b8f7e6a-1c2d-4e5f-8a9b-0c1d2e3f4a5b")


@pytest.fixture(scope="module")
def spec():
    return load_spec()


@pytest.fixture(scope="module")
def schema_json(spec) -> str:
    return avro.avro_schema_json(spec, PLATFORM)


def test_committed_schema_is_the_generated_one(schema_json):
    # CI's check that contracts/kafka/ follows the spec (as for _silver.yml and the ODCS files).
    assert avro.SCHEMA_PATH.read_text() == schema_json
    result = CliRunner().invoke(cli.app, ["avro-schema", "--check"])
    assert result.exit_code == 0, result.output


def test_fields_are_the_landing_row_in_bronze_order_all_nullable(spec, schema_json):
    schema = json.loads(schema_json)
    names = [f["name"] for f in schema["fields"]]
    table = spec.platforms[PLATFORM].table("transactions")
    data = [c.name for c in table.columns]
    i = data.index("merchant_name")
    data.insert(i + 1, "merchant_descriptor")  # the rename's new name right after the old
    meta = [c.name for c in spec.output.metadata_columns]
    assert names == data + meta + ["_landing_date", "_event_seq"]
    assert all(f["type"][0] == "null" and f["default"] is None for f in schema["fields"])
    assert schema["lhs.contract_version"] == table.contract_version


def test_types_follow_the_spec(schema_json):
    by_name = {f["name"]: f["type"][1] for f in json.loads(schema_json)["fields"]}
    assert by_name["id"] == "string"
    assert by_name["amount"] == {
        "type": "bytes",
        "logicalType": "decimal",
        "precision": 18,
        "scale": 2,
    }
    assert by_name["updated_at"] == {"type": "long", "logicalType": "timestamp-micros"}
    assert by_name["transaction_date"] == {"type": "int", "logicalType": "date"}
    assert by_name["_event_seq"] == "long"


def test_frame_writes_the_registry_header():
    value = avro.frame(b"body", VERSION)
    assert value[0] == 3 and value[1] == 0  # header version, no compression
    assert value[2:18] == VERSION.bytes  # most significant half first, as Java's UUID
    assert avro.unframe(value) == (VERSION, b"body")
    with pytest.raises(ValueError, match="header version"):
        avro.unframe(b'{"id": "not framed"}')
    with pytest.raises(ValueError, match="compressed"):
        avro.unframe(bytes([3, 5]) + VERSION.bytes + b"zlib")


@pytest.mark.parametrize("day", [DAY, BEFORE_RENAME, RENAME])
def test_avro_values_round_trip_to_the_landing_row(run: Run, schema_json, day: date):
    df = landing_day(run, day)
    sink = FakeSink()
    st.stream_days(
        sink,
        str(run.landing),
        PLATFORM,
        [day],
        speed=0,
        seed=42,
        encoder=avro.AvroEncoder(schema_json, VERSION),
    )
    assert len(sink.messages) == df.height
    rows = {(r["id"], r["updated_at"], r["_op"]): r for r in df.to_dicts()}
    absent = {"merchant_name", "merchant_descriptor"} - set(df.columns)
    for seq, m in enumerate(sink.messages):
        version, record = avro.decode(schema_json, m.value)
        assert version == VERSION
        assert record["_landing_date"] == day and record["_event_seq"] == seq
        row = rows[(record["id"], record["updated_at"], record["_op"])]
        assert {k: record[k] for k in row} == row  # every value exactly, to the microsecond
        assert all(record[a] is None for a in absent)  # the other side of the rename is null


def test_avro_and_json_carry_the_same_rows(run: Run, schema_json):
    def replay(encoder):
        sink = FakeSink()
        st.stream_days(sink, str(run.landing), PLATFORM, [DAY], speed=0, seed=42, encoder=encoder)
        return sink.messages

    as_json, as_avro = replay(None), replay(avro.AvroEncoder(schema_json, VERSION))
    assert [(m.key, m.timestamp_ms) for m in as_json] == [(m.key, m.timestamp_ms) for m in as_avro]
    assert sum(len(m.value) for m in as_avro) < sum(len(m.value) for m in as_json)


def test_a_landing_column_missing_from_the_schema_fails(run: Run, schema_json):
    df = landing_day(run, DAY).with_columns(surprise=1)
    rows = st.replay_order(df, DAY, None, 0, 0).drop("_release_us")
    with pytest.raises(ValueError, match="surprise"):
        avro.AvroEncoder(schema_json, VERSION).values(rows, DAY)


def test_cli_replays_avro_on_v2_with_a_given_version_id(monkeypatch, run: Run, schema_json):
    sink = FakeSink()
    monkeypatch.setattr(st, "KafkaSink", lambda *_a: sink)
    args = ["stream", "--bootstrap", "b:9098", "--from", str(DAY), "--speed", "0"]
    args += ["--landing", str(run.landing), "--schema-version-id", str(VERSION)]
    result = CliRunner().invoke(cli.app, args)
    assert result.exit_code == 0, result.output
    assert set(sink.topics) == {"lhs.transactions.v2"}
    assert {avro.unframe(m.value)[0] for m in sink.messages} == {VERSION}


def test_producer_looks_up_the_id_of_its_exact_definition(monkeypatch, schema_json):
    calls = []

    class FakeGlue:
        class exceptions:  # noqa: N801 - boto3's shape
            EntityNotFoundException = KeyError

        def get_schema_by_definition(self, **kw):
            calls.append(kw)
            return {"SchemaVersionId": str(VERSION), "Status": "AVAILABLE"}

    import boto3

    monkeypatch.setattr(boto3, "client", lambda *_a, **_k: FakeGlue())
    assert avro.resolve_version_id(schema_json, "us-west-2") == VERSION
    assert calls == [
        {
            "SchemaId": {"RegistryName": "lhs", "SchemaName": "lhs.transactions.v2"},
            "SchemaDefinition": schema_json,
        }
    ]


def test_create_topic_fails_before_kafka_on_a_rejected_schema(monkeypatch):
    sinks = []
    monkeypatch.setattr(st, "KafkaSink", lambda *_a: sinks.append(FakeSink()) or sinks[-1])

    def rejected(_schema, _region):
        raise RuntimeError("lhs.transactions.v2 version x: FAILURE")

    monkeypatch.setattr(avro, "resolve_version_id", rejected)
    result = CliRunner().invoke(cli.app, ["stream", "--bootstrap", "b:9098", "--create-only"])
    assert result.exit_code != 0 and "FAILURE" in str(result.exception)
    assert sinks == []  # no topic, so the window's Glue job never starts

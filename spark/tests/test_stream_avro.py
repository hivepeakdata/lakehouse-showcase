"""The Avro stream (phase 3 slice 4, ADR 0041): `lhs.transactions.v2` values are Avro behind the
Glue Schema Registry's header, decoded by `lhs_stream.values.AvroValues`.

Messages are framed by the producer's own encoder (`expense_sim.avro`) with a fixed schema
version id standing in for the registry's; a file source stands in for Kafka. No broker, no
network, no AWS.
"""

from __future__ import annotations

import io
import json
import uuid
from datetime import date

import fastavro
import pytest
from expense_sim import avro
from expense_sim.config import load_spec as load_sim_spec
from pyspark.sql import functions as F

from lhs_bronze.bronze import run_day
from lhs_bronze.bronze import table_ident as bronze_ident
from lhs_bronze.landing import Landing
from lhs_stream.check import check_day, checksum
from lhs_stream.job import parse, start
from lhs_stream.registry import writer_schemas
from lhs_stream.schema import TABLE, compared_columns
from lhs_stream.values import AvroValues
from tests import stream_messages as sm
from tests.conftest import PLATFORM, SPEC_PATH
from tests.test_stream import BATCH, DAYS, stream_catalog

V1 = uuid.UUID("11111111-2222-4333-8444-555555555555")
V2 = uuid.UUID("66666666-7777-4888-9999-aaaaaaaaaaaa")
DAY = DAYS[0]


@pytest.fixture(scope="module")
def schema_json() -> str:
    return avro.avro_schema_json(load_sim_spec(SPEC_PATH), PLATFORM)


@pytest.fixture(scope="module")
def values(schema_json) -> AvroValues:
    return AvroValues({V1: schema_json}, schema_json)


def avro_day(landing_root, day: date, schema_json: str, version=V1, topic=None):
    encoder = avro.AvroEncoder(schema_json, version)
    return sm.landing_day(topic or sm.Topic(avro.TOPIC), landing_root, PLATFORM, day, encoder)


@pytest.mark.parametrize("day", [DAYS[0], DAYS[1]], ids=["merchant_name", "merchant_descriptor"])
def test_avro_day_equals_bronze(spark, spec, landing_root, catalog, tmp_path, schema_json, day):
    run_day(spark, Landing.open(landing_root, PLATFORM), spec, catalog, day, "r")
    rows = avro_day(landing_root, day, schema_json)
    batch = sm.static_batch(spark, rows, tmp_path / "b.parquet")
    parsed = parse(batch, spec, 3, "run-a", AvroValues({V1: schema_json}, schema_json))
    assert parsed.filter(F.col("_parse_error").isNotNull()).count() == 0
    bronze = spark.table(bronze_ident(catalog, TABLE)).filter(F.col("_landing_date") == day)
    cols = compared_columns(spec)
    assert checksum(parsed, cols) == checksum(bronze, cols)
    assert bronze.select(cols).exceptAll(parsed.select(cols)).isEmpty()
    assert parsed.first()["_topic"] == "lhs.transactions.v2"


def test_avro_and_json_parse_to_the_same_rows(spark, spec, landing_root, tmp_path, schema_json):
    as_json = parse(
        sm.static_batch(
            spark, sm.landing_day(sm.Topic(), landing_root, PLATFORM, DAY), tmp_path / "j"
        ),
        spec,
        0,
        "r",
    )
    rows = avro_day(landing_root, DAY, schema_json)
    as_avro = parse(
        sm.static_batch(spark, rows, tmp_path / "a"),
        spec,
        0,
        "r",
        AvroValues({V1: schema_json}, schema_json),
    )
    cols = [*compared_columns(spec), "_event_seq"]
    assert checksum(as_json, cols) == checksum(as_avro, cols)


def framed(schema_json: str, record: dict, version=V1) -> bytes:
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, fastavro.parse_schema(json.loads(schema_json)), record)
    return avro.frame(buf.getvalue(), version)


def test_a_value_that_does_not_decode_is_kept(spark, spec, landing_root, tmp_path, schema_json):
    good = avro_day(landing_root, DAY, schema_json)[0].value
    _, record = avro.decode(schema_json, good)
    body = good[avro.HEADER_SIZE :]
    cases = {
        "good": good,
        "json, no header": b'{"id": "x"}',
        "wrong header version": bytes([2, 0]) + V1.bytes + body,
        "compressed": bytes([3, 5]) + V1.bytes + body,
        "unknown version": avro.frame(body, V2),
        "header only": avro.frame(b"", V1),
        "garbage body": avro.frame(b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff", V1),
        "no landing day": framed(schema_json, dict(record, _landing_date=None)),
        "null": None,
    }
    topic = sm.Topic(avro.TOPIC)
    rows = [topic.publish(b"k", v, 0) for v in cases.values()]
    parsed = parse(
        sm.static_batch(spark, rows, tmp_path / "b.parquet"),
        spec,
        0,
        "r",
        AvroValues({V1: schema_json}, schema_json),
    )
    got = sorted(parsed.collect(), key=lambda r: (r["_kafka_partition"], r["_offset"]))
    assert len(got) == len(cases)  # nothing dropped
    by_name = dict(zip(cases, got, strict=True))
    errors = {name: r["_parse_error"] for name, r in by_name.items()}
    assert errors == {
        "good": None,
        "json, no header": "not a Glue Schema Registry Avro message (header)",
        "wrong header version": "not a Glue Schema Registry Avro message (header)",
        "compressed": "not a Glue Schema Registry Avro message (header)",
        "unknown version": "unknown schema version",
        "header only": "not a Glue Schema Registry Avro message (header)",
        "garbage body": "malformed Avro",
        "no landing day": "no _landing_date",
        "null": "null value",
    }
    import base64

    for name, value in cases.items():
        expect = None if name == "good" or value is None else base64.b64encode(value).decode()
        assert by_name[name]["_raw"] == expect, name
    assert by_name["no landing day"]["id"] == record["id"]  # what did decode is kept too


def test_an_older_writer_reads_as_the_latest_schema(
    spark, spec, landing_root, tmp_path, schema_json
):
    """BACKWARD compatibility: version 2 adds a nullable field; messages written with version 1
    and version 2 both decode, into version 2's shape (Avro schema resolution)."""
    evolved = json.loads(schema_json)
    evolved["fields"].append({"name": "loyalty_tier", "type": ["null", "string"], "default": None})
    v2_json = json.dumps(evolved, indent=2) + "\n"
    topic = sm.Topic(avro.TOPIC)
    old = avro_day(landing_root, DAY, schema_json, V1, topic)[:5]
    _, record = avro.decode(schema_json, old[0].value)
    new = topic.publish(b"k", framed(v2_json, dict(record, loyalty_tier="gold"), V2), 0)
    batch = sm.static_batch(spark, [*old, new], tmp_path / "b.parquet")
    decoder = AvroValues({V1: schema_json, V2: v2_json}, v2_json)
    df = batch.select(decoder.struct(F.col("value"), None).alias("v"))
    tiers = [r["v"]["loyalty_tier"] for r in df.collect()]
    assert tiers == [None] * 5 + ["gold"]
    parsed = parse(batch, spec, 0, "r", decoder)
    assert parsed.filter(F.col("_parse_error").isNotNull()).count() == 0


def test_stream_check_passes_for_an_avro_day(spark, spec, landing_root, tmp_path, schema_json):
    catalog = stream_catalog(spark, tmp_path / "wh", spec)
    source_dir = tmp_path / "source"
    rows = avro_day(landing_root, DAY, schema_json)
    for i, chunk in enumerate(sm.chunks(rows, BATCH)):
        sm.write_batch(chunk, source_dir / f"{i:04d}.parquet", mtime=1e9 + i)
    source = (
        spark.readStream.schema(sm.KAFKA_DDL)
        .option("maxFilesPerTrigger", 1)
        .parquet(str(source_dir))
    )
    query, writer = start(
        spark,
        source,
        catalog,
        spec,
        str(tmp_path / "cp"),
        "run-v2",
        {"availableNow": True},
        values=AvroValues({V1: schema_json}, schema_json),
    )
    query.awaitTermination()
    assert sum(r.parse_errors for r in writer.results) == 0
    run_day(spark, Landing.open(landing_root, PLATFORM), spec, catalog, DAY, "bronze")
    result = check_day(spark, catalog, spec, DAY)
    assert result.ok, result.summary()
    assert result.stream_rows == result.bronze_rows > 0


class FakeGlue:
    """`list_schema_versions` and `get_schema_version`, as boto3's Glue client answers them."""

    def __init__(self, versions: dict[uuid.UUID, tuple[int, str, str]]) -> None:
        self.versions = versions

    def get_paginator(self, name: str):
        assert name == "list_schema_versions"
        versions = self.versions

        class Pages:
            def paginate(self, SchemaId):  # noqa: N803 - boto3's casing
                assert SchemaId == {"RegistryName": "lhs", "SchemaName": "lhs.transactions.v2"}
                yield {
                    "Schemas": [
                        {"SchemaVersionId": str(v), "VersionNumber": n, "Status": s}
                        for v, (n, s, _) in versions.items()
                    ]
                }

        return Pages()

    def get_schema_version(self, SchemaId, SchemaVersionNumber):  # noqa: N803
        assert SchemaId["SchemaName"] == "lhs.transactions.v2"
        ((vid, (n, status, definition)),) = [
            (v, t) for v, t in self.versions.items() if t[0] == SchemaVersionNumber["VersionNumber"]
        ]
        return {
            "SchemaVersionId": str(vid),
            "VersionNumber": n,
            "Status": status,
            "SchemaDefinition": definition,
        }


def test_writer_schemas_are_the_available_versions_and_the_latest_reads():
    fake = FakeGlue(
        {
            V1: (1, "AVAILABLE", "one"),
            V2: (2, "AVAILABLE", "two"),
            uuid.UUID(int=7): (3, "FAILURE", "bad"),
        }
    )
    writers, reader = writer_schemas("lhs.transactions.v2", "us-west-2", client=fake)
    assert writers == {V1: "one", V2: "two"} and reader == "two"
    with pytest.raises(RuntimeError, match="no available"):
        writer_schemas("lhs.transactions.v2", "us-west-2", client=FakeGlue({}))

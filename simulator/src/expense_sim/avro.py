"""The Kafka contract: Avro for `lhs.transactions.v2`, generated from `platforms.yml` (ADR 0041).

The message value is the same landing row of `transactions` that v1 carried as JSON (ADR 0030):
every data column (both sides of a rename, whichever the day has), the metadata columns, then
`_landing_date` and `_event_seq`. Only the envelope changes.

- **The schema is generated, never hand-written.** `avro_schema_json` builds it from the spec;
  `contracts/kafka/lhs.transactions.v2.avsc` is that output, committed so Terraform can register
  it (terraform/lakehouse/schema_registry.tf) and CI can check it is up to date
  (tests/test_avro.py), as `_silver.yml` and the ODCS files are.
- **Every field is a union with null and defaults to null,** as in bronze: the simulator injects
  nulls on purpose, and a field with a default keeps additions BACKWARD compatible.
- **Types:** uuid and string -> string; integer -> long; decimal(p,s) -> bytes with the decimal
  logical type; timestamp_utc -> long with timestamp-micros (an instant, as landing's are); date
  -> int with date. Spark's `from_avro` reads these back as exactly bronze's types.
- **Wire format: the Glue Schema Registry's.** Each value is a header, then the Avro binary body:
  byte 0 is the header version (3), byte 1 compression (0, none), bytes 2-17 the schema version
  id (a UUID, most significant half first), as the registry's SerDe library writes it
  (awslabs/aws-glue-schema-registry, SerializationDataEncoder; checked in slice 4). AWS has no
  Python serializer, so `frame` writes the header itself; consumers in any language read it.

**Plain Avro for Pub/Sub (phase 5, D4).** The same body without the header: a Pub/Sub topic
with a schema and BINARY encoding takes the record itself, and checks it at publish. `AvroEncoder`
without a version id writes that.

Registration is not the producer's job: Terraform registers each schema version and the registry
refuses an incompatible one (BACKWARD). The producer only looks up the id of the version whose
definition is exactly its own (`resolve_version_id`), so it can't publish an unregistered schema.
"""

from __future__ import annotations

import io
import json
import re
import uuid
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

from expense_sim.config import Spec

TOPIC = "lhs.transactions.v2"
REGISTRY = "lhs"
SCHEMA_NAME = TOPIC  # one registry schema per topic, the registry's own default naming
TABLE = "transactions"
REPO = Path(__file__).resolve().parents[3]
SCHEMA_PATH = REPO / "contracts" / "kafka" / f"{TOPIC}.avsc"

HEADER_VERSION = 3
COMPRESSION_NONE = 0
HEADER_SIZE = 18  # version byte, compression byte, 16-byte schema version id

PRODUCER_FIELDS: tuple[tuple[str, str], ...] = (
    ("_landing_date", "date"),
    ("_event_seq", "integer"),
)
"""What `sim stream` adds to each landing row (ADR 0030)."""

_DECIMAL_RE = re.compile(r"^decimal\((\d+),(\d+)\)$")
_SIMPLE: dict[str, Any] = {
    "uuid": "string",
    "string": "string",
    "integer": "long",
    "boolean": "boolean",
    "date": {"type": "int", "logicalType": "date"},
    "timestamp_utc": {"type": "long", "logicalType": "timestamp-micros"},
}


def avro_type(data_type: str) -> Any:
    if data_type in _SIMPLE:
        return _SIMPLE[data_type]
    m = _DECIMAL_RE.match(data_type)
    if m:
        p, s = int(m.group(1)), int(m.group(2))
        return {"type": "bytes", "logicalType": "decimal", "precision": p, "scale": s}
    raise ValueError(f"unknown data_type {data_type!r}")


def message_columns(spec: Spec, platform: str) -> list[tuple[str, str, str | None]]:
    """(name, data_type, pii) in bronze's order: each renamed column right after its original,
    then the metadata columns, then the producer's own."""
    table = spec.platforms[platform].table(TABLE)
    renames = [d for d in spec.corruption.schema_drift if d.table == TABLE]
    cols: list[tuple[str, str, str | None]] = []
    for c in table.columns:
        cols.append((c.name, c.data_type, c.pii))
        cols.extend((d.to, c.data_type, c.pii) for d in renames if d.from_ == c.name)
    cols.extend((c.name, c.data_type, None) for c in spec.output.metadata_columns)
    cols.extend((n, t, None) for n, t in PRODUCER_FIELDS)
    return cols


def avro_schema(spec: Spec, platform: str) -> dict[str, Any]:
    table = spec.platforms[platform].table(TABLE)
    fields = []
    for name, data_type, pii in message_columns(spec, platform):
        f: dict[str, Any] = {"name": name, "type": ["null", avro_type(data_type)], "default": None}
        if pii:
            f["lhs.pii"] = pii
        fields.append(f)
    return {
        "type": "record",
        "name": "TransactionEvent",
        "namespace": "com.lhs.expense_product",
        "doc": (
            f"One landing row of {platform}.{TABLE} as `sim stream` replays it (ADR 0041). "
            "Generated from simulator/config/platforms.yml; do not edit."
        ),
        "lhs.platform": platform,
        "lhs.table": TABLE,
        "lhs.contract_version": table.contract_version,
        "fields": fields,
    }


def avro_schema_json(spec: Spec, platform: str) -> str:
    """The exact text registered and committed: the producer looks its id up by this text."""
    return json.dumps(avro_schema(spec, platform), indent=2) + "\n"


# ---------------------------------------------------------------- wire format


def frame(body: bytes, version_id: uuid.UUID) -> bytes:
    return bytes([HEADER_VERSION, COMPRESSION_NONE]) + version_id.bytes + body


def unframe(value: bytes) -> tuple[uuid.UUID, bytes]:
    if len(value) < HEADER_SIZE or value[0] != HEADER_VERSION:
        raise ValueError("not a Glue Schema Registry message (header version byte != 3)")
    if value[1] != COMPRESSION_NONE:
        raise ValueError(f"compressed messages are not used here (compression byte {value[1]})")
    return uuid.UUID(bytes=value[2:HEADER_SIZE]), value[HEADER_SIZE:]


class AvroEncoder:
    """Encodes ordered landing rows as Avro values (fastavro, schemaless bodies).

    With a registry `version_id` each value is framed for the Glue Schema Registry (Kafka, ADR
    0041); with None it is the plain Avro binary body (Pub/Sub's BINARY encoding, phase 5 D4).
    """

    def __init__(self, schema_json: str, version_id: uuid.UUID | None) -> None:
        import fastavro

        self._fastavro = fastavro
        self.schema = fastavro.parse_schema(json.loads(schema_json))
        self.names = [f["name"] for f in json.loads(schema_json)["fields"]]
        self.version_id = version_id

    def values(self, rows: pl.DataFrame, day: date) -> list[bytes]:
        missing = set(rows.columns) - set(self.names)
        if missing:
            raise ValueError(f"landing columns not in the Avro schema: {sorted(missing)}")
        for name, dtype in rows.schema.items():
            if isinstance(dtype, pl.Datetime) and dtype.time_zone not in (None, "UTC"):
                raise ValueError(f"{name}: timestamps must be UTC, got {dtype.time_zone}")
        out = []
        buf = io.BytesIO()
        for record in rows.with_columns(pl.lit(day).alias("_landing_date")).iter_rows(named=True):
            buf.seek(0)
            buf.truncate()
            self._fastavro.schemaless_writer(buf, self.schema, record)
            body = buf.getvalue()
            out.append(body if self.version_id is None else frame(body, self.version_id))
        return out


def decode(schema_json: str, value: bytes) -> tuple[uuid.UUID, dict[str, Any]]:
    """One framed value back to (version id, record): for checks and tests."""
    version_id, body = unframe(value)
    return version_id, decode_plain(schema_json, body)


def decode_plain(schema_json: str, body: bytes) -> dict[str, Any]:
    """One plain Avro body (a Pub/Sub message's data) back to its record."""
    import fastavro

    schema = fastavro.parse_schema(json.loads(schema_json))
    return fastavro.schemaless_reader(io.BytesIO(body), schema, None)


def resolve_version_id(schema_json: str, region: str) -> uuid.UUID:
    """The registry's id for this exact definition; fails if it isn't registered and available."""
    import boto3

    glue = boto3.client("glue", region_name=region)
    try:
        r = glue.get_schema_by_definition(
            SchemaId={"RegistryName": REGISTRY, "SchemaName": SCHEMA_NAME},
            SchemaDefinition=schema_json,
        )
    except glue.exceptions.EntityNotFoundException as e:
        raise RuntimeError(
            f"{REGISTRY}/{SCHEMA_NAME} has no version with this definition: regenerate "
            f"{SCHEMA_PATH.name} (sim avro-schema) and register it (terraform apply)"
        ) from e
    if r.get("Status") != "AVAILABLE":
        raise RuntimeError(f"{SCHEMA_NAME} version {r['SchemaVersionId']}: {r.get('Status')}")
    return uuid.UUID(r["SchemaVersionId"])

"""Decoding the Kafka message value: JSON on v1 (ADR 0030), Avro on v2 (ADR 0041).

Either way the result is a struct with the message's fields and a reason for every value that
didn't decode; `job.parse` turns that into `transaction_events` rows and never drops one.

**Avro values carry the Glue Schema Registry's header** before the Avro body: byte 1 the header
version (3), byte 2 compression (0, none), bytes 3-18 the writer's schema version id (a UUID),
as the registry's SerDe library writes it. Spark's `from_avro` reads a bare Avro body with a
schema it is given, so `AvroValues` does what the registry's deserializer does, in Spark columns:
check the header, pick the writer schema by its version id, and decode the rest with
`from_avro`. Writer schemas come from the registry (`lhs_stream.registry`, called by the Glue
entry point) or, in tests, from the producer's own generator. Every writer is decoded into the
reader schema (the latest version, Avro schema resolution through `from_avro`'s `avroSchema`
option), so older messages read as the latest shape, with nulls for fields added since: what
BACKWARD compatibility promises. An unknown version id is a parse error, not a guess.

Avro has no checksum: a damaged body can decode into wrong values instead of failing. The header
check, the version check and "nothing decoded" catch what can be caught; `stream check`
(ADR 0033) catches the rest by comparing with bronze.
"""

from __future__ import annotations

import json
import uuid
from functools import reduce
from typing import Protocol

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql import types as T

TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"  # sim stream: microseconds and a Z, always
CORRUPT = "_corrupt_record"
HEADER_SIZE = 18
HEADER_OK = "0300"  # header version 3, no compression, in hex


class ValueDecoder(Protocol):
    def struct(self, value: Column, message: T.StructType) -> Column:
        """The decoded value: a struct with (at least) the message's fields."""
        ...

    def error(self, value: Column, decoded: Column) -> Column:
        """Why the value didn't decode, or null."""
        ...

    def raw(self, value: Column) -> Column:
        """The value as a string, kept in `_raw` when it didn't decode."""
        ...


class JsonValues:
    """v1: JSON with the spec's types (ADR 0030)."""

    def struct(self, value: Column, message: T.StructType) -> Column:
        with_corrupt = T.StructType([*message.fields, T.StructField(CORRUPT, T.StringType())])
        options = {
            "mode": "PERMISSIVE",
            "columnNameOfCorruptRecord": CORRUPT,
            "timestampFormat": TIMESTAMP_FORMAT,
        }
        return F.from_json(value.cast("string"), with_corrupt, options)

    def error(self, value: Column, decoded: Column) -> Column:
        # With a corrupt-record column, PERMISSIVE parsing never returns a null struct: anything
        # that isn't a JSON object of the schema's types (`not json`, `[1]`, `null`, `"amount":
        # "abc"`, a timestamp without microseconds and Z) fills `_corrupt_record`.
        return F.when(value.isNull(), F.lit("null value")).when(
            decoded[CORRUPT].isNotNull(), F.lit("malformed JSON or a value of the wrong type")
        )

    def raw(self, value: Column) -> Column:
        return value.cast("string")


class AvroValues:
    """v2: Avro bodies behind the Glue Schema Registry's header (ADR 0041)."""

    def __init__(self, writers: dict[uuid.UUID, str], reader: str) -> None:
        if not writers:
            raise ValueError("no writer schemas: is the schema registered?")
        self.writers = writers
        self.reader = reader
        self.fields = [f["name"] for f in json.loads(reader)["fields"]]

    @staticmethod
    def _header(value: Column) -> Column:
        return F.hex(F.substring(value, 1, 2))

    @staticmethod
    def _version_hex(value: Column) -> Column:
        return F.hex(F.substring(value, 3, 16))

    def struct(self, value: Column, message: T.StructType) -> Column:
        from pyspark.sql.avro.functions import from_avro

        body = F.substring(value, F.lit(HEADER_SIZE + 1), F.length(value) - HEADER_SIZE)
        vid = self._version_hex(value)
        decoded = None
        for version_id, writer in self.writers.items():
            options = {"mode": "PERMISSIVE"}
            if writer != self.reader:
                options["avroSchema"] = self.reader  # resolve the writer into the reader
            branch = from_avro(body, writer, options)
            match = vid == F.lit(version_id.hex.upper())
            decoded = F.when(match, branch) if decoded is None else decoded.when(match, branch)
        return F.when(
            (F.length(value) > HEADER_SIZE) & (self._header(value) == F.lit(HEADER_OK)), decoded
        )

    def error(self, value: Column, decoded: Column) -> Column:
        known = [F.lit(v.hex.upper()) for v in self.writers]
        return (
            F.when(value.isNull(), F.lit("null value"))
            .when(
                (F.length(value) <= HEADER_SIZE) | (self._header(value) != F.lit(HEADER_OK)),
                F.lit("not a Glue Schema Registry Avro message (header)"),
            )
            .when(~self._version_hex(value).isin(*known), F.lit("unknown schema version"))
            .when(decoded.isNull() | self._all_null(decoded), F.lit("malformed Avro"))
        )

    def _all_null(self, decoded: Column) -> Column:
        # Spark 4's PERMISSIVE `from_avro` returns a struct of nulls, not a null, for a body it
        # can't read (seen in slice 4). The producer always sets `_landing_date` and
        # `_event_seq`, so a real message is never all nulls.
        nulls = [decoded[f].isNull() for f in self.fields]
        return reduce(lambda a, b: a & b, nulls)

    def raw(self, value: Column) -> Column:
        # Spark's base64 wraps lines at 76 characters (MIME); one line is easier to decode.
        return F.regexp_replace(F.base64(value), r"\s", "")

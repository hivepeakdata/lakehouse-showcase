"""The cross-engine check (design D6): the same fingerprint of every silver and gold table from
Athena (Trino) and from DuckDB (MotherDuck, and plain DuckDB on this machine), at the same
Iceberg snapshot, must be equal.

A table's fingerprint is its row count and the sum, over rows, of the first 8 hex digits of the
MD5 of the row's canonical text. The canonical text joins every column, sorted by name, as text
both engines print identically, separated by chr(31), with chr(30) for null. Each column type
gets one canonical form per engine, both defined here side by side. The forms were checked equal
on edge values in both engines (slice 2), and tests/test_fingerprint.py evaluates the DuckDB side
against the text Athena printed. An unknown type fails the check rather than guessing.

Both engines read each table at the snapshot its Glue metadata_location named when the check
started (Athena `FOR VERSION AS OF`, DuckDB `AT (VERSION => ...)`), so a daily run committing
mid-check can't cause a false difference.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass

SEP = "chr(31)"
NULL = "chr(30)"

# Column type families. Each engine's type names map onto these; the canonical forms are per
# family.
#
# double is the hard one. The engines print doubles differently (Trino `5.0E-4`, DuckDB
# `0.0005`), and when two shortest round-trip forms exist they don't always pick the same one.
# A cast to a fixed decimal isn't exact in DuckDB: it scales in floating point, so a value just
# below a rounding half-way point can round up (slice 2: 0.11849343749999999 became
# 0.118493438 in DuckDB and 0.118493437 in Athena). So a double's canonical text is its exact
# binary value, `<odd integer>p<power of two>`, built only from operations that are exact in
# IEEE arithmetic. Scaling by a power of two is exact. The exponent estimate floor(log2|x|)
# only needs to be within a few of the true one: 2^(58 - e) leaves room either way, and the
# result still fits in a bigint. Trailing zero bits are removed with integer bit operations,
# so the form is unique whatever e was.
FAMILIES = ("text", "int", "bool", "date", "decimal", "double", "timestamp")

_ATHENA_TYPES = [
    (r"varchar(\(\d+\))?", "text"),
    (r"(bigint|integer|smallint|tinyint)", "int"),
    (r"boolean", "bool"),
    (r"date", "date"),
    (r"decimal\(\d+,\s*\d+\)", "decimal"),
    (r"(double|real)", "double"),
    (r"timestamp\(6\)", "timestamp"),
]
_DUCKDB_TYPES = [
    (r"VARCHAR", "text"),
    (r"(BIGINT|INTEGER|SMALLINT|TINYINT)", "int"),
    (r"BOOLEAN", "bool"),
    (r"DATE", "date"),
    (r"DECIMAL\(\d+,\s*\d+\)", "decimal"),
    (r"(DOUBLE|FLOAT)", "double"),
    (r"TIMESTAMP", "timestamp"),
]
# Snowflake (phase 4 slice 5), as DESCRIBE TABLE prints an Iceberg table's columns: Iceberg's
# long and int are NUMBER(19,0) and NUMBER(10,0), decimal(p,s) is NUMBER(p,s), double is FLOAT,
# timestamp is TIMESTAMP_NTZ(6), string is VARCHAR(134217728).
_SNOWFLAKE_TYPES = [
    (r"VARCHAR(\(\d+\))?", "text"),
    (r"NUMBER\(\d+,\s*0\)", "int"),
    (r"BOOLEAN", "bool"),
    (r"DATE", "date"),
    (r"NUMBER\(\d+,\s*[1-9]\d*\)", "decimal"),
    (r"FLOAT", "double"),
    (r"TIMESTAMP_NTZ\(6\)", "timestamp"),
]


def _family(type_name: str, table: list[tuple[str, str]], engine: str) -> str:
    for pattern, family in table:
        if re.fullmatch(pattern, type_name.strip()):
            return family
    raise ValueError(f"{engine}: no canonical form for column type {type_name!r}")


def athena_family(type_name: str) -> str:
    return _family(type_name, _ATHENA_TYPES, "athena")


def duckdb_family(type_name: str) -> str:
    return _family(type_name, _DUCKDB_TYPES, "duckdb")


def snowflake_family(type_name: str) -> str:
    return _family(type_name, _SNOWFLAKE_TYPES, "snowflake")


def _ident(column: str) -> str:
    return '"' + column.replace('"', '""') + '"'


def _athena_double(c: str) -> str:
    e = f"cast(floor(log2(abs({c}))) as bigint)"
    m = f"cast({c} * power(2, 58 - {e}) as bigint)"
    tz = f"bit_count(bitwise_and({m}, -{m}) - 1, 64)"
    return (
        f"case when {c} = 0 then '0' else cast({m} / cast(power(2, {tz}) as bigint) as varchar)"
        f" || 'p' || cast({tz} + {e} - 58 as varchar) end"
    )


def _duckdb_double(c: str) -> str:
    e = f"CAST(floor(log2(abs({c}))) AS BIGINT)"
    m = f"CAST({c} * pow(2, 58 - {e}) AS BIGINT)"
    tz = f"bit_count(({m} & -{m}) - 1)"
    return (
        f"CASE WHEN {c} = 0 THEN '0' ELSE CAST({m} // CAST(pow(2, {tz}) AS BIGINT) AS VARCHAR)"
        f" || 'p' || CAST({tz} + {e} - 58 AS VARCHAR) END"
    )


def _snowflake_double(c: str) -> str:
    # Snowflake has no bit_count. m & -m is an exact power of two, so log2 of it is within
    # rounding of an integer and round() recovers it exactly; the shift divides exactly.
    e = f"CAST(FLOOR(LOG(2, ABS({c}))) AS BIGINT)"
    m = f"CAST({c} * POWER(2, 58 - {e}) AS BIGINT)"
    tz = f"CAST(ROUND(LOG(2, BITAND({m}, -{m}))) AS BIGINT)"
    return (
        f"CASE WHEN {c} = 0 THEN '0' ELSE TO_VARCHAR(BITSHIFTRIGHT({m}, {tz}))"
        f" || 'p' || TO_VARCHAR({tz} + {e} - 58) END"
    )


def athena_canonical(column: str, family: str) -> str:
    c = _ident(column)
    forms = {
        "text": c,
        "int": f"cast({c} as varchar)",
        "bool": f"cast({c} as varchar)",
        "date": f"cast({c} as varchar)",
        "decimal": f"cast({c} as varchar)",
        "double": _athena_double(c),
        "timestamp": f"cast({c} as varchar)",  # timestamp(6): always six fraction digits
    }
    return f"coalesce({forms[family]}, {NULL})"


def duckdb_canonical(column: str, family: str) -> str:
    c = _ident(column)
    forms = {
        "text": c,
        "int": f"CAST({c} AS VARCHAR)",
        "bool": f"CAST({c} AS VARCHAR)",
        "date": f"CAST({c} AS VARCHAR)",
        "decimal": f"CAST({c} AS VARCHAR)",
        "double": _duckdb_double(c),
        # DuckDB drops a zero fraction when casting a timestamp to text; %f always prints six.
        "timestamp": f"strftime({c}, '%Y-%m-%d %H:%M:%S.%f')",
    }
    return f"coalesce({forms[family]}, {NULL})"


def snowflake_canonical(column: str, family: str) -> str:
    c = _ident(column)
    forms = {
        "text": c,
        "int": f"TO_VARCHAR({c})",
        "bool": f"TO_VARCHAR({c})",  # true / false, as Athena prints them
        "date": f"TO_VARCHAR({c}, 'YYYY-MM-DD')",
        # Fixed-point to text keeps the scale's digits (12.30, -0.50), as Athena does.
        "decimal": f"TO_VARCHAR({c})",
        "double": _snowflake_double(c),
        "timestamp": f"TO_VARCHAR({c}, 'YYYY-MM-DD HH24:MI:SS.FF6')",
    }
    return f"COALESCE({forms[family]}, CHR(30))"


@dataclass(frozen=True)
class Table:
    schema: str
    name: str
    snapshot: int


def athena_sql(table: Table, columns: list[tuple[str, str]]) -> str:
    """columns: (name, family) sorted by name."""
    row = f"concat_ws({SEP}, {', '.join(athena_canonical(c, f) for c, f in columns)})"
    h = f"lower(to_hex(md5(to_utf8({row}))))"
    return (
        f"SELECT count(*), coalesce(sum(from_base(substr({h}, 1, 8), 16)), 0) "
        f'FROM "{table.schema}"."{table.name}" FOR VERSION AS OF {table.snapshot}'
    )


def duckdb_sql(table: Table, columns: list[tuple[str, str]], database: str) -> str:
    row = f"concat_ws({SEP}, {', '.join(duckdb_canonical(c, f) for c, f in columns)})"
    h = f"md5({row})"
    return (
        f"SELECT count(*), coalesce(sum(CAST('0x' || substr({h}, 1, 8) AS BIGINT)), 0) "
        f'FROM {database}."{table.schema}"."{table.name}" AT (VERSION => {table.snapshot})'
    )


def snowflake_sql(columns: list[tuple[str, str]], qualified_table: str) -> str:
    """Snowflake reads a catalog-linked table at the snapshot it last synced, so the check reads
    that snapshot's id from Snowflake first and points Athena at it (snowflake/: `sf check`)."""
    row = f"CONCAT_WS(CHR(31), {', '.join(snowflake_canonical(c, f) for c, f in columns)})"
    h = f"MD5({row})"
    return (
        f"SELECT COUNT(*), COALESCE(SUM(TO_NUMBER(SUBSTR({h}, 1, 8), 'XXXXXXXX')), 0) "
        f"FROM {qualified_table}"
    )


def current_snapshots(
    session, schemas: tuple[str, ...], skip: frozenset[tuple[str, str]] = frozenset()
) -> list[Table]:
    """Every table's current snapshot, from the metadata file its Glue entry names. `skip`:
    (schema, table) pairs the session may not open (phase 3: silver's raw PII tables)."""
    glue, s3 = session.client("glue"), session.client("s3")
    tables = []
    for schema in schemas:
        for page in glue.get_paginator("get_tables").paginate(DatabaseName=schema):
            for t in page["TableList"]:
                if (schema, t["Name"]) in skip:
                    continue
                location = t["Parameters"]["metadata_location"]
                bucket, key = location.removeprefix("s3://").split("/", 1)
                meta = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
                tables.append(Table(schema, t["Name"], int(meta["current-snapshot-id"])))
    return sorted(tables, key=lambda t: (t.schema, t.name))


def older_snapshot(meta: dict, snapshot: int) -> int | None:
    """The newest ancestor of `snapshot` with another row count, from a table's metadata (for
    the negative check). The parent alone isn't enough: a maintenance `replace` (compaction)
    or a merge that changed nothing has a parent holding the same data. None if the history
    has no such snapshot (a table just rebuilt, or expired by VACUUM)."""
    snaps = {s["snapshot-id"]: s for s in meta["snapshots"]}
    if snapshot not in snaps:
        return None
    rows = snaps[snapshot]["summary"].get("total-records")
    parent = snaps[snapshot].get("parent-snapshot-id")
    while parent in snaps:
        if snaps[parent]["summary"].get("total-records") != rows:
            return parent
        parent = snaps[parent].get("parent-snapshot-id")
    return None


def table_metadata(session, table: Table) -> dict:
    t = session.client("glue").get_table(DatabaseName=table.schema, Name=table.name)["Table"]
    bucket, key = t["Parameters"]["metadata_location"].removeprefix("s3://").split("/", 1)
    return json.loads(session.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read())

"""`md check`: run the cross-engine fingerprint (fingerprint.py) on Athena, MotherDuck and plain
DuckDB, print one line per table, and fail on any difference.

Athena runs as lhs-dbt in workgroup lhs-dbt (the role that writes silver and gold, and already
reads them); MotherDuck and DuckDB read as lhs-motherduck. Snapshot ids come from Glue and the
table metadata, read as lhs-motherduck, once, before any engine runs.
"""

from __future__ import annotations

import time
from collections.abc import Callable

import boto3

from lhs_md import fingerprint as fp
from lhs_md.pii import denied_silver_tables

ATHENA_PROFILE = "lhs-dbt"
ATHENA_WORKGROUP = "lhs-dbt"
NEGATIVE_TABLE = ("lhs_silver", "transactions_versions")  # merged daily: older snapshots

Columns = dict[tuple[str, str], list[tuple[str, str]]]  # (schema, table) -> [(column, family)]
Result = tuple[int, int, float]  # rows, checksum, seconds


class Athena:
    def __init__(self, region: str) -> None:
        self.client = boto3.Session(profile_name=ATHENA_PROFILE, region_name=region).client(
            "athena"
        )

    def start(self, sql: str) -> str:
        return self.client.start_query_execution(QueryString=sql, WorkGroup=ATHENA_WORKGROUP)[
            "QueryExecutionId"
        ]

    def wait(self, qid: str) -> dict:
        while True:
            q = self.client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
            state = q["Status"]["State"]
            if state == "SUCCEEDED":
                return q
            if state in ("FAILED", "CANCELLED"):
                raise RuntimeError(f"athena {qid}: {q['Status'].get('StateChangeReason')}")
            time.sleep(1)

    def rows(self, qid: str) -> list[list[str]]:
        rows = []
        for page in self.client.get_paginator("get_query_results").paginate(QueryExecutionId=qid):
            rows += [[d.get("VarCharValue") for d in r["Data"]] for r in page["ResultSet"]["Rows"]]
        return rows[1:]  # header

    def query(self, sql: str) -> list[list[str]]:
        qid = self.start(sql)
        self.wait(qid)
        return self.rows(qid)


def athena_columns(athena: Athena, schemas: tuple[str, ...]) -> Columns:
    names = ", ".join(f"'{s}'" for s in schemas)
    cols: Columns = {}
    for schema, table, column, type_name in athena.query(
        "SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns "
        f"WHERE table_schema IN ({names})"
    ):
        cols.setdefault((schema, table), []).append((column, fp.athena_family(type_name)))
    return {k: sorted(v) for k, v in cols.items()}


def duckdb_columns(con, tables: list[fp.Table], database: str) -> Columns:
    # DESCRIBE, not duckdb_columns(): MotherDuck reports UNKNOWN types for Iceberg tables it
    # hasn't loaded yet.
    cols: Columns = {}
    for t in tables:
        described = con.execute(f'DESCRIBE {database}."{t.schema}"."{t.name}"').fetchall()
        cols[(t.schema, t.name)] = sorted((r[0], fp.duckdb_family(r[1])) for r in described)
    return cols


def run_athena(athena: Athena, tables: list[fp.Table], cols: Columns) -> dict:
    started = {
        t: (athena.start(fp.athena_sql(t, cols[(t.schema, t.name)])), time.time()) for t in tables
    }
    out = {}
    for t, (qid, _) in started.items():
        q = athena.wait(qid)
        rows, checksum = athena.rows(qid)[0]
        secs = q["Statistics"]["EngineExecutionTimeInMillis"] / 1000
        out[t] = (int(rows), int(checksum), secs)
    return out


def run_duckdb(con, tables: list[fp.Table], cols: Columns, database: str) -> dict:
    out = {}
    for t in tables:
        start = time.time()
        rows, checksum = con.execute(
            fp.duckdb_sql(t, cols[(t.schema, t.name)], database)
        ).fetchone()
        out[t] = (int(rows), int(checksum), time.time() - start)
    return out


def check(
    region: str,
    schemas: tuple[str, ...],
    md_session,
    engines: dict[str, Callable[[], object]],
    database: str,
) -> bool:
    """engines: name -> function returning a DuckDB connection with `database` attached."""
    # Silver's raw PII tables are denied to lhs-motherduck (ADR 0038), so no engine but Athena
    # can read them; they are compared as far as Athena goes by reconcile instead.
    skip = frozenset(("lhs_silver", t) for t in denied_silver_tables())
    tables = fp.current_snapshots(md_session, schemas, skip)
    athena = Athena(region)
    a_cols = athena_columns(athena, schemas)
    print(
        f"{len(tables)} tables; snapshots read from Glue at {time.strftime('%H:%M:%SZ', time.gmtime())}"
    )

    results = {"athena": run_athena(athena, tables, a_cols)}
    ok = True
    cons = {}
    for name, connect in engines.items():
        cons[name] = con = connect()
        d_cols = duckdb_columns(con, tables, database)
        for t in tables:
            if d_cols.get((t.schema, t.name)) != a_cols[(t.schema, t.name)]:
                print(f"{t.schema}.{t.name}: columns differ between athena and {name}")
                ok = False
        results[name] = run_duckdb(con, tables, d_cols, database)

    for t in tables:
        a_rows, a_sum, _ = results["athena"][t]
        same = all(results[n][t][:2] == (a_rows, a_sum) for n in results)
        ok &= same
        timings = " ".join(f"{n}={results[n][t][2]:.1f}s" for n in results)
        others = "" if same else " " + " ".join(f"{n}={results[n][t][:2]}" for n in results)
        print(
            f"{'OK  ' if same else 'DIFF'} {t.schema}.{t.name} snapshot={t.snapshot} "
            f"rows={a_rows} checksum={a_sum} {timings}{others}"
        )

    # Negative proof: the same check must be able to fail. DuckDB reads the negative table at
    # its newest older snapshot with other data (not a compaction's parent); Athena's result
    # at the current one must differ.
    t = next(t for t in tables if (t.schema, t.name) == NEGATIVE_TABLE)
    parent = fp.older_snapshot(fp.table_metadata(md_session, t), t.snapshot)
    if parent is None:
        print(f"negative: {t.schema}.{t.name} has no older snapshot with other data; skipped")
    else:
        older = fp.Table(t.schema, t.name, parent)
        for name, con in cons.items():
            rows, checksum, _ = run_duckdb(con, [older], a_cols, database)[older]
            differs = (rows, checksum) != results["athena"][t][:2]
            ok &= differs
            print(
                f"negative ({name}): {t.schema}.{t.name} at older snapshot {parent}: "
                f"rows={rows} checksum={checksum}: {'differs, as it must' if differs else 'SAME'}"
            )
    print("check passed" if ok else "check FAILED")
    return ok

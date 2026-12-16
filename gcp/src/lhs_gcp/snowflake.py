"""Snowflake's side of `gcp check` (D6, ADR 0052): the day's rows of LHS_GCP.RAW.TRANSACTIONS and
the pipe's refused files, read as LHS_GCP_CHECK.

The connection is a key pair named in ~/.snowflake/connections.toml (`lhs` by default, the
owner's user), nothing in the repo. The session takes LHS_GCP_CHECK and turns secondary roles
off, so it holds that role alone: read the table, MONITOR the pipe, read the stage's files
(snowflake/sql/30_gcp.sql). Without `USE SECONDARY ROLES NONE`, a user whose default secondary
roles are ALL would bring ACCOUNTADMIN along, and the check's reach would not be what it says.
"""

from __future__ import annotations

import os
from datetime import date

import polars as pl

from lhs_gcp.compare import REPLAY, FailedFile, LoadEntry, unresolved

CONNECTION = os.environ.get("LHS_SF_CONNECTION", "lhs")
ROLE, WAREHOUSE = "LHS_GCP_CHECK", "LHS_WH"
TABLE = "LHS_GCP.RAW.TRANSACTIONS"
PIPE = "LHS_GCP.RAW.TRANSACTIONS_PIPE"
STAGE = "@LHS_GCP.RAW.PUBSUB_AVRO"
RAW_FORMAT = "LHS_GCP.RAW.AVRO"  # no conversion on read (30_gcp.sql)
HISTORY_DAYS = 14  # COPY_HISTORY in INFORMATION_SCHEMA keeps 14 days
# What Snowpipe adds beside the contract and Pub/Sub's message_id (30_gcp.sql); not compared.
NOT_COMPARED = (
    "attributes",
    "subscription_name",
    "publish_time",
    "_file",
    "_file_row",
    "_loaded_at",
)


def connect(connection: str = CONNECTION):
    import snowflake.connector

    # arrow_number_to_decimal: NUMBER(18,2) arrives as an exact decimal; the connector's default
    # is a float, which would compare money approximately (found on the first real run).
    con = snowflake.connector.connect(
        connection_name=connection,
        role=ROLE,
        warehouse=WAREHOUSE,
        arrow_number_to_decimal=True,
    )
    with con.cursor() as cur:
        cur.execute("USE SECONDARY ROLES NONE")
    return con


def read_day(con, day: date) -> pl.DataFrame:
    """Every row loaded for landing day `day`, duplicates included, names lowercased as the
    contract has them. `replay_id` comes from the Pub/Sub attributes, as on BigQuery."""
    sql = (
        f"SELECT * EXCLUDE ({', '.join(NOT_COMPARED)}), "
        f"attributes:replay_id::VARCHAR AS {REPLAY} FROM {TABLE} WHERE _landing_date = %s"
    )
    with con.cursor() as cur:
        cur.execute(sql, (day,))
        table = cur.fetch_arrow_all()
    if table is None:  # no rows: the connector returns None, not an empty table
        names = [d[0].lower() for d in cur.description]
        return pl.DataFrame(schema={n: pl.String for n in names})
    df = pl.from_arrow(table)
    df = df.rename({c: c.lower() for c in df.columns})
    # NUMBER(38,0) may arrive as a decimal; the dedup key wants an integer, as BigQuery's INT64.
    return df.with_columns(pl.col("_event_seq").cast(pl.Int64))


def _query(con, sql: str, params: tuple = ()) -> list[tuple]:
    with con.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def file_days(con, name: str) -> frozenset[date] | None:
    """The landing days a stage file's rows hold. Only `_landing_date` (days since the epoch) is
    read, so a value the table refused can't stop us reading the file; None if it can't be read."""
    relative = name.split("/")[-1]  # files sit flat under the stage's prefix
    sql = (
        "SELECT DISTINCT DATEADD(day, $1:\"_landing_date\"::INT, '1970-01-01'::DATE) "
        f"FROM {STAGE}/{relative} (FILE_FORMAT => '{RAW_FORMAT}')"
    )
    try:
        rows = _query(con, sql)
    except Exception:  # noqa: BLE001 - gone, unreadable: unknown, which fails every day
        return None
    return frozenset(r[0] for r in rows if r[0] is not None)


def failed_files(con) -> list[FailedFile]:
    """Every file the pipe refused in COPY_HISTORY's window and nothing has loaded since
    (compare.unresolved), with the days each held. COPY_HISTORY lists the pipe's loads and manual
    COPY loads (PIPE_NAME null); LHS_GCP_CHECK holds MONITOR on the pipe, so the pipe's name is
    never masked as null."""
    rows = _query(
        con,
        "SELECT file_name, pipe_name IS NOT NULL, status, COALESCE(first_error_message, '') "
        "FROM TABLE(LHS_GCP.INFORMATION_SCHEMA.COPY_HISTORY("
        f"TABLE_NAME => '{TABLE}', "
        f"START_TIME => DATEADD(day, -{HISTORY_DAYS}, CURRENT_TIMESTAMP()))) "
        "ORDER BY last_load_time",
    )
    entries = [LoadEntry(name, bool(pipe), status, error) for name, pipe, status, error in rows]
    return [
        FailedFile(e.name, e.status, e.error, file_days(con, e.name)) for e in unresolved(entries)
    ]


def pipe_status(con) -> dict:
    """SYSTEM$PIPE_STATUS: executionState RUNNING, and pendingFileCount (files not loaded yet)."""
    import json

    ((text,),) = _query(con, f"SELECT SYSTEM$PIPE_STATUS('{PIPE}')")
    return json.loads(text)

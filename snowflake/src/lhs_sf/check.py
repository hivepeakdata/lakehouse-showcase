"""`sf check`: Snowflake in the cross-engine fingerprint (motherduck design D6, slice 5): every
lhs_gold table's fingerprint from Snowflake must equal Athena's, at the same Iceberg snapshot.

The canonical forms are defined beside Athena's and DuckDB's in lhs_md/fingerprint.py. Snowflake
reads a catalog-linked table at the snapshot it last synced, which SHOW ICEBERG TABLES reports
(`auto_refresh_status.currentSnapshotId`; SYSTEM$GET_ICEBERG_TABLE_INFORMATION is for tables
Snowflake manages). The check reads that id before and after Snowflake's query, fails if it
moved, and has Athena (as lhs-dbt, as `md check` does) read the same snapshot with FOR VERSION
AS OF, so a daily run committing mid-check can't cause a false difference. Snowflake reads as
LHS_ANALYST; SHOW runs as the owner (ACCOUNTADMIN), who owns the linked tables.
"""

from __future__ import annotations

import json
import time

from lhs_md import fingerprint as fp
from lhs_md.check import Athena, athena_columns

from lhs_sf import config
from lhs_sf.conn import connect, query

NEGATIVE_TABLE = "dim_account"  # without its unknown-member row, the fingerprint must differ


def snowflake_tables(con) -> dict[str, str]:
    """lowercase table name -> its fully qualified, quoted Snowflake name."""
    rows = query(
        con,
        f"SELECT table_schema, table_name FROM {config.DATABASE}.INFORMATION_SCHEMA.TABLES "
        f"WHERE lower(table_schema) = '{config.GOLD_SCHEMA}'",
    )
    return {t.lower(): f'{config.DATABASE}."{s}"."{t}"' for s, t in rows}


def snowflake_columns(con, qualified: str) -> list[tuple[str, str]]:
    """(column as Snowflake names it, family), sorted by lowercase name as Athena's are."""
    cols = [(r[0], fp.snowflake_family(r[1])) for r in query(con, f"DESCRIBE TABLE {qualified}")]
    return sorted(cols, key=lambda c: c[0].lower())


def refresh(owner_con, tables: dict[str, str]) -> None:
    """Brings every linked table to Glue's current snapshot now, rather than at the next sync
    (a table nobody has read yet reports no snapshot until it has been refreshed once)."""
    for qualified in tables.values():
        query(owner_con, f"ALTER ICEBERG TABLE {qualified} REFRESH")


def snowflake_snapshots(owner_con) -> dict[str, int]:
    """lowercase table name -> the snapshot Snowflake currently reads."""
    with owner_con.cursor() as cur:
        cur.execute(f"SHOW ICEBERG TABLES IN DATABASE {config.DATABASE}")
        names = [d[0] for d in cur.description]
        out = {}
        for row in cur.fetchall():
            r = dict(zip(names, row, strict=True))
            if r["schema_name"].lower() == config.GOLD_SCHEMA:
                status = json.loads(r["auto_refresh_status"])
                out[r["name"].lower()] = int(status["currentSnapshotId"])
    return out


def run(log=print) -> bool:
    con = connect(role=config.ANALYST_ROLE, warehouse=config.WAREHOUSE)
    owner = connect()
    athena = Athena(config.REGION)
    a_cols = athena_columns(athena, (config.GOLD_SCHEMA,))
    gold = sorted(t for s, t in a_cols if s == config.GOLD_SCHEMA)
    sf_tables = snowflake_tables(con)
    refresh(owner, sf_tables)
    before = snowflake_snapshots(owner)
    log(f"{len(gold)} gold tables in Athena, {len(sf_tables)} in Snowflake")
    ok = set(gold) == set(sf_tables)
    if not ok:
        log(f"tables differ: athena only {set(gold) - set(sf_tables)}, "
            f"snowflake only {set(sf_tables) - set(gold)}")  # fmt: skip

    results = {}
    for name in gold:
        if name not in sf_tables:
            continue
        qualified = sf_tables[name]
        cols = snowflake_columns(con, qualified)
        mine = [(c.lower(), f) for c, f in cols]
        theirs = a_cols[(config.GOLD_SCHEMA, name)]
        if mine != theirs:
            log(f"DIFF {name}: columns differ: {sorted(set(mine) ^ set(theirs))}")
            ok = False
            continue
        snapshot = before[name]
        start = time.time()
        sf_rows, sf_sum = query(con, fp.snowflake_sql(cols, qualified))[0]
        sf_secs = time.time() - start
        table = fp.Table(config.GOLD_SCHEMA, name, snapshot)
        a_rows, a_sum = (int(x) for x in athena.query(fp.athena_sql(table, theirs))[0])
        same = (int(sf_rows), int(sf_sum)) == (a_rows, a_sum)
        ok &= same
        results[name] = (cols, qualified, a_rows, a_sum)
        log(
            f"{'OK  ' if same else 'DIFF'} lhs_gold.{name} snapshot={snapshot} rows={a_rows} "
            f"checksum={a_sum} snowflake={sf_secs:.1f}s"
            + ("" if same else f" snowflake=({sf_rows}, {sf_sum})")
        )

    after = snowflake_snapshots(owner)
    moved = sorted(t for t in results if after.get(t) != before.get(t))
    if moved:
        log(f"Snowflake synced a new snapshot during the check: {moved}; run it again")
        ok = False

    # Negative proof: the same comparison must be able to fail.
    if NEGATIVE_TABLE in results:
        cols, qualified, a_rows, a_sum = results[NEGATIVE_TABLE]
        sql = fp.snowflake_sql(cols, qualified) + " WHERE NOT is_unknown_member"
        n_rows, n_sum = query(con, sql)[0]
        differs = (int(n_rows), int(n_sum)) != (a_rows, a_sum)
        ok &= differs
        log(
            f"negative: {NEGATIVE_TABLE} without its unknown member: rows={n_rows} "
            f"checksum={n_sum}: {'differs, as it must' if differs else 'SAME'}"
        )
    log("check passed" if ok else "check FAILED")
    return ok

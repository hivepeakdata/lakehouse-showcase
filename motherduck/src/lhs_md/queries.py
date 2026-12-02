"""`md queries`: run the showcase queries (motherduck/queries/*.sql) on Athena and MotherDuck,
check both return the same rows, and print what each cost.

The files are written once, in SQL both Trino and DuckDB accept, against `lhs_gold.<table>`;
for MotherDuck the schema is qualified with the database (`lhs.lhs_gold.<table>`). Athena runs
as lhs-dbt in workgroup lhs-dbt and reports bytes scanned ($5 per TB, 10 MB minimum per
query). MotherDuck's side reports its own execution time from md_information_schema.recent_queries.
"""

from __future__ import annotations

import re
import time
from pathlib import Path

from lhs_md.check import Athena

QUERIES = Path(__file__).resolve().parents[2] / "queries"
ATHENA_USD_PER_TB = 5.0
ATHENA_MIN_BYTES = 10 * 1024**2


def athena_cost(scanned: int) -> float:
    return max(scanned, ATHENA_MIN_BYTES) / 1024**4 * ATHENA_USD_PER_TB


def for_duckdb(sql: str, database: str) -> str:
    return re.sub(r"\blhs_gold\.", f"{database}.lhs_gold.", sql)


def text(value) -> str | None:
    """A DuckDB value as Athena's text, for comparing rows."""
    return None if value is None else str(value)


def motherduck_history(con, first_line: str) -> tuple[float, int] | None:
    """MotherDuck's own record of the latest run of a query: execution seconds, bytes sent to
    the client."""
    row = con.execute(
        "SELECT epoch(execution_time), bytes_downloaded FROM md_information_schema.recent_queries "
        "WHERE starts_with(query_text, ?) ORDER BY start_time DESC LIMIT 1",
        [first_line],
    ).fetchone()
    return None if row is None else (float(row[0]), int(row[1]))


def run(con, region: str, database: str, show: int) -> bool:
    athena = Athena(region)
    ok = True
    for path in sorted(QUERIES.glob("*.sql")):
        sql = path.read_text()
        q = athena.wait(athena.start(sql))
        a_rows = athena.rows(q["QueryExecutionId"])
        scanned = q["Statistics"]["DataScannedInBytes"]
        a_secs = q["Statistics"]["EngineExecutionTimeInMillis"] / 1000

        start = time.time()
        cur = con.execute(for_duckdb(sql, database))
        names = [d[0] for d in cur.description]
        d_rows = [[text(v) for v in r] for r in cur.fetchall()]
        d_secs = time.time() - start

        same = a_rows == d_rows
        ok &= same
        print(f"\n== {path.name}: {len(d_rows)} rows, {'same on both' if same else 'DIFFERENT'}")
        history = motherduck_history(con, sql.splitlines()[0])
        md = f"{d_secs:.1f}s wall"
        if history:
            md += f", {history[0]:.2f}s executing, {history[1]} bytes to the client"
        print(
            f"   athena: {a_secs:.1f}s, scanned {scanned / 1024**2:.1f} MB, "
            f"${athena_cost(scanned):.6f}  |  motherduck: {md}"
        )
        print("   " + " | ".join(names))
        for r in d_rows[:show]:
            print("   " + " | ".join("" if v is None else v for v in r))
        if not same:
            for i, (a, d) in enumerate(zip(a_rows, d_rows, strict=False)):
                if a != d:
                    print(f"   first difference, row {i}: athena={a} motherduck={d}")
                    break
    return ok

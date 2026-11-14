"""Compare bronze with landing, and fingerprint bronze tables.

- `compare`: rows per table and landing day, bronze against landing (slice 3). Landing rows come
  from parquet footers and bronze rows from Iceberg metadata, so no data is read. Used by
  `bronze check` against the real tables in Glue, and by the tests against a local catalog.
- `fingerprint`: a table's row count and a checksum over its data columns (slice 4), which reads
  the data. Maintenance must leave it unchanged, and the teardown drill must reproduce it.
"""

from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date

import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lhs_bronze.bronze import table_ident
from lhs_bronze.landing import Landing
from lhs_bronze.spec import RUN_COLUMNS, Spec

_WORKERS = 32


class Uncountable(ValueError):
    """Bronze rows of a table can't be counted from metadata (missing table, or delete files)."""


@dataclass(frozen=True)
class TableCheck:
    table: str
    landing: Counter[date]
    bronze: Counter[date]
    problem: str | None = None  # set when bronze couldn't be counted; the check then fails

    @property
    def mismatched_days(self) -> list[date]:
        return sorted(
            d for d in self.landing.keys() | self.bronze.keys() if self.landing[d] != self.bronze[d]
        )

    @property
    def ok(self) -> bool:
        return self.problem is None and not self.mismatched_days


def landing_rows(landing: Landing, table: str) -> Counter[date]:
    """Rows per landing day of one table, from its parquet footers."""
    items = [(d, p) for d, paths in landing.table_files(table).items() for p in paths]

    def rows(item: tuple[date, str]) -> tuple[date, int]:
        day, path = item
        with landing.filesystem.open_input_file(path) as f:
            return day, pq.read_metadata(f).num_rows

    counts: Counter[date] = Counter()
    with ThreadPoolExecutor(max_workers=_WORKERS) as pool:
        for day, n in pool.map(rows, items):
            counts[day] += n
    return counts


def bronze_rows(spark: SparkSession, catalog: str, table: str) -> Counter[date]:
    """Rows per `_landing_date` of one bronze table, from Iceberg's `partitions` metadata table:
    the row counts recorded per data file, summed by partition, so no data file is read.

    That is exact only while the table has no delete files. Bronze writes whole data files
    (overwrites are copy-on-write and replace files), so there are none; if some ever appear
    (merge-on-read, say) the counts would be too high, so this raises instead of guessing."""
    ident = table_ident(catalog, table)
    if not spark.catalog.tableExists(ident):
        raise Uncountable("table missing")
    rows = spark.sql(
        f"SELECT partition._landing_date AS d, record_count AS n, "
        f"position_delete_record_count + equality_delete_record_count AS deletes "
        f"FROM {ident}.partitions"
    ).collect()
    deletes = sum(r["deletes"] for r in rows)
    if deletes:
        raise Uncountable(f"{deletes:,} delete record(s); metadata row counts would be too high")
    return Counter({r["d"]: r["n"] for r in rows if r["n"]})


def compare(spark: SparkSession, catalog: str, landing: Landing, spec: Spec) -> list[TableCheck]:
    results = []
    for name in spec.tables:
        landed = landing_rows(landing, name)
        try:
            results.append(TableCheck(name, landed, bronze_rows(spark, catalog, name)))
        except Uncountable as e:
            results.append(TableCheck(name, landed, Counter(), problem=str(e)))
    return results


@dataclass(frozen=True)
class Fingerprint:
    rows: int
    checksum: int  # sum of a 64-bit hash per row: independent of row order and file layout


def fingerprint(spark: SparkSession, ident: str, snapshot_id: int | None = None) -> Fingerprint:
    """Row count and checksum over every column except the two describing the run
    (`_ingested_at`, `_run_id`), so two runs over the same landing files give the same value.
    Each row is hashed from its JSON form, which names every non-null field, so swapping values
    between columns changes the hash. The sum is a decimal, as 64-bit sums would overflow (and
    fail, with ANSI mode on). Duplicate rows count every time, as bronze keeps them. With
    `snapshot_id`, of that snapshot (Iceberg time travel) instead of the current one."""
    df = (
        spark.table(ident)
        if snapshot_id is None
        else spark.sql(f"SELECT * FROM {ident} VERSION AS OF {int(snapshot_id)}")
    )
    data = [c for c in df.columns if c not in RUN_COLUMNS]
    row_hash = F.xxhash64(F.to_json(F.struct(*data))).cast("decimal(38,0)")
    r = df.agg(F.count(F.lit(1)).alias("rows"), F.sum(row_hash).alias("checksum")).first()
    return Fingerprint(rows=r["rows"], checksum=int(r["checksum"] or 0))

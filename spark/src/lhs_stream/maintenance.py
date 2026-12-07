"""Maintenance of the two streaming tables (streaming design, "Maintenance for lhs_stream").

Plain PySpark (ADRs 0013, 0031): takes a `SparkSession` and the time to measure retention from;
only the Glue entry point reads the clock. It runs as `--run-mode maintain` of the stream's own
Glue job, whose `max_concurrent_runs = 1` means it never runs beside a stream query (one writer
per table, ADR 0018). For `transaction_events` and `spend_by_minute`, in this order:

1. `rewrite_data_files` over every partition with at least two files: each micro-batch appends a
   few small files, each MERGE rewrites the files of the days it touches. A streamed day is never
   replaced, so there is no reason to leave recent partitions alone (bronze's age cut).
2. `rewrite_manifests`, when the table has more than one manifest.
3. `expire_snapshots`, keeping the last `snapshot_days`. On `transaction_events` it also keeps
   **the newest snapshot that carries the stream's watermark** (`lhs.watermark-us`, ADR 0034) and
   every later one. Steps 1 and 2 commit snapshots without it, so bronze's `retain_last => 1`
   would expire the watermark, and the next window would count every closed window again.
4. `remove_orphan_files` older than `orphan_days` (Iceberg refuses less than a day).

Maintenance must never change what a table holds. Any of these differences fails the run:

- the row count from metadata is not the same at the end as at the start;
- a compaction still on record changed the data: every `replace` snapshot that added data files
  and whose parent is still kept has the same checksum (every column, row order ignored) as its
  parent. That covers this run's compaction and earlier ones, so a retry after a failed guard
  can't pass by finding nothing left to compact;
- orphan removal deleted a file the table still references;
- on `transaction_events`, the newest watermark snapshot (id and value) is not the one it was at
  the start (also what a stream commit during maintenance would cause).

`verify="full"` also checksums both tables before and after all steps.
"""

from __future__ import annotations

from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta

from pyspark.sql import SparkSession

from lhs_bronze.check import Fingerprint
from lhs_bronze.maintenance import (
    VERIFY_MODES,
    Layout,
    MaintenanceChangedData,
    StepTimes,
    _bare,
    _head,
    _ts,
)
from lhs_stream.check import checksum
from lhs_stream.job import WATERMARK
from lhs_stream.schema import EVENTS, SPEND, table_ident

TABLES = (EVENTS, SPEND)
WATERMARKED = frozenset({EVENTS})  # tables whose snapshot summaries carry the watermark

__all__ = ["TABLES", "MaintenanceChangedData", "Policy", "run_maintenance", "maintain_table"]


@dataclass(frozen=True)
class Policy:
    snapshot_days: int = 7
    orphan_days: int = 3
    verify: str = "changed"
    parallel: int = 2  # tables maintained at once

    def __post_init__(self) -> None:
        if self.snapshot_days < 0:
            raise ValueError("snapshot_days can't be negative")
        if self.orphan_days < 1:
            raise ValueError("orphan_days must be at least 1")  # a commit may be in flight
        if self.verify not in VERIFY_MODES:
            raise ValueError(f"verify must be one of {VERIFY_MODES}")
        if self.parallel < 1:
            raise ValueError("parallel must be at least 1")


@dataclass(frozen=True)
class Watermark:
    """The newest `transaction_events` snapshot with a watermark, and the watermark (micros)."""

    snapshot_id: int
    value: int
    committed_at: str  # formatted in the session's zone (UTC), to the microsecond


@dataclass(frozen=True)
class StreamTableMaintenance:
    table: str
    before: Layout
    after: Layout
    rows: int  # from metadata, checked unchanged
    rewritten_files: int
    added_files: int
    compactions_checked: int  # replace snapshots checksummed against their parents
    deleted_data_files: int
    orphans_removed: int
    watermark: Watermark | None  # transaction_events only: kept, and checked unchanged
    fingerprint: Fingerprint | None  # verify="full"
    times: StepTimes

    def summary(self) -> str:
        b, a = self.before, self.after
        wm = f"  watermark {self.watermark.value} kept" if self.watermark else ""
        return (
            f"{self.table:<20} data files {b.data_files:>5} -> {a.data_files:<5}"
            f" all files {b.all_data_files:>5} -> {a.all_data_files:<5}"
            f" manifests {b.manifests:>3} -> {a.manifests:<3}"
            f" snapshots {b.snapshots:>4} -> {a.snapshots:<4}"
            f" orphans {self.orphans_removed:>3}  rows {self.rows:,} unchanged,"
            f" {self.compactions_checked} compaction(s) checksummed{wm}  time {self.times}"
        )


def table_checksum(spark: SparkSession, ident: str, snapshot_id: int | None = None) -> Fingerprint:
    """Rows and an order-independent checksum over every column (lineage included: compaction
    may not change any of it), of the current snapshot or of `snapshot_id`."""
    df = (
        spark.table(ident)
        if snapshot_id is None
        else spark.sql(f"SELECT * FROM {ident} VERSION AS OF {int(snapshot_id)}")
    )
    rows, total = checksum(df, df.columns)
    return Fingerprint(rows=rows, checksum=total)


def watermark_head(spark: SparkSession, ident: str) -> Watermark | None:
    """The newest snapshot whose summary has the stream's watermark (as `job.latest_watermark`
    picks it), or None before the first stream commit."""
    r = spark.sql(
        f"SELECT snapshot_id, summary['{WATERMARK}'] AS w,"
        " date_format(committed_at, 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS t"
        f" FROM {ident}.snapshots WHERE summary['{WATERMARK}'] IS NOT NULL"
        " ORDER BY committed_at DESC LIMIT 1"
    ).first()
    return Watermark(r["snapshot_id"], int(r["w"]), r["t"]) if r else None


def check_compactions(spark: SparkSession, ident: str) -> int:
    """Checksum every compaction still on record against the snapshot it replaced; returns how
    many were checked."""
    pairs = spark.sql(
        f"SELECT s.snapshot_id, s.parent_id FROM {ident}.snapshots s"
        f" JOIN {ident}.snapshots p ON p.snapshot_id = s.parent_id"
        " WHERE s.operation = 'replace' AND s.summary['added-data-files'] IS NOT NULL"
        " ORDER BY s.committed_at"
    ).collect()
    for child, parent in pairs:
        was, now = table_checksum(spark, ident, parent), table_checksum(spark, ident, child)
        if was != now:
            raise MaintenanceChangedData(
                f"{ident}: compaction {child} changed {was} (snapshot {parent}) into {now}"
            )
    return len(pairs)


def maintain_table(
    spark: SparkSession, catalog: str, table: str, now: datetime, policy: Policy
) -> StreamTableMaintenance:
    ident = table_ident(catalog, table)
    call = f"CALL {catalog}.system"  # tables passed catalog-qualified, as in bronze
    t = StepTimes()

    spark.sql(f"REFRESH TABLE {ident}")
    with t("measure"):
        before = Layout.of(spark, ident)
        _, start_rows = _head(spark, ident)
        start_wm = watermark_head(spark, ident) if table in WATERMARKED else None
    fp: Fingerprint | None = None
    if policy.verify == "full":
        with t("checksum"):
            fp = table_checksum(spark, ident)

    with t("compact"):
        rewrite = spark.sql(
            f"{call}.rewrite_data_files(table => '{ident}', options => map('min-input-files', '2'))"
        ).first()
    with t("checksum"):
        checked = check_compactions(spark, ident)

    with t("manifests"):
        if spark.sql(f"SELECT count(*) FROM {ident}.manifests").first()[0] > 1:
            spark.sql(f"{call}.rewrite_manifests(table => '{ident}')").collect()

    # Expire before the earlier of the retention cut and the newest watermark commit: Iceberg
    # expires snapshots committed strictly before `older_than`, so that commit stays.
    cut = _ts(now - timedelta(days=policy.snapshot_days))
    if start_wm is not None:
        cut = f"least({cut}, TIMESTAMP '{start_wm.committed_at}')"
    deleted = 0
    with t("expire"):
        current, _ = _head(spark, ident)
        old = spark.sql(
            f"SELECT count(*) FROM {ident}.snapshots"
            f" WHERE committed_at < {cut} AND snapshot_id != {current or -1}"
        ).first()[0]
        if old:
            older_than = spark.sql(
                f"SELECT date_format({cut}, 'yyyy-MM-dd HH:mm:ss.SSSSSS')"
            ).first()[0]
            expired = spark.sql(
                f"{call}.expire_snapshots(table => '{ident}',"
                f" older_than => TIMESTAMP '{older_than}', retain_last => 1)"
            ).first()
            deleted = expired["deleted_data_files_count"]

    with t("orphans"):
        orphans = [
            r[0]
            for r in spark.sql(
                f"{call}.remove_orphan_files(table => '{ident}',"
                f" older_than => {_ts(now - timedelta(days=policy.orphan_days))})"
            ).collect()
        ]
        if orphans:
            live = {
                _bare(r[0]) for r in spark.sql(f"SELECT file_path FROM {ident}.files").collect()
            }
            hit = sorted(p for p in orphans if _bare(p) in live)
            if hit:
                raise MaintenanceChangedData(f"{ident}: orphan removal deleted live files {hit}")

    with t("measure"):
        _, end_rows = _head(spark, ident)
        after = Layout.of(spark, ident)
        end_wm = watermark_head(spark, ident) if table in WATERMARKED else None
    if end_rows != start_rows:
        raise MaintenanceChangedData(f"{ident}: {start_rows} rows before, {end_rows} after")
    if end_wm != start_wm:
        raise MaintenanceChangedData(f"{ident}: watermark snapshot {start_wm} became {end_wm}")
    if policy.verify == "full":
        with t("checksum"):
            end_fp = table_checksum(spark, ident)
        if end_fp != fp:
            raise MaintenanceChangedData(f"{ident}: before {fp}, after {end_fp}")

    return StreamTableMaintenance(
        table=table,
        before=before,
        after=after,
        rows=end_rows,
        rewritten_files=rewrite["rewritten_data_files_count"],
        added_files=rewrite["added_data_files_count"],
        compactions_checked=checked,
        deleted_data_files=deleted,
        orphans_removed=len(orphans),
        watermark=end_wm,
        fingerprint=fp,
        times=t,
    )


def run_maintenance(
    spark: SparkSession,
    catalog: str,
    now: datetime,
    policy: Policy,
    tables: Iterable[str] = TABLES,
) -> list[StreamTableMaintenance]:
    """Maintain both streaming tables, `policy.parallel` at a time; results in table order.
    Each step commits to its own table, so the two run side by side safely; the first failure is
    raised once the running tables finish."""
    with ThreadPoolExecutor(max_workers=policy.parallel) as pool:
        return list(pool.map(lambda t: maintain_table(spark, catalog, t, now, policy), tables))

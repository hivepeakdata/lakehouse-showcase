"""Bronze table maintenance (D6, as corrected in slice 4): Iceberg's own procedures, per table.

Plain PySpark (ADR 0013): takes a `SparkSession` and the time to measure retention from; only
the Glue entry point reads the clock. For each bronze table, in this order:

1. `rewrite_data_files` on landing days older than `compact_after_days`. Bronze writes one file
   per landing day per run, and compaction never merges across partitions, so at this scale it
   finds nothing to do (measured in slice 4). It stays for days that do arrive in several files.
2. `rewrite_manifests`, when the table has more than one manifest (each commit adds some).
3. `expire_snapshots` older than `snapshot_days`, always keeping the newest, when there is a
   snapshot old enough: deletes the data and metadata files only old snapshots used (each
   rerun leaves the replaced day's file).
4. `remove_orphan_files` older than `orphan_days`: files no snapshot references, such as those
   a failed run wrote. Iceberg refuses less than a day, so a running job's files are safe.

Maintenance must never change what a table holds. Of the four steps only compaction rewrites
data files, so by default (`verify="changed"`) the guards are:

- the row count from metadata (record counts of the current data files) is the same at the
  end as at the start, for every table (no data read);
- where compaction rewrote files, a checksum over the data columns of the snapshot before it
  equals that of the snapshot after it (time travel, before expiry removes the old snapshot);
- no file orphan removal deleted is one the table still references.

`verify="full"` instead checksums every table before and after all four steps, reading all its
data twice: the slice 4 behaviour, kept for a run that should prove it end to end (and as the
baseline the timings were measured against). Tables are maintained in parallel threads: each
step is a few small Spark jobs, so one table alone leaves the executors mostly idle.
"""

from __future__ import annotations

import re
import time
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from pyspark.sql import SparkSession

from lhs_bronze.bronze import table_ident
from lhs_bronze.check import Fingerprint, fingerprint

VERIFY_MODES = ("changed", "full")


@dataclass(frozen=True)
class Policy:
    compact_after_days: int = 7
    snapshot_days: int = 7
    orphan_days: int = 3
    verify: str = "changed"
    parallel: int = 4  # tables maintained at once

    def __post_init__(self) -> None:
        if self.compact_after_days < 0 or self.snapshot_days < 0:
            raise ValueError("compact_after_days and snapshot_days can't be negative")
        if self.orphan_days < 1:
            # A file younger than that may belong to a commit still in flight (Iceberg's
            # procedure enforces 24 hours too).
            raise ValueError("orphan_days must be at least 1")
        if self.verify not in VERIFY_MODES:
            raise ValueError(f"verify must be one of {VERIFY_MODES}")
        if self.parallel < 1:
            raise ValueError("parallel must be at least 1")


@dataclass(frozen=True)
class Layout:
    """What a table's files look like: the measures maintenance should improve."""

    data_files: int  # in the current snapshot
    all_data_files: int  # referenced by any snapshot still kept
    manifests: int  # in the current snapshot
    snapshots: int

    @classmethod
    def of(cls, spark: SparkSession, ident: str) -> Layout:
        def n(sql: str) -> int:
            return spark.sql(sql).first()[0]

        return cls(
            data_files=n(f"SELECT count(*) FROM {ident}.data_files"),
            all_data_files=n(f"SELECT count(DISTINCT file_path) FROM {ident}.all_data_files"),
            manifests=n(f"SELECT count(*) FROM {ident}.manifests"),
            snapshots=n(f"SELECT count(*) FROM {ident}.snapshots"),
        )


@dataclass
class StepTimes:
    """Seconds per step of one table, for the log: where maintenance spends its time."""

    seconds: dict[str, float] = field(default_factory=dict)

    @contextmanager
    def __call__(self, step: str) -> Iterator[None]:
        start = time.perf_counter()
        try:
            yield
        finally:
            self.seconds[step] = self.seconds.get(step, 0.0) + time.perf_counter() - start

    @property
    def total(self) -> float:
        return sum(self.seconds.values())

    def __str__(self) -> str:
        parts = ", ".join(f"{k} {v:.1f}" for k, v in self.seconds.items())
        return f"{self.total:.1f} s ({parts})"


@dataclass(frozen=True)
class TableMaintenance:
    table: str
    before: Layout
    after: Layout
    rows: int  # from metadata, checked unchanged
    fingerprint: Fingerprint | None  # when a checksum was taken (full, or compaction rewrote)
    rewritten_files: int
    added_files: int
    deleted_data_files: int
    orphans_removed: int
    times: StepTimes

    def summary(self) -> str:
        b, a = self.before, self.after
        checked = (
            f"checksum {self.fingerprint.checksum} unchanged"
            if self.fingerprint
            else "no data rewritten, checksum not needed"
        )
        return (
            f"{self.table:<26} data files {b.data_files:>5} -> {a.data_files:<5}"
            f" all files {b.all_data_files:>5} -> {a.all_data_files:<5}"
            f" manifests {b.manifests:>3} -> {a.manifests:<3}"
            f" snapshots {b.snapshots:>3} -> {a.snapshots:<3}"
            f" orphans {self.orphans_removed:>3}  rows {self.rows:,} unchanged, {checked}"
            f"  time {self.times}"
        )


class MaintenanceChangedData(RuntimeError):
    """A table's rows or checksum differ, or a still-referenced file was deleted. Never
    expected; stop and look."""


def _ts(t: datetime) -> str:
    """A Spark SQL timestamp literal; the session time zone is UTC (`now` must be UTC)."""
    return f"TIMESTAMP '{t.strftime('%Y-%m-%d %H:%M:%S')}'"


def _head(spark: SparkSession, ident: str) -> tuple[int | None, int]:
    """The current snapshot id (None if there is none) and the row count recorded in the
    current data files' metadata: no data file is read."""
    ref = spark.sql(f"SELECT snapshot_id FROM {ident}.refs WHERE name = 'main'").first()
    rows = spark.sql(f"SELECT coalesce(sum(record_count), 0) FROM {ident}.data_files").first()
    return (ref[0] if ref else None), rows[0]


def _bare(path: str) -> str:
    """A file path without its scheme (`s3://`, `s3a://`, `file:`), for comparing paths that
    listing and metadata may spell differently."""
    return re.sub(r"^[a-z0-9]+:/*", "/", path)


def maintain_table(
    spark: SparkSession, catalog: str, table: str, now: datetime, policy: Policy
) -> TableMaintenance:
    ident = table_ident(catalog, table)
    call = f"CALL {catalog}.system"  # tables are passed catalog-qualified: see below
    t = StepTimes()

    with t("measure"):
        before = Layout.of(spark, ident)
        start_snapshot, start_rows = _head(spark, ident)
    fp: Fingerprint | None = None
    if policy.verify == "full":
        with t("checksum"):
            fp = fingerprint(spark, ident)

    # The procedures get `lhs.lhs_bronze.t`: given `lhs_bronze.t`, Iceberg first tries
    # `lhs_bronze` as a catalog and logs a CATALOG_NOT_FOUND error for every call.
    cutoff = (now - timedelta(days=policy.compact_after_days)).date().isoformat()
    with t("compact"):
        rewrite = spark.sql(
            f"{call}.rewrite_data_files(table => '{ident}',"
            f" where => \"_landing_date < '{cutoff}'\","
            " options => map('min-input-files', '2', 'partial-progress.enabled', 'true'))"
        ).first()
    rewritten = rewrite["rewritten_data_files_count"]
    if policy.verify == "changed" and rewritten and start_snapshot is not None:
        with t("checksum"):
            was = fingerprint(spark, ident, snapshot_id=start_snapshot)
            fp = fingerprint(spark, ident)
        if fp != was:
            raise MaintenanceChangedData(f"{ident}: compaction changed {was} into {fp}")

    with t("manifests"):
        if spark.sql(f"SELECT count(*) FROM {ident}.manifests").first()[0] > 1:
            spark.sql(f"{call}.rewrite_manifests(table => '{ident}')").collect()

    expire_before = now - timedelta(days=policy.snapshot_days)
    deleted = 0
    with t("expire"):
        current, _ = _head(spark, ident)
        old = spark.sql(
            f"SELECT count(*) FROM {ident}.snapshots"
            f" WHERE committed_at < {_ts(expire_before)} AND snapshot_id != {current or -1}"
        ).first()[0]
        if old:
            expired = spark.sql(
                f"{call}.expire_snapshots(table => '{ident}',"
                f" older_than => {_ts(expire_before)}, retain_last => 1)"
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
    if end_rows != start_rows:
        raise MaintenanceChangedData(f"{ident}: {start_rows} rows before, {end_rows} after")
    if policy.verify == "full":
        with t("checksum"):
            end_fp = fingerprint(spark, ident)
        if end_fp != fp:
            raise MaintenanceChangedData(f"{ident}: before {fp}, after {end_fp}")

    return TableMaintenance(
        table=table,
        before=before,
        after=after,
        rows=end_rows,
        fingerprint=fp,
        rewritten_files=rewritten,
        added_files=rewrite["added_data_files_count"],
        deleted_data_files=deleted,
        orphans_removed=len(orphans),
        times=t,
    )


def run_maintenance(
    spark: SparkSession, catalog: str, tables: Iterable[str], now: datetime, policy: Policy
) -> list[TableMaintenance]:
    """Maintain every bronze table, `policy.parallel` at a time; results in the given order.
    Tables are independent (each step commits to its own table), so running them side by side
    is safe; the first failure is raised once the running tables finish."""
    with ThreadPoolExecutor(max_workers=policy.parallel) as pool:
        return list(pool.map(lambda t: maintain_table(spark, catalog, t, now, policy), tables))

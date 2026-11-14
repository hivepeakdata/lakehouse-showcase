"""Bronze maintenance under local Spark and Iceberg (slice 4's local done-when)."""

from __future__ import annotations

import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from lhs_bronze.bronze import run_day, table_ident
from lhs_bronze.check import fingerprint
from lhs_bronze.landing import Landing
from lhs_bronze.maintenance import Layout, Policy, maintain_table, run_maintenance
from tests.conftest import PLATFORM
from tests.test_bronze import DAY, DRIFT

TX = "transactions"


@pytest.fixture
def two_days(spark, catalog, landing_root, spec) -> str:
    """Two landing days in every table, the first written twice (so one replaced file is left
    to an old snapshot), then the transactions of DAY split into five files, as if that day had
    arrived in several writes. Rows are unchanged throughout."""
    landing = Landing.open(landing_root, PLATFORM)
    for day, run_id in ((DAY, "first"), (DRIFT, "first"), (DAY, "rerun")):
        run_day(spark, landing, spec, catalog, day, run_id=run_id)
    ident = table_ident(catalog, TX)
    day_rows = spark.table(ident).filter(F.col("_landing_date") == F.lit(DAY)).localCheckpoint()
    (
        day_rows.repartition(5)
        .writeTo(ident)
        .option("distribution-mode", "none")  # keep the five tasks' files apart
        .overwrite(F.col("_landing_date") == F.lit(DAY))
    )
    return catalog


def _files_per_day(spark, ident: str) -> dict:
    rows = spark.sql(f"SELECT partition._landing_date d, file_count n FROM {ident}.partitions")
    return {r["d"]: r["n"] for r in rows.collect()}


def test_maintenance_compacts_expires_and_keeps_the_data(spark, two_days, spec):
    ident = table_ident(two_days, TX)
    assert _files_per_day(spark, ident)[DAY] == 5
    before = fingerprint(spark, ident)
    now = datetime.now(UTC) + timedelta(seconds=1)  # every snapshot so far is older

    results = run_maintenance(spark, two_days, spec.tables, now, Policy(snapshot_days=0))

    tx = next(r for r in results if r.table == TX)
    assert (tx.rewritten_files, tx.added_files) == (5, 1)
    assert _files_per_day(spark, ident) == {DAY: 1, DRIFT: 1}
    assert tx.after.data_files == tx.before.data_files - 4
    assert tx.before.all_data_files > tx.before.data_files  # old snapshots kept older files
    assert tx.deleted_data_files > 0
    assert tx.after.all_data_files == tx.after.data_files  # only the current files remain
    assert tx.after.snapshots == 2  # the compaction and manifest rewrite, both after `now`
    assert tx.fingerprint == before == fingerprint(spark, ident)  # compaction: checksummed
    assert tx.rows == before.rows
    for r in results:
        assert r.after.all_data_files == r.after.data_files, r.table
        if r.table != TX:  # nothing rewritten: metadata row count only, no data read
            assert r.fingerprint is None and r.rewritten_files == 0, r.table
        assert set(r.times.seconds) >= {"measure", "compact", "manifests", "expire", "orphans"}


def test_full_verification_checksums_every_table(spark, two_days, spec):
    now = datetime.now(UTC) + timedelta(seconds=1)
    results = run_maintenance(
        spark, two_days, spec.tables, now, Policy(snapshot_days=0, verify="full", parallel=1)
    )
    for r in results:
        assert r.fingerprint == fingerprint(spark, table_ident(two_days, r.table)), r.table
        assert r.fingerprint.rows == r.rows and "checksum" in r.times.seconds


def test_a_compaction_that_changed_rows_would_fail(spark, two_days, monkeypatch):
    import lhs_bronze.maintenance as m

    real = m.fingerprint

    def tampered(spark, ident, snapshot_id=None):
        fp = real(spark, ident, snapshot_id)
        return fp if snapshot_id is not None else m.Fingerprint(fp.rows, fp.checksum + 1)

    monkeypatch.setattr(m, "fingerprint", tampered)
    with pytest.raises(m.MaintenanceChangedData, match="compaction changed"):
        maintain_table(spark, two_days, TX, datetime.now(UTC), Policy())


def test_fingerprint_of_an_older_snapshot(spark, two_days):
    ident = table_ident(two_days, TX)
    first = spark.sql(f"SELECT snapshot_id FROM {ident}.snapshots ORDER BY committed_at").first()[0]
    assert fingerprint(spark, ident, snapshot_id=first) != fingerprint(spark, ident)


def test_recent_days_and_recent_snapshots_are_left_alone(spark, two_days):
    ident = table_ident(two_days, TX)
    # Measured from three days after DAY, so DAY is within the 7-day window; the snapshots
    # were written today, which is long after that `now`, so none is old enough to expire.
    now = datetime.combine(DAY + timedelta(days=3), datetime.min.time(), UTC)
    before = Layout.of(spark, ident)
    result = maintain_table(spark, two_days, TX, now, Policy())
    assert result.rewritten_files == 0 and result.deleted_data_files == 0
    assert _files_per_day(spark, ident)[DAY] == 5
    assert Layout.of(spark, ident).all_data_files == before.all_data_files


def test_orphan_files_older_than_the_limit_are_removed(spark, two_days):
    ident = table_ident(two_days, TX)
    data_file = spark.sql(f"SELECT file_path FROM {ident}.data_files LIMIT 1").first()[0]
    data_dir = Path(data_file.removeprefix("file:")).parent
    old, young = data_dir / "stray-old.parquet", data_dir / "stray-young.parquet"
    for f in (old, young):
        f.write_bytes(b"not referenced by any snapshot")
    ten_days_ago = time.time() - 10 * 86400
    os.utime(old, (ten_days_ago, ten_days_ago))

    result = maintain_table(spark, two_days, TX, datetime.now(UTC), Policy())

    assert result.orphans_removed == 1
    assert not old.exists() and young.exists()  # younger than 3 days: maybe a running write


def test_fingerprint_ignores_run_columns_and_sees_a_changed_row(spark, catalog, landing_root, spec):
    landing = Landing.open(landing_root, PLATFORM)
    ident = table_ident(catalog, TX)
    run_day(spark, landing, spec, catalog, DAY, run_id="a")
    first = fingerprint(spark, ident)
    run_day(spark, landing, spec, catalog, DAY, run_id="b")
    assert fingerprint(spark, ident) == first and first.rows > 0
    spark.sql(f"UPDATE {ident} SET status = concat(status, 'x') WHERE status IS NOT NULL")
    changed = fingerprint(spark, ident)
    assert changed.rows == first.rows and changed.checksum != first.checksum


def test_policy_refuses_an_orphan_window_under_a_day_and_unknown_settings():
    with pytest.raises(ValueError, match="orphan_days"):
        Policy(orphan_days=0)
    with pytest.raises(ValueError, match="verify"):
        Policy(verify="some")
    with pytest.raises(ValueError, match="parallel"):
        Policy(parallel=0)

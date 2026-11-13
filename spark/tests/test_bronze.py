"""The bronze job under local Spark and Iceberg (slice 1's done-when, ADR 0014)."""

from __future__ import annotations

import shutil
from collections import Counter
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lhs_bronze.bronze import run_backfill, run_day, table_ident
from lhs_bronze.landing import Landing, SchemaMismatch
from lhs_bronze.spec import RUN_COLUMNS
from tests.conftest import PLATFORM, new_catalog

DAY = date(2024, 6, 20)
DRIFT = date(2024, 7, 1)


def landing_counts(root: Path, table: str) -> Counter[date]:
    """Rows per landing day, from parquet footers."""
    counts: Counter[date] = Counter()
    for p in (root / PLATFORM / table).glob("dt=*/*.parquet"):
        counts[date.fromisoformat(p.parent.name[3:])] += pq.read_metadata(p).num_rows
    return counts


def bronze(spark, catalog: str, table: str) -> DataFrame:
    return spark.table(table_ident(catalog, table))


def data_only(df: DataFrame) -> DataFrame:
    """Everything except the columns that describe the run."""
    return df.drop(*RUN_COLUMNS)


def same_rows(a: DataFrame, b: DataFrame) -> bool:
    return a.exceptAll(b).isEmpty() and b.exceptAll(a).isEmpty()


@pytest.fixture(scope="module")
def backfilled(spark, landing_root, spec, tmp_path_factory) -> str:
    """One backfill shared by the tests that only read it (a backfill takes ~7 s)."""
    catalog = new_catalog(spark, tmp_path_factory.mktemp("backfilled"))
    run_backfill(spark, Landing.open(landing_root, PLATFORM), spec, catalog, run_id="backfill")
    return catalog


def day_rows(df: DataFrame, day: date) -> DataFrame:
    return df.filter(F.col("_landing_date") == F.lit(day))


def test_backfill_row_counts_equal_landing_per_table_and_day(spark, backfilled, landing_root, spec):
    for name in spec.tables:
        got = {
            r["_landing_date"]: r["n"]
            for r in bronze(spark, backfilled, name)
            .groupBy("_landing_date")
            .agg(F.count("*").alias("n"))
            .collect()
        }
        assert got == dict(landing_counts(landing_root, name)), name


def test_tables_are_iceberg_v2_partitioned_by_landing_day(spark, backfilled):
    ident = table_ident(backfilled, "transactions")
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {ident}").collect()}
    assert props.get("format-version") == "2"
    assert props.get("write.distribution-mode") == "hash"
    assert "_landing_date" in props.get("sort-order", "")
    partitions = spark.sql(f"SELECT * FROM {ident}.partitions").columns
    assert "partition" in partitions
    spec_cols = spark.sql(f"SELECT partition.* FROM {ident}.partitions").columns
    assert spec_cols == ["_landing_date"]


def test_duplicates_and_late_rows_are_kept(spark, backfilled, landing_root):
    tx = data_only(bronze(spark, backfilled, "transactions")).drop("_source_file")
    landing = spark.read.parquet(str(landing_root / PLATFORM / "transactions"))
    exact_dupes = tx.count() - tx.distinct().count()
    assert exact_dupes > 0
    late = tx.filter(F.to_date("updated_at") < F.col("_landing_date")).count()
    assert late > 0
    landing_late = landing.filter(F.to_date("updated_at") < F.col("dt")).count()
    assert late == landing_late


def test_both_merchant_columns_with_nulls_where_the_file_lacked_them(
    spark, backfilled, landing_root
):
    tx = bronze(spark, backfilled, "transactions")
    before = tx.filter(F.col("_landing_date") < F.lit(DRIFT))
    after = tx.filter(F.col("_landing_date") >= F.lit(DRIFT))
    assert before.count() > 0 and after.count() > 0
    assert before.filter(F.col("merchant_descriptor").isNotNull()).isEmpty()
    assert after.filter(F.col("merchant_name").isNotNull()).isEmpty()
    # Values are untouched: non-null counts equal landing's, day by day of the two shapes.
    root = landing_root / PLATFORM / "transactions"
    pre = sum(
        pq.read_table(p, columns=["merchant_name"])["merchant_name"].null_count
        for p in root.glob("dt=*/*.parquet")
        if date.fromisoformat(p.parent.name[3:]) < DRIFT
    )
    assert before.filter(F.col("merchant_name").isNull()).count() == pre


def test_null_keys_are_kept(spark, backfilled, landing_root):
    """merchant_id is null-injected upstream; bronze has no non-null constraints (D5)."""
    tx = bronze(spark, backfilled, "transactions")
    landing_nulls = sum(
        pq.read_table(p, columns=["merchant_id"])["merchant_id"].null_count
        for p in (landing_root / PLATFORM / "transactions").glob("dt=*/*.parquet")
    )
    assert landing_nulls > 0
    assert tx.filter(F.col("merchant_id").isNull()).count() == landing_nulls


def test_lineage_columns(spark, backfilled):
    tx = bronze(spark, backfilled, "transactions")
    row = tx.filter(F.col("_landing_date") == F.lit(DAY)).first()
    assert f"dt={DAY}" in row["_source_file"]
    assert row["_run_id"] == "backfill"
    assert row["_ingested_at"] is not None


def test_day_rerun_gives_the_same_rows_as_the_backfill(
    spark, catalog, backfilled, landing_root, spec
):
    landing = Landing.open(landing_root, PLATFORM)
    run_day(spark, landing, spec, catalog, DAY, run_id="day-1")
    first = {n: data_only(bronze(spark, catalog, n)).localCheckpoint() for n in spec.tables}
    run_day(spark, landing, spec, catalog, DAY, run_id="day-2")
    for name in spec.tables:
        again = data_only(bronze(spark, catalog, name))
        assert same_rows(again, first[name]), f"{name}: rerun changed the rows"
        from_backfill = day_rows(data_only(bronze(spark, backfilled, name)), DAY)
        assert same_rows(again, from_backfill), f"{name}: day run differs from the backfill"
    tx = bronze(spark, catalog, "transactions")
    assert {r["_run_id"] for r in tx.collect()} == {"day-2"}
    assert tx.count() > 0


def test_rerun_after_a_landing_folder_is_removed_empties_that_day(
    spark, catalog, landing_copy, spec
):
    landing = Landing.open(landing_copy, PLATFORM)
    run_day(spark, landing, spec, catalog, DAY, run_id="first")
    cards_before = bronze(spark, catalog, "cards").count()
    assert bronze(spark, catalog, "transactions").count() > 0 and cards_before > 0

    shutil.rmtree(landing_copy / PLATFORM / "transactions" / f"dt={DAY}")
    written = run_day(spark, landing, spec, catalog, DAY, run_id="rerun")

    assert written["transactions"] == 0
    assert bronze(spark, catalog, "transactions").isEmpty()
    assert bronze(spark, catalog, "cards").count() == cards_before


def test_schema_mismatch_fails_the_run_before_writing(spark, catalog, landing_copy, spec):
    path = sorted((landing_copy / PLATFORM / "users" / f"dt={DAY}").glob("*.parquet"))[0]
    t = pq.read_table(path)
    pq.write_table(t.append_column("surprise", t["email"]), path)

    with pytest.raises(SchemaMismatch, match="unexpected column 'surprise'"):
        run_day(spark, Landing.open(landing_copy, PLATFORM), spec, catalog, DAY, run_id="bad")
    for name in spec.tables:
        # users comes after merchants and accounts in the spec, so a check-as-you-go run would
        # have created those tables before failing.
        assert not spark.catalog.tableExists(table_ident(catalog, name)), name


def test_check_agrees_with_landing_and_spots_a_day_off_by_one_row(
    spark, backfilled, landing_root, spec
):
    from lhs_bronze.check import compare

    landing = Landing.open(landing_root, PLATFORM)
    results = compare(spark, backfilled, landing, spec)
    assert all(r.ok for r in results), [r.table for r in results if not r.ok]
    tx = next(r for r in results if r.table == "transactions")
    tx.bronze[DAY] -= 1  # as if bronze had lost a row that day
    assert tx.mismatched_days == [DAY]


def test_check_fails_a_missing_table(spark, catalog, landing_root, spec):
    from lhs_bronze.check import compare

    results = compare(spark, catalog, Landing.open(landing_root, PLATFORM), spec)
    assert all(r.problem == "table missing" and not r.ok for r in results)


def test_check_refuses_to_count_a_table_with_delete_files(spark, catalog):
    from lhs_bronze.check import Uncountable, bronze_rows

    ident = table_ident(catalog, "with_deletes")
    spark.sql(
        f"CREATE TABLE {ident} (id BIGINT, _landing_date DATE) USING iceberg "
        "PARTITIONED BY (_landing_date) "
        "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
    )
    spark.sql(f"INSERT INTO {ident} VALUES (1, DATE '2026-11-02'), (2, DATE '2026-11-02')")
    assert bronze_rows(spark, catalog, "with_deletes") == Counter({date(2026, 11, 2): 2})
    spark.sql(f"DELETE FROM {ident} WHERE id = 1")  # a position delete file, not a rewrite
    with pytest.raises(Uncountable, match="delete record"):
        bronze_rows(spark, catalog, "with_deletes")


def _with_a_run_landing_mid_run(monkeypatch, competing):
    """Make the next run call `competing()` after it has listed landing and taken its snapshots
    but before it writes, as if another job had committed in the meantime."""
    import lhs_bronze.bronze as b

    real = b.check_files
    pending = [competing]

    def check_then_compete(*args, **kwargs):
        if pending:
            pending.pop()()
        return real(*args, **kwargs)

    monkeypatch.setattr(b, "check_files", check_then_compete)


def test_a_backfill_overlapping_a_day_run_fails_instead_of_erasing_it(
    spark, catalog, landing_root, spec, monkeypatch
):
    landing = Landing.open(landing_root, PLATFORM)
    run_day(spark, landing, spec, catalog, DRIFT, run_id="before")
    _with_a_run_landing_mid_run(
        monkeypatch, lambda: run_day(spark, landing, spec, catalog, DAY, run_id="concurrent")
    )
    with pytest.raises(Exception, match="(?i)conflicting"):
        run_backfill(spark, landing, spec, catalog, run_id="stale-backfill")
    tx = bronze(spark, catalog, "transactions")
    assert {r["_run_id"] for r in tx.select("_run_id").distinct().collect()} == {
        "before",
        "concurrent",
    }


def test_day_runs_for_different_days_can_overlap(spark, catalog, landing_root, spec, monkeypatch):
    landing = Landing.open(landing_root, PLATFORM)
    run_day(spark, landing, spec, catalog, DRIFT, run_id="before")
    _with_a_run_landing_mid_run(
        monkeypatch, lambda: run_day(spark, landing, spec, catalog, DAY, run_id="other-day")
    )
    run_day(spark, landing, spec, catalog, DRIFT, run_id="rerun")
    days = {
        r["_landing_date"]: r["_run_id"]
        for r in bronze(spark, catalog, "transactions")
        .select("_landing_date", "_run_id")
        .distinct()
        .collect()
    }
    assert days == {DAY: "other-day", DRIFT: "rerun"}

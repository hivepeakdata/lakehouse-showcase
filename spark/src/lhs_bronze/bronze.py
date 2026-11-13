"""The bronze job: landing parquet to Iceberg, one table per landing table (ADR 0014).

Plain PySpark (ADR 0013): every function takes a `SparkSession`; nothing here knows whether it
runs on Glue or a laptop. The caller configures an Iceberg catalog and passes its name.

- `run_day` replaces `_landing_date = D` in every bronze table, including tables with no landing
  folder for D (their day is emptied), so a rerun never doubles or keeps stale rows.
- `run_backfill` replaces each whole table from all of landing, one commit per table.
- Overlapping runs fail instead of overwriting each other: each write is validated against the
  table as it was when the run started (`_commit_guard`).
- Bronze keeps landing values as they are and adds lineage columns; it never cleans,
  deduplicates or renames. A renamed column keeps both names (D3).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from lhs_bronze.landing import Landing, check_files
from lhs_bronze.spec import Spec, TableSpec, decimal_precision_scale

DATABASE = "lhs_bronze"
TABLE_PROPERTIES = {
    "format-version": "2",  # D6: stay on v2 until every query engine is confirmed to read v3
    "write.parquet.compression-codec": "zstd",
}
_DT_PATTERN = r"dt=(\d{4}-\d{2}-\d{2})"


def spark_type(data_type: str) -> T.DataType:
    simple: dict[str, T.DataType] = {
        "uuid": T.StringType(),
        "string": T.StringType(),
        "integer": T.LongType(),
        "boolean": T.BooleanType(),
        "date": T.DateType(),
        # Spark's TIMESTAMP is an instant (Iceberg timestamptz), what the UTC landing columns are.
        "timestamp_utc": T.TimestampType(),
    }
    if data_type in simple:
        return simple[data_type]
    ps = decimal_precision_scale(data_type)
    if ps is not None:
        return T.DecimalType(*ps)
    raise ValueError(f"unknown data_type {data_type!r}")


def struct(columns: Iterable[tuple[str, str]]) -> T.StructType:
    """All fields nullable: the simulator injects nulls on purpose, and silver enforces
    non-null, not bronze (D5)."""
    return T.StructType([T.StructField(n, spark_type(t), nullable=True) for n, t in columns])


def table_ident(catalog: str, table: str) -> str:
    return f"{catalog}.{DATABASE}.{table}"


@dataclass(frozen=True)
class Run:
    """What a run stamps on every row it writes."""

    run_id: str
    ingested_at: datetime

    @classmethod
    def start(cls, run_id: str) -> Run:
        return cls(run_id=run_id, ingested_at=datetime.now(UTC))


def current_snapshots(spark: SparkSession, catalog: str, names: Iterable[str]) -> dict[str, int]:
    """Each existing table's current snapshot id (absent: no table or no snapshot yet). Taken
    when a run starts, before it lists landing."""
    out = {}
    for name in names:
        ident = table_ident(catalog, name)
        if spark.catalog.tableExists(ident):
            rows = spark.sql(f"SELECT snapshot_id FROM {ident}.refs WHERE name = 'main'").collect()
            if rows:
                out[name] = rows[0]["snapshot_id"]
    return out


def _commit_guard(writer, base_snapshot: int | None):
    """Make an overwrite fail if another run committed matching rows since this run started.

    By default Iceberg retries a commit that lost a race and does not check what the other
    commit wrote, so the last writer would win silently: a backfill that listed landing before
    `day D` committed would erase D. Serializable isolation validates that no data or deletes
    matching the overwrite's filter were committed after `base_snapshot` (from the start of the
    table's history when the table had none). Runs for different days don't conflict."""
    writer = writer.option("isolation-level", "serializable")
    if base_snapshot is not None:
        writer = writer.option("validate-from-snapshot-id", str(base_snapshot))
    return writer


def ensure_table(spark: SparkSession, ident: str, schema: T.StructType) -> None:
    """Create the bronze table if it doesn't exist; if it does, its columns must be the spec's.
    A spec change that alters a bronze table is a deliberate migration, never done here."""
    if spark.catalog.tableExists(ident):
        have = [(f.name, f.dataType) for f in spark.table(ident).schema]
        want = [(f.name, f.dataType) for f in schema]
        if have != want:
            raise ValueError(
                f"{ident}: table columns differ from the spec; migrate the table deliberately.\n"
                f"  table: {have}\n  spec:  {want}"
            )
        return
    writer = (
        spark.createDataFrame([], schema)
        .writeTo(ident)
        .using("iceberg")
        .partitionedBy(F.col("_landing_date"))
    )
    for k, v in TABLE_PROPERTIES.items():
        writer = writer.tableProperty(k, v)
    writer.create()
    # Hash-distribute by partition and sort by landing day within each task, so Iceberg's
    # clustered writer keeps one file open at a time and each landing day becomes one file per
    # write. Without an ordering Iceberg uses its fanout writer, one open parquet file per
    # partition in a task: a backfill sends ~2,500 landing days through few tasks and runs out
    # of memory. (`WRITE ORDERED BY` would also work, but switches to range distribution.)
    spark.sql(
        f"ALTER TABLE {ident} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY _landing_date"
    )


def _read_group(
    spark: SparkSession,
    landing: Landing,
    landing_cols: tuple[tuple[str, str], ...],
    paths: list[str],
    landing_date: Column,
    bronze_schema: T.StructType,
    run: Run,
) -> DataFrame:
    """Read files that share one landing schema and shape them into bronze rows."""
    df = spark.read.schema(struct(landing_cols)).parquet(*[landing.uri(p) for p in paths])
    df = df.withColumn("_source_file", F.col("_metadata.file_path"))
    present = {n for n, _ in landing_cols}
    lineage = {
        "_landing_date": landing_date,
        "_source_file": F.col("_source_file"),
        "_ingested_at": F.lit(run.ingested_at),
        "_run_id": F.lit(run.run_id),
    }
    return df.select(
        *[
            (
                lineage[f.name]
                if f.name in lineage
                else F.col(f.name)
                if f.name in present
                else F.lit(None)  # the other name of a renamed column (D3)
            )
            .cast(f.dataType)
            .alias(f.name)
            for f in bronze_schema
        ]
    )


def _bronze_frame(
    spark: SparkSession,
    landing: Landing,
    spec: Spec,
    table: TableSpec,
    files_by_day: Mapping[date, list[str]],
    run: Run,
    day: date | None,
) -> DataFrame:
    """Bronze rows for the given files. With `day`, every file is from that landing day;
    without it (backfill), the landing day is read from each file's `dt=` folder."""
    schema = struct(table.bronze_columns(spec.metadata_columns))
    groups: dict[tuple[tuple[str, str], ...], list[str]] = {}
    for d, paths in files_by_day.items():
        groups.setdefault(table.landing_columns(d, spec.metadata_columns), []).extend(paths)
    landing_date = (
        F.lit(day)
        if day is not None
        else F.to_date(F.regexp_extract(F.col("_metadata.file_path"), _DT_PATTERN, 1))
    )
    frames = [
        _read_group(spark, landing, cols, paths, landing_date, schema, run)
        for cols, paths in groups.items()
    ]
    if not frames:
        return spark.createDataFrame([], schema)
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out


def _run(
    spark: SparkSession,
    landing: Landing,
    spec: Spec,
    catalog: str,
    run: Run,
    files_for: dict[str, dict[date, list[str]]],
    day: date | None,
    base: Mapping[str, int],
) -> dict[str, int]:
    # Check every table's files before writing any table, so a schema mismatch fails the run
    # without leaving it half written.
    rows = {
        name: check_files(landing, spec, spec.table(name), files)
        for name, files in files_for.items()
    }
    condition = F.col("_landing_date") == F.lit(day) if day is not None else F.lit(True)
    for name, files in files_for.items():
        ident = table_ident(catalog, name)
        df = _bronze_frame(spark, landing, spec, spec.table(name), files, run, day)
        ensure_table(spark, ident, df.schema)
        _commit_guard(df.writeTo(ident), base.get(name)).overwrite(condition)
    return rows


def run_day(
    spark: SparkSession,
    landing: Landing,
    spec: Spec,
    catalog: str,
    day: date,
    run_id: str,
) -> dict[str, int]:
    """Replace landing day `day` in every bronze table, including tables with no landing folder
    for `day` (their day is emptied). Returns landing rows written per table."""
    base = current_snapshots(spark, catalog, spec.tables)
    files_for: dict[str, dict[date, list[str]]] = {}
    for name in spec.tables:
        paths = landing.day_files(name, day)
        files_for[name] = {day: paths} if paths else {}
    return _run(spark, landing, spec, catalog, Run.start(run_id), files_for, day, base)


def run_backfill(
    spark: SparkSession,
    landing: Landing,
    spec: Spec,
    catalog: str,
    run_id: str,
) -> dict[str, int]:
    """Replace every bronze table with all of landing, one commit per table. Returns landing
    rows written per table."""
    base = current_snapshots(spark, catalog, spec.tables)
    files_for = {name: landing.table_files(name) for name in spec.tables}
    return _run(spark, landing, spec, catalog, Run.start(run_id), files_for, None, base)

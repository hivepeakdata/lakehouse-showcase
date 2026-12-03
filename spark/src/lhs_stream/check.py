"""`stream check`: the stream against the batch, row for row (ADR 0033, design D7).

For a landing day D, `lhs_stream.transaction_events` against `lhs_bronze.transactions` where
`_landing_date = D`. Any difference fails:

1. **Rows:** equal counts, after removing rows read twice from the same Kafka partition and
   offset (a window that re-reads a day). The removed replays are reported.
2. **Values:** an order-independent checksum of the compared columns (`schema.compared_columns`:
   what bronze loaded from landing, plus `_landing_date`; lineage on both sides left out), the
   same per-row hash and sum as `bronze check`'s fingerprint.
3. **Parse errors:** none in the whole table. A message that didn't parse may have no landing day,
   so it can't be attributed to one; any of them fails every day's check.
4. **The aggregate:** for every `spend_by_minute` window starting on D (event time, so its events
   may have landed on later days, up to five for late landing rows), a window the watermark has
   closed must have `events + late_events` (and the amounts) equal to what `transaction_events`
   holds for it, and a window still open must have no row yet. Events and late events are
   reported. Raw events, without removing replays: every row the job wrote went through the
   aggregate exactly once, so a replayed message is a late event there, not a missing one.

The check reads both tables after the job has stopped (or between its batches): a batch caught
between its two commits would show as a mismatch.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from lhs_bronze.spec import Spec
from lhs_stream.job import SPEND_KEY, latest_watermark
from lhs_stream.schema import (
    BRONZE_DATABASE,
    EVENTS,
    REPLAY_KEY,
    SPEND,
    TABLE,
    WINDOW,
    amount_type,
    compared_columns,
    table_ident,
)

_WINDOW_US = int(WINDOW.total_seconds() * 1_000_000)


def checksum(df: DataFrame, columns: list[str]) -> tuple[int, int]:
    """(rows, sum of a 64-bit hash of each row's JSON form): independent of row order. As in
    `lhs_bronze.check.fingerprint`: the JSON names every non-null field, so moving a value to
    another column changes the hash; the sum is a decimal so it can't overflow."""
    row_hash = F.xxhash64(F.to_json(F.struct(*columns))).cast("decimal(38,0)")
    r = df.agg(F.count(F.lit(1)).alias("rows"), F.sum(row_hash).alias("sum")).first()
    return r["rows"], int(r["sum"] or 0)


@dataclass(frozen=True)
class AggregateCheck:
    watermark_us: int | None
    closed_windows: int  # spend keys (account, window, status) starting on D, closed
    closed_events: int  # transaction_events rows in those windows
    counted: int  # their spend_by_minute `events`
    late: int  # their spend_by_minute `late_events`
    open_events: int  # events in windows the watermark hasn't closed yet (not in the aggregate)
    mismatched: int  # keys where the identity fails

    @property
    def ok(self) -> bool:
        return self.mismatched == 0


@dataclass(frozen=True)
class DayCheck:
    day: date
    bronze_rows: int
    stream_rows: int  # after removing replays
    replays: int
    bronze_checksum: int
    stream_checksum: int
    parse_errors: int  # in the whole table
    aggregate: AggregateCheck
    missing: list[str] = field(default_factory=list)  # tables that don't exist

    @property
    def problems(self) -> list[str]:
        out = [f"{t} missing" for t in self.missing]
        if not self.missing:
            if self.bronze_rows == 0:
                out.append("day not in bronze")
            if self.stream_rows == 0:
                out.append("day not streamed")
            if self.bronze_rows != self.stream_rows:
                out.append(f"rows differ: bronze {self.bronze_rows}, stream {self.stream_rows}")
            elif self.bronze_checksum != self.stream_checksum:
                out.append("checksums differ")
        if self.parse_errors:
            out.append(f"{self.parse_errors} parse error(s) in {EVENTS}")
        if not self.aggregate.ok:
            out.append(f"{SPEND}: {self.aggregate.mismatched} window(s) disagree with the events")
        return out

    @property
    def ok(self) -> bool:
        return not self.problems

    def summary(self) -> str:
        a = self.aggregate
        status = "OK" if self.ok else "FAILED: " + "; ".join(self.problems)
        same = "=" if self.bronze_checksum == self.stream_checksum else "!="
        return (
            f"{self.day}  bronze {self.bronze_rows:>6,}  stream {self.stream_rows:>6,}"
            f" (+{self.replays} replayed)  checksum {same}"
            f"  spend: {a.closed_windows:,} closed windows, {a.counted:,} counted"
            f" + {a.late:,} late = {a.closed_events:,} events, {a.open_events:,} still open"
            f"  {status}"
        )


def _on_day(col: Column, day: date) -> Column:
    """The timestamp falls on `day` in UTC. Not `col >= lit(datetime)`: PySpark reads a naive
    datetime in the Python process's local zone, which shifts the day on a laptop."""
    return F.to_date(col) == F.lit(day)


def check_aggregate(spark: SparkSession, catalog: str, spec: Spec, day: date) -> AggregateCheck:
    events_ident = table_ident(catalog, EVENTS)
    watermark = latest_watermark(spark, events_ident)
    money = amount_type(spec)
    zero = F.lit(0).cast(money)
    window_start = F.date_trunc("minute", F.col("updated_at"))
    events = (
        spark.table(events_ident)
        .filter(F.col("_parse_error").isNull() & _on_day(F.col("updated_at"), day))
        .withColumn("window_start", window_start)
        .groupBy(*SPEND_KEY)
        .agg(
            F.count(F.lit(1)).alias("n"),
            F.coalesce(F.sum("amount"), zero).cast(money).alias("n_amount"),
        )
        .select(
            *SPEND_KEY,
            "n",
            "n_amount",
            F.lit(0).cast("long").alias("events"),
            zero.alias("amount"),
            F.lit(0).cast("long").alias("late_events"),
            zero.alias("late_amount"),
            F.lit(0).alias("has_row"),
        )
    )
    spend = (
        spark.table(table_ident(catalog, SPEND))
        .filter(_on_day(F.col("window_start"), day))
        .select(
            *SPEND_KEY,
            F.lit(0).cast("long").alias("n"),
            zero.alias("n_amount"),
            "events",
            "amount",
            "late_events",
            "late_amount",
            F.lit(1).alias("has_row"),
        )
    )
    # A union and a group-by rather than a join: group-by keys treat nulls as equal.
    per_key = (
        events.unionByName(spend)
        .groupBy(*SPEND_KEY)
        .agg(*[F.sum(c).alias(c) for c in _SUMMED])
        .withColumn(
            "closed",
            F.lit(False)
            if watermark is None
            else (F.unix_micros("window_start") + F.lit(_WINDOW_US) <= F.lit(watermark)),
        )
        .withColumn(
            "bad",
            F.when(
                F.col("closed"),
                (F.col("n") != F.col("events") + F.col("late_events"))
                | (F.col("n_amount") != F.col("amount") + F.col("late_amount")),
            ).otherwise(F.col("has_row") > 0),
        )
    )
    r = per_key.agg(
        F.count(F.when(F.col("closed"), 1)).alias("closed_windows"),
        F.sum(F.when(F.col("closed"), F.col("n")).otherwise(0)).alias("closed_events"),
        F.sum(F.when(F.col("closed"), F.col("events")).otherwise(0)).alias("counted"),
        F.sum(F.when(F.col("closed"), F.col("late_events")).otherwise(0)).alias("late"),
        F.sum(F.when(~F.col("closed"), F.col("n")).otherwise(0)).alias("open_events"),
        F.count(F.when(F.col("bad"), 1)).alias("mismatched"),
    ).first()
    return AggregateCheck(
        watermark_us=watermark,
        closed_windows=r["closed_windows"],
        closed_events=int(r["closed_events"] or 0),
        counted=int(r["counted"] or 0),
        late=int(r["late"] or 0),
        open_events=int(r["open_events"] or 0),
        mismatched=r["mismatched"],
    )


_SUMMED = ("n", "n_amount", "events", "amount", "late_events", "late_amount", "has_row")


def check_day(spark: SparkSession, catalog: str, spec: Spec, day: date) -> DayCheck:
    tz = spark.conf.get("spark.sql.session.timeZone")
    if tz not in ("UTC", "Etc/UTC", "GMT", "Z"):
        raise ValueError(f"stream check needs a UTC session (spark.sql.session.timeZone={tz})")
    events_ident = table_ident(catalog, EVENTS)
    bronze_ident = table_ident(catalog, TABLE, BRONZE_DATABASE)
    missing = [
        i
        for i in (events_ident, table_ident(catalog, SPEND), bronze_ident)
        if not spark.catalog.tableExists(i)
    ]
    if missing:
        empty = AggregateCheck(None, 0, 0, 0, 0, 0, 0)
        return DayCheck(day, 0, 0, 0, 0, 0, 0, empty, missing)
    # A long-lived session caches table metadata; the job commits through its own session.
    for ident in (events_ident, table_ident(catalog, SPEND), bronze_ident):
        spark.sql(f"REFRESH TABLE {ident}")

    columns = compared_columns(spec)
    on_day = F.col("_landing_date") == F.lit(day)
    bronze_rows, bronze_sum = checksum(spark.table(bronze_ident).filter(on_day), columns)
    streamed = spark.table(events_ident).filter(on_day)
    raw_rows = streamed.count()
    stream_rows, stream_sum = checksum(streamed.dropDuplicates(list(REPLAY_KEY)), columns)
    parse_errors = spark.table(events_ident).filter(F.col("_parse_error").isNotNull()).count()
    return DayCheck(
        day=day,
        bronze_rows=bronze_rows,
        stream_rows=stream_rows,
        replays=raw_rows - stream_rows,
        bronze_checksum=bronze_sum,
        stream_checksum=stream_sum,
        parse_errors=parse_errors,
        aggregate=check_aggregate(spark, catalog, spec, day),
    )

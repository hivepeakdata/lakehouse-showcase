"""The streaming job: Kafka messages to `transaction_events` and `spend_by_minute` (ADR 0031).

Plain PySpark (ADRs 0013, 0031): `start` takes a `SparkSession` and a streaming DataFrame with
Kafka's columns (`key`, `value`, `topic`, `partition`, `offset`, `timestamp`). On Glue that is
Spark's Kafka source (spark/glue/stream_entry.py); in the tests a file source. Each micro-batch
goes through `StreamWriter.process` (`foreachBatch`, every 30 s on Glue):

1. Parse the value with the schema from `platforms.yml` (`schema.message_schema`). A message
   that doesn't parse is kept, with `_parse_error` saying why and the value in `_raw`.
2. Append the batch to `transaction_events`, raw like bronze: no dedup, no renames (ADR 0014).
3. MERGE into `spend_by_minute`: the windows the watermark closed in this batch, and the batch's
   late events.

**The watermark is the job's own, not Spark's.** `foreachBatch` sees each batch as a static
DataFrame, so Spark's `withWatermark` state can't serve a sink that also writes the raw events
(one query, two tables: ADR 0031). The job keeps the same rule by hand: after batch B the
watermark is max(previous watermark, latest `updated_at` seen in B - 10 minutes); an event is late
when its one-minute window ended at or before the watermark that held when its batch started (as
in Spark, lateness is judged against the previous batch's watermark). The watermark is stored in
the snapshot summary of each `transaction_events` commit, so it is committed atomically with the
rows it describes and survives restarts and new checkpoints. It is never reset: a new window's
query carries it on, so a window already counted is never counted again, and re-read events
become late events instead of double counts.

**Closed windows are computed from `transaction_events`, not from state.** When the watermark
passes a window's end, every event of that window that is in the table at that moment arrived
while the window was open, so the window's count is simply those rows (read back right after
this batch's append). Events for it that arrive later are late: they go into `late_events` and
`late_amount` of the same row. So for every closed window, `events + late_events` equals the
events `transaction_events` holds for it, which is what `stream check` proves.

**Each write is idempotent on the batch** (exactly once with the checkpoint, D5). A batch is
identified by the streaming query's id (persistent across restarts from one checkpoint, new with a
new checkpoint) and Spark's batch id. Spark replays at most the last batch after a crash, with
the same offsets:

- `transaction_events`: each append records `lhs.query-id` and `lhs.batch-id` in its snapshot
  summary; a batch already there is not appended again, and its recorded watermarks are reused.
- `spend_by_minute`: each row records the query and batch that last changed it; the MERGE skips a
  row that this batch (or a later one of the same query) already changed. A crash between the
  two writes therefore redoes only the MERGE.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.functions import partitioning
from pyspark.sql.streaming import StreamingQuery

from lhs_bronze.bronze import TABLE_PROPERTIES, ensure_table
from lhs_bronze.spec import Spec
from lhs_stream.schema import (
    EVENTS,
    SPEND,
    WATERMARK_DELAY,
    WINDOW,
    amount_type,
    events_schema,
    message_schema,
    spend_schema,
    table_ident,
)

TRIGGER = {"processingTime": "30 seconds"}
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"  # sim stream: microseconds and a Z, always
SPEND_KEY = ("account_id", "window_start", "status")

# Snapshot summary keys on transaction_events commits.
QUERY_ID = "lhs.query-id"
BATCH_ID = "lhs.batch-id"
WATERMARK_BEFORE = "lhs.watermark-before-us"
WATERMARK = "lhs.watermark-us"

_CORRUPT = "_corrupt_record"
_WINDOW_US = int(WINDOW.total_seconds() * 1_000_000)
_DELAY_US = int(WATERMARK_DELAY.total_seconds() * 1_000_000)
_BIND_TIMEOUT_S = 300


# ---------------------------------------------------------------- parsing


def parse(source: DataFrame, spec: Spec, batch_id: int, run_id: str) -> DataFrame:
    """Kafka rows to `transaction_events` rows. Never drops a row."""
    msg = message_schema(spec)
    with_corrupt = T.StructType([*msg.fields, T.StructField(_CORRUPT, T.StringType())])
    options = {
        "mode": "PERMISSIVE",
        "columnNameOfCorruptRecord": _CORRUPT,
        "timestampFormat": TIMESTAMP_FORMAT,
    }
    value = F.col("value").cast("string")
    df = source.select(
        value.alias("_value"),
        F.from_json(value, with_corrupt, options).alias("_v"),
        F.col("topic").alias("_topic"),
        F.col("partition").cast("int").alias("_kafka_partition"),
        F.col("offset").cast("long").alias("_offset"),
        F.col("timestamp").alias("_kafka_ts"),
    )
    # With a corrupt-record column, PERMISSIVE parsing never returns a null struct: anything
    # that isn't a JSON object of the schema's types (`not json`, `[1]`, `null`, `"amount":
    # "abc"`, a timestamp without microseconds and Z) fills `_corrupt_record`.
    error = (
        F.when(F.col("_value").isNull(), F.lit("null value"))
        .when(
            F.col(f"_v.{_CORRUPT}").isNotNull(),
            F.lit("malformed JSON or a value of the wrong type"),
        )
        .when(F.col("_v._landing_date").isNull(), F.lit("no _landing_date"))
    )
    lineage: dict[str, Column] = {
        "_topic": F.col("_topic"),
        "_kafka_partition": F.col("_kafka_partition"),
        "_offset": F.col("_offset"),
        "_kafka_ts": F.col("_kafka_ts"),
        "_ingested_at": F.current_timestamp(),
        "_micro_batch_id": F.lit(batch_id),
        "_run_id": F.lit(run_id),
        "_parse_error": error,
        "_raw": F.when(error.isNotNull(), F.col("_value")),
    }
    return df.select(
        *[
            (lineage[f.name] if f.name in lineage else F.col(f"_v.{f.name}"))
            .cast(f.dataType)
            .alias(f.name)
            for f in events_schema(spec)
        ]
    )


def _valid() -> Column:
    """Events the aggregate counts: parsed, with an event time."""
    return F.col("_parse_error").isNull() & F.col("updated_at").isNotNull()


def _windowed(df: DataFrame) -> DataFrame:
    start = F.date_trunc("minute", F.col("updated_at"))
    return (
        df.filter(_valid())
        .withColumn("window_start", start)
        .withColumn("_end_us", F.unix_micros(start) + F.lit(_WINDOW_US))
    )


def advance(before: int | None, batch_max_us: int | None) -> int | None:
    """The watermark after a batch whose latest event time is `batch_max_us` (micros)."""
    if batch_max_us is None:
        return before
    candidate = batch_max_us - _DELAY_US
    return candidate if before is None else max(before, candidate)


# ---------------------------------------------------------------- tables


def ensure_tables(spark: SparkSession, catalog: str, spec: Spec) -> None:
    """Create both tables on first use (the job creates them, not Terraform, as in bronze);
    if they exist, their columns must be the spec's."""
    ensure_table(spark, table_ident(catalog, EVENTS), events_schema(spec))
    ident = table_ident(catalog, SPEND)
    schema = spend_schema(spec)
    if spark.catalog.tableExists(ident):
        have = [(f.name, f.dataType) for f in spark.table(ident).schema]
        want = [(f.name, f.dataType) for f in schema]
        if have != want:
            raise ValueError(f"{ident}: columns differ from the job's; migrate deliberately")
        return
    writer = (
        spark.createDataFrame([], schema)
        .writeTo(ident)
        .using("iceberg")
        .partitionedBy(partitioning.days(F.col("window_start")))
    )
    for k, v in TABLE_PROPERTIES.items():
        writer = writer.tableProperty(k, v)
    writer.create()


def committed(spark: SparkSession, ident: str, query_id: str, batch_id: int) -> dict | None:
    """The summary of the `transaction_events` snapshot that this batch committed, if any."""
    summary = F.col("summary")
    rows = (
        spark.table(f"{ident}.snapshots")
        .filter(
            (summary[QUERY_ID] == F.lit(query_id)) & (summary[BATCH_ID] == F.lit(str(batch_id)))
        )
        .select("summary")
        .collect()
    )
    return dict(rows[0]["summary"]) if rows else None


def latest_watermark(spark: SparkSession, ident: str) -> int | None:
    """The watermark of the newest stream commit (any query), in micros; None before the first."""
    w = F.col("summary")[WATERMARK]
    rows = (
        spark.table(f"{ident}.snapshots")
        .filter(w.isNotNull())
        .orderBy(F.col("committed_at").desc())
        .select(w.alias("w"))
        .limit(1)
        .collect()
    )
    return int(rows[0]["w"]) if rows else None


def _opt_int(value: str | None) -> int | None:
    return None if value is None else int(value)


# ---------------------------------------------------------------- the batch


@dataclass(frozen=True)
class BatchResult:
    batch_id: int
    rows: int
    parse_errors: int
    appended: bool  # False: the batch was already in transaction_events (a replay)
    watermark_before: int | None
    watermark: int | None
    closed_rows: int  # spend_by_minute rows of windows closed by this batch
    late_rows: int  # spend_by_minute rows given late events by this batch
    merged: int  # spend_by_minute rows changed or inserted (0 on a full replay)

    def summary(self) -> str:
        if self.rows == 0:
            return f"batch {self.batch_id}: empty"
        replay = "" if self.appended else " (replayed: append skipped)"
        return (
            f"batch {self.batch_id}: {self.rows} events, {self.parse_errors} parse errors"
            f"{replay}; watermark {self.watermark}; {self.closed_rows} closed and "
            f"{self.late_rows} late spend rows, {self.merged} merged"
        )


class StreamWriter:
    """The `foreachBatch` function. `bind` gives it the streaming query's id once started."""

    def __init__(self, catalog: str, spec: Spec, run_id: str, query_id: str | None = None):
        self.catalog = catalog
        self.spec = spec
        self.run_id = run_id
        self.query_id = query_id
        self._bound = threading.Event()
        if query_id is not None:
            self._bound.set()
        self.results: list[BatchResult] = []

    def bind(self, query_id: str) -> None:
        self.query_id = query_id
        self._bound.set()

    def __call__(self, source: DataFrame, batch_id: int) -> None:
        # The first batch can start before `start()` has returned the query to bind.
        if not self._bound.wait(_BIND_TIMEOUT_S):
            raise RuntimeError("StreamWriter was never bound to a streaming query")
        result = self.process(source, batch_id)
        self.results.append(result)
        print(f"lhs_stream {result.summary()}", flush=True)

    def process(self, source: DataFrame, batch_id: int) -> BatchResult:
        if self.query_id is None:
            raise RuntimeError("no query id")
        spark = source.sparkSession
        events_ident = table_ident(self.catalog, EVENTS)
        spark.sql(f"REFRESH TABLE {events_ident}")
        events = parse(source, self.spec, batch_id, self.run_id).persist()
        try:
            counts = events.agg(
                F.count(F.lit(1)).alias("n"),
                F.count("_parse_error").alias("errors"),
                F.max(F.when(_valid(), F.unix_micros("updated_at"))).alias("max_us"),
            ).first()
            if counts["n"] == 0:
                return BatchResult(batch_id, 0, 0, False, None, None, 0, 0, 0)
            prior = committed(spark, events_ident, self.query_id, batch_id)
            if prior is not None:
                before = _opt_int(prior.get(WATERMARK_BEFORE))
                after = _opt_int(prior.get(WATERMARK))
            else:
                before = latest_watermark(spark, events_ident)
                after = advance(before, counts["max_us"])
                self.append_events(events, batch_id, before, after)
            closed, late, merged = self.merge_spend(events, batch_id, before, after)
            return BatchResult(
                batch_id,
                counts["n"],
                counts["errors"],
                prior is None,
                before,
                after,
                closed,
                late,
                merged,
            )
        finally:
            events.unpersist()

    def append_events(
        self, events: DataFrame, batch_id: int, before: int | None, after: int | None
    ) -> None:
        props = {QUERY_ID: self.query_id, BATCH_ID: str(batch_id)}
        if before is not None:
            props[WATERMARK_BEFORE] = str(before)
        if after is not None:
            props[WATERMARK] = str(after)
        writer = events.writeTo(table_ident(self.catalog, EVENTS))
        for k, v in props.items():
            writer = writer.option(f"snapshot-property.{k}", v)
        writer.append()

    def spend_source(
        self, events: DataFrame, batch_id: int, before: int | None, after: int | None
    ) -> DataFrame | None:
        """This batch's changes to `spend_by_minute`: late events (their window had closed
        before the batch), and the windows the watermark closed in this batch."""
        spark = events.sparkSession
        money = amount_type(self.spec)
        zero_money = F.lit(0).cast(money)
        total = F.coalesce(F.sum("amount"), zero_money).cast(money)
        count = F.count(F.lit(1)).cast("long")
        parts: list[DataFrame] = []
        if before is not None:
            late = _windowed(events).filter(F.col("_end_us") <= F.lit(before))
            parts.append(
                late.groupBy(*SPEND_KEY).agg(
                    F.lit(0).cast("long").alias("events"),
                    zero_money.alias("amount"),
                    count.alias("late_events"),
                    total.alias("late_amount"),
                )
            )
        if after is not None and (before is None or after > before):
            events_ident = table_ident(self.catalog, EVENTS)
            spark.sql(f"REFRESH TABLE {events_ident}")
            table = spark.table(events_ident)
            # The coarse filter on updated_at lets Iceberg skip files by column statistics.
            coarse = F.col("updated_at") < F.timestamp_micros(F.lit(after))
            closes = F.col("_end_us") <= F.lit(after)
            if before is not None:
                coarse &= F.col("updated_at") >= F.timestamp_micros(F.lit(before - _WINDOW_US))
                closes &= F.col("_end_us") > F.lit(before)
            closing = _windowed(table.filter(coarse)).filter(closes)
            parts.append(
                closing.groupBy(*SPEND_KEY).agg(
                    count.alias("events"),
                    total.alias("amount"),
                    F.lit(0).cast("long").alias("late_events"),
                    zero_money.alias("late_amount"),
                )
            )
        if not parts:
            return None
        src = parts[0]
        for p in parts[1:]:
            src = src.unionByName(p)  # disjoint: late windows end <= before < closing ones
        extra = {
            "window_end": F.col("window_start") + F.expr("INTERVAL 1 MINUTE"),
            "_query_id": F.lit(self.query_id),
            "_micro_batch_id": F.lit(batch_id).cast("long"),
            "_updated_at": F.current_timestamp(),
        }
        return src.select(
            *[
                (extra[f.name] if f.name in extra else F.col(f.name)).cast(f.dataType).alias(f.name)
                for f in spend_schema(self.spec)
            ]
        )

    def merge_spend(
        self, events: DataFrame, batch_id: int, before: int | None, after: int | None
    ) -> tuple[int, int, int]:
        src = self.spend_source(events, batch_id, before, after)
        if src is None:
            return 0, 0, 0
        # A local checkpoint, not persist(): Spark 4.1 can't plan a MERGE whose source still
        # references an Iceberg table read (`No plan for TableReference`). It also fixes the
        # source, so the count below and the MERGE see the same rows.
        src = src.localCheckpoint(eager=True)
        spark = src.sparkSession
        spend_ident = table_ident(self.catalog, SPEND)
        spark.sql(f"REFRESH TABLE {spend_ident}")
        # Rows this batch hasn't applied yet; on a full replay none, and no MERGE runs.
        target = spark.table(spend_ident).select(
            *SPEND_KEY, F.col("_query_id").alias("t_q"), F.col("_micro_batch_id").alias("t_b")
        )
        on = [src[k].eqNullSafe(target[k]) for k in SPEND_KEY]
        done = (F.col("t_q") == F.lit(self.query_id)) & (F.col("t_b") >= F.lit(batch_id))
        pending = src.join(target, on, "left").filter(F.col("t_q").isNull() | ~done)
        c = pending.agg(
            F.count(F.lit(1)).alias("rows"),
            F.count(F.when(F.col("events") > 0, 1)).alias("closed"),
            F.count(F.when(F.col("late_events") > 0, 1)).alias("late"),
        ).first()
        if c["rows"] == 0:
            return 0, 0, 0
        view = f"lhs_spend_src_{batch_id}"
        src.createOrReplaceTempView(view)
        # `<=>`: a null account or status still matches its own row on a replay.
        cond = " AND ".join(f"t.{k} <=> s.{k}" for k in SPEND_KEY)
        spark.sql(
            f"""
            MERGE INTO {spend_ident} t USING {view} s ON {cond}
            WHEN MATCHED AND NOT (
                t._query_id = s._query_id AND t._micro_batch_id >= s._micro_batch_id
            )
            THEN UPDATE SET
                events = t.events + s.events,
                amount = t.amount + s.amount,
                late_events = t.late_events + s.late_events,
                late_amount = t.late_amount + s.late_amount,
                _query_id = s._query_id,
                _micro_batch_id = s._micro_batch_id,
                _updated_at = s._updated_at
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        spark.catalog.dropTempView(view)
        return c["closed"], c["late"], c["rows"]


def start(
    spark: SparkSession,
    source: DataFrame,
    catalog: str,
    spec: Spec,
    checkpoint: str,
    run_id: str,
    trigger: dict | None = None,
    query_name: str = "lhs_stream",
) -> tuple[StreamingQuery, StreamWriter]:
    """Start the query; the caller waits on it (`awaitTermination`) or stops it."""
    ensure_tables(spark, catalog, spec)
    writer = StreamWriter(catalog, spec, run_id)
    query = (
        source.writeStream.queryName(query_name)
        .foreachBatch(writer)
        .option("checkpointLocation", checkpoint)
        .trigger(**(trigger or TRIGGER))
        .start()
    )
    writer.bind(str(query.id))
    return query, writer


def run_until_idle(
    query: StreamingQuery,
    writer: StreamWriter,
    idle_seconds: float,
    poll_seconds: float = 5.0,
    clock: Callable[[], float] = time.monotonic,
    first_event_grace: float = 600.0,
) -> bool:
    """Wait on the query; stop it once it has read events and then `idle_seconds` pass with none.

    For a window run by a workflow (slice 4): the replay ends, the query drains what is left and
    stops itself, so the run ends SUCCEEDED and an orchestrator can wait for it like any job. It
    waits up to `first_event_grace` seconds for the first event (the producer may start after the
    job; a retried run may find everything already read, and then it ends instead of hanging),
    and never stops while a batch runs or the source reports data, so a stop never leaves an
    unfinished batch. Returns
    True when it stopped for idleness, False when the query ended on its own; a failed query
    raises from `awaitTermination`.
    """
    seen, last, started = 0, None, clock()
    while True:
        if query.awaitTermination(poll_seconds):
            return False
        rows, now = sum(r.rows for r in writer.results), clock()
        status = query.status
        if rows != seen or (seen and status.get("isDataAvailable")):
            seen, last = rows, now  # new events, or more waiting: not idle
            continue
        # An idle trigger is briefly active too (it asks Kafka for offsets): wait, don't reset.
        if status.get("isTriggerActive"):
            continue
        idle = now - (started if last is None else last)
        if idle >= (first_event_grace if last is None else idle_seconds):
            print(f"lhs_stream: {seen} events, idle {idle:.0f} s: stopping", flush=True)
            query.stop()
            query.awaitTermination()
            return True

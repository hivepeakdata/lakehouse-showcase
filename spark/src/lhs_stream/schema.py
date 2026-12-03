"""Schemas of the Kafka message and of the two streaming tables, from `platforms.yml` (ADR 0030).

The message value is a landing row of `transactions` as `sim stream` publishes it: every data
column (both sides of a rename, D3 of the bronze design, whichever the day has), the metadata
columns, then `_landing_date` and `_event_seq`. Nothing here lists a column by hand: the data and
metadata columns come from the spec through `lhs_bronze.spec`, the same code that gives bronze its
schema, so the stream and bronze can't disagree about a type.

- `transaction_events`: the parsed message plus Kafka lineage, raw like bronze (ADRs 0014, 0031).
- `spend_by_minute`: per account, one-minute event-time window and status, the events counted
  when the window closed and those that arrived after it closed (late).
"""

from __future__ import annotations

from datetime import timedelta

from pyspark.sql import types as T

from lhs_bronze.bronze import spark_type
from lhs_bronze.spec import LINEAGE_COLUMNS, Spec, TableSpec

DATABASE = "lhs_stream"
TABLE = "transactions"  # the landing table the stream carries
EVENTS = "transaction_events"
SPEND = "spend_by_minute"
BRONZE_DATABASE = "lhs_bronze"

WINDOW = timedelta(minutes=1)
WATERMARK_DELAY = timedelta(minutes=10)

PRODUCER_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_landing_date", "date"),
    ("_event_seq", "integer"),
)
"""What `sim stream` adds to each landing row (ADR 0030)."""

KAFKA_LINEAGE: tuple[tuple[str, T.DataType], ...] = (
    ("_topic", T.StringType()),
    ("_kafka_partition", T.IntegerType()),
    ("_offset", T.LongType()),
    ("_kafka_ts", T.TimestampType()),
    ("_ingested_at", T.TimestampType()),
    ("_micro_batch_id", T.LongType()),
    ("_run_id", T.StringType()),
    ("_parse_error", T.StringType()),
    ("_raw", T.StringType()),
)
"""Columns the job adds to every event: where it came from and which run wrote it. `_raw` holds
the message value only when it didn't parse (`_parse_error` says why). The micro-batch is
`_micro_batch_id`, not `_batch_id` as design D5 first wrote: landing rows already carry a
`_batch_id` (the simulator's daily batch, a spec metadata column), which the raw table keeps
under its own name (ADR 0014). The partition is `_kafka_partition`, not `_partition`: Iceberg
reserves `_partition` for a metadata column and refuses row-level operations (DELETE, UPDATE,
MERGE, which maintenance or a fix may need) on a table with a column of that name."""

REPLAY_KEY = ("_topic", "_kafka_partition", "_offset")
"""A message read twice (a window that re-reads a day) has the same partition and offset."""

ICEBERG_RESERVED = frozenset({"_file", "_pos", "_deleted", "_spec_id", "_partition", "_row_id"})

BRONZE_ONLY_LINEAGE = frozenset(n for n, _ in LINEAGE_COLUMNS) - {"_landing_date"}
"""Bronze lineage that the stream doesn't have (`_source_file`, `_ingested_at`, `_run_id`)."""


def table_ident(catalog: str, table: str, database: str = DATABASE) -> str:
    return f"{catalog}.{database}.{table}"


def _fields(columns: tuple[tuple[str, str], ...]) -> list[T.StructField]:
    # All nullable, as in bronze: the simulator injects nulls on purpose.
    return [T.StructField(n, spark_type(t), nullable=True) for n, t in columns]


def landing_columns(spec: Spec) -> tuple[tuple[str, str], ...]:
    """Data columns (both names of a renamed column) and metadata columns, in bronze's order."""
    table: TableSpec = spec.table(TABLE)
    lineage = {n for n, _ in LINEAGE_COLUMNS}
    return tuple(c for c in table.bronze_columns(spec.metadata_columns) if c[0] not in lineage)


def message_schema(spec: Spec) -> T.StructType:
    """The JSON value's fields, in the order `transaction_events` stores them."""
    return T.StructType(_fields(landing_columns(spec) + PRODUCER_COLUMNS))


def events_schema(spec: Spec) -> T.StructType:
    names = {f.name for f in message_schema(spec)}
    lineage_names = {n for n, _ in KAFKA_LINEAGE}
    clash = sorted((names & lineage_names) | ((names | lineage_names) & ICEBERG_RESERVED))
    if clash:
        raise ValueError(f"column names clash with the spec's or Iceberg's own: {clash}")
    lineage = [T.StructField(n, t, nullable=True) for n, t in KAFKA_LINEAGE]
    return T.StructType(list(message_schema(spec).fields) + lineage)


def compared_columns(spec: Spec) -> list[str]:
    """The columns `stream check` compares with bronze: everything bronze loaded from landing,
    plus `_landing_date`. Bronze's run lineage and the stream's Kafka lineage are left out, as
    is `_event_seq`, which bronze doesn't have."""
    return [n for n, _ in landing_columns(spec)] + ["_landing_date"]


def amount_type(spec: Spec) -> T.DecimalType:
    """Sums of `amount`, with ten more digits than one amount (Spark's own rule for `sum`)."""
    base = spark_type(dict(spec.table(TABLE).columns)["amount"])
    if not isinstance(base, T.DecimalType):
        raise ValueError(f"transactions.amount must be a decimal, got {base}")
    return T.DecimalType(min(38, base.precision + 10), base.scale)


def spend_schema(spec: Spec) -> T.StructType:
    money = amount_type(spec)
    return T.StructType(
        [
            T.StructField("account_id", T.StringType()),
            T.StructField("window_start", T.TimestampType()),
            T.StructField("window_end", T.TimestampType()),
            T.StructField("status", T.StringType()),
            # counted when the window closed (the watermark passed its end)
            T.StructField("events", T.LongType()),
            T.StructField("amount", money),
            # arrived after the window closed: kept in transaction_events, counted here
            T.StructField("late_events", T.LongType()),
            T.StructField("late_amount", money),
            # the batch that last changed the row: makes a replayed batch a no-op
            T.StructField("_query_id", T.StringType()),
            T.StructField("_micro_batch_id", T.LongType()),
            T.StructField("_updated_at", T.TimestampType()),
        ]
    )

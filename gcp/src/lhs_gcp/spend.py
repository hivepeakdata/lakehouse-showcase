"""`gcp beam-check`: Beam's `spend_by_minute` on Dataflow against Spark's, minute for minute
(phase 5 slice 5, ADR 0053). Pure logic on polars frames: tests need no network and no
credentials.

A key is (`account_id`, `window_start`, `status`); nulls are values. A key's total is its
`events + late_events` and `amount + late_amount`: ADR 0034's identity says that total is every
valid event of the window, whichever engine split it into on-time and late, and the split
depends on each engine's watermark and on arrival order (spend.py in gcp/beam). So totals are
compared, exactly; the split is reported.

Beam writes one row per pane (a streaming sink appends). A pane written twice (a retried insert
that had landed) has the same key and `pane_index`: copies are removed and reported, as `gcp
check` reports duplicate deliveries (ADR 0052). Two panes with the same index and different
values can't be a retry: that fails.

Two references, both required to agree when both apply:

1. **The rule, on landing (every key).** `spend_by_minute`'s definition applied to the replayed
   landing day: rows with an `updated_at`, grouped by key, counted, `amount` summed with nulls
   ignored (0 when all are null). Every key Beam wrote must be here with the same total, and
   every key here must be in Beam's output. This covers what Spark's table can't: windows of
   earlier days that the day's late landing rows fall in, and the last minutes of the day,
   which Spark's watermark leaves open (no row) where a Dataflow drain closes them.
2. **Spark's table, `lhs_stream.spend_by_minute` (when the day was streamed through Kafka).**
   Its closed windows starting on the day, restricted to keys whose events in
   `lhs_stream.transaction_events` all have `_landing_date` = the day: a key that also holds
   another landing day's event has a larger total in Spark than one day's replay can give, and
   is reported, not compared. On those keys Spark's row total must equal Beam's, and Beam must
   have every one of them.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

import polars as pl

KEY = ["account_id", "w", "status"]  # w: window_start as epoch microseconds, UTC
MINUTE_US = 60_000_000
MONEY = pl.Decimal(38, 9)  # BigQuery NUMERIC's scale; landing's (18,2), Spark's (28,2) widen
SAMPLE = 5
REFERENCE_SCHEMA = {
    "account_id": pl.String,
    "w": pl.Int64,
    "status": pl.String,
    "n": pl.Int64,
    "amount": MONEY,
}


def _epoch_us(col: str) -> pl.Expr:
    """Any timestamp column (naive UTC or zoned) as epoch microseconds."""
    return pl.col(col).dt.epoch("us")


def _key_text(df: pl.DataFrame) -> list[str]:
    return [
        f"{r['account_id']} {r['w']} {r['status']}" for r in df.select(KEY).head(SAMPLE).to_dicts()
    ]


# ---------------------------------------------------------------- the three sides


def reference(landing: pl.DataFrame) -> pl.DataFrame:
    """spend_by_minute's rule on landing rows: KEY, n, amount."""
    valid = landing.filter(pl.col("updated_at").is_not_null())
    return (
        valid.with_columns(w=_epoch_us("updated_at") // MINUTE_US * MINUTE_US)
        .group_by(KEY)
        .agg(
            n=pl.len().cast(pl.Int64),
            amount=pl.col("amount").cast(MONEY).sum().fill_null(0).cast(MONEY),
        )
    )


@dataclass
class BeamTotals:
    totals: pl.DataFrame  # KEY, n, amount, on_time, late, panes
    duplicate_panes: int
    conflicting_panes: int
    late_panes: int
    timings: dict[str, int]
    empty_panes: int = 0  # 0 events: Dataflow's drain fires a final pane per window it holds


def beam_totals(rows: pl.DataFrame) -> BeamTotals:
    """Beam's pane rows (one job's) summed per key, after removing copies of a pane."""
    data = ["events", "amount", "late_events", "late_amount", "pane_timing"]
    panes = rows.with_columns(
        w=_epoch_us("window_start"),
        amount=pl.col("amount").cast(MONEY),
        late_amount=pl.col("late_amount").cast(MONEY),
    )
    distinct = panes.unique(subset=[*KEY, "pane_index", *data])
    per_pane = distinct.group_by([*KEY, "pane_index"]).len()
    conflicting = per_pane.filter(pl.col("len") > 1).height
    timings = dict(distinct.group_by("pane_timing").len().iter_rows())
    totals = distinct.group_by(KEY).agg(
        n=(pl.col("events") + pl.col("late_events")).sum().cast(pl.Int64),
        amount=(pl.col("amount") + pl.col("late_amount")).sum().cast(MONEY),
        on_time=pl.col("events").sum().cast(pl.Int64),
        late=pl.col("late_events").sum().cast(pl.Int64),
        panes=pl.len().cast(pl.Int64),
    )
    return BeamTotals(
        totals=totals,
        duplicate_panes=panes.height - distinct.height,
        conflicting_panes=conflicting,
        late_panes=int(distinct.filter(pl.col("pane_timing") == "LATE").height),
        timings={str(k): int(v) for k, v in timings.items()},
        empty_panes=int(
            distinct.filter((pl.col("events") == 0) & (pl.col("late_events") == 0)).height
        ),
    )


def spark_totals(spend: pl.DataFrame) -> pl.DataFrame:
    """Spark's rows: KEY, n, amount, window_end (epoch us)."""
    return spend.select(
        pl.col("account_id"),
        _epoch_us("window_start").alias("w"),
        pl.col("status"),
        (pl.col("events") + pl.col("late_events")).cast(pl.Int64).alias("n"),
        (pl.col("amount").cast(MONEY) + pl.col("late_amount").cast(MONEY))
        .cast(MONEY)
        .alias("amount"),
        _epoch_us("window_end").alias("end"),
    )


def single_day_keys(events: pl.DataFrame, day: date) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Of `transaction_events` rows (updated_at, account_id, status, _landing_date,
    _parse_error), the keys whose valid events all landed on `day`, and the mixed ones."""
    valid = events.filter(pl.col("_parse_error").is_null() & pl.col("updated_at").is_not_null())
    per_key = (
        valid.with_columns(w=_epoch_us("updated_at") // MINUTE_US * MINUTE_US)
        .group_by(KEY)
        .agg(only_day=(pl.col("_landing_date") == pl.lit(day)).all())
    )
    return (
        per_key.filter(pl.col("only_day")).select(KEY),
        per_key.filter(~pl.col("only_day")).select(KEY),
    )


# ---------------------------------------------------------------- comparing


@dataclass
class Diff:
    compared: int
    missing: pl.DataFrame  # in the reference, not in Beam
    extra: pl.DataFrame  # in Beam, not in the reference
    differ: pl.DataFrame  # in both, totals differ

    @property
    def ok(self) -> bool:
        return self.missing.is_empty() and self.extra.is_empty() and self.differ.is_empty()

    def problems(self, name: str) -> list[str]:
        out = []
        for label, df in (("missing", self.missing), ("extra", self.extra)):
            if df.height:
                out.append(f"{name}: {df.height} key(s) {label} in Beam ({_key_text(df)})")
        if self.differ.height:
            out.append(f"{name}: {self.differ.height} key(s) differ ({_key_text(self.differ)})")
        return out


def diff(beam: pl.DataFrame, ref: pl.DataFrame, extra_allowed: bool = False) -> Diff:
    """Totals per key. `extra_allowed`: Beam may have keys the reference doesn't cover."""
    b = beam.select(*KEY, pl.col("n").alias("b_n"), pl.col("amount").alias("b_amount"))
    r = ref.select(*KEY, pl.col("n").alias("r_n"), pl.col("amount").alias("r_amount"))
    joined = b.join(r, on=KEY, how="full", coalesce=True, nulls_equal=True)
    both = joined.filter(pl.col("b_n").is_not_null() & pl.col("r_n").is_not_null())
    return Diff(
        compared=both.height,
        missing=joined.filter(pl.col("b_n").is_null()),
        extra=pl.DataFrame(schema=joined.schema)
        if extra_allowed
        else joined.filter(pl.col("r_n").is_null()),
        differ=both.filter(
            (pl.col("b_n") != pl.col("r_n")) | (pl.col("b_amount") != pl.col("r_amount"))
        ),
    )


@dataclass
class SparkSide:
    watermark_us: int | None
    rows_on_day: int  # spend_by_minute rows with window_start on the day
    open_keys: int  # Beam keys on the day whose window Spark's watermark hasn't closed
    mixed_keys: int  # keys holding another landing day's events: not compared
    diff: Diff | None  # None: the day wasn't streamed through Kafka


def spark_side(
    beam: pl.DataFrame,
    spend: pl.DataFrame,
    events: pl.DataFrame,
    watermark_us: int | None,
    day: date,
) -> SparkSide:
    """Beam's totals against Spark's closed windows on `day` with single-day keys."""
    if spend.is_empty():
        return SparkSide(watermark_us, 0, 0, 0, None)
    spark = spark_totals(spend)
    single, mixed = single_day_keys(events, day)
    day_start = (day - date(1970, 1, 1)).days * 86_400_000_000
    on_day = (pl.col("w") >= day_start) & (pl.col("w") < day_start + 86_400_000_000)
    closed = (
        pl.lit(False) if watermark_us is None else (pl.col("w") + MINUTE_US <= pl.lit(watermark_us))
    )
    spark_closed = spark.filter(on_day & closed).join(single, on=KEY, how="semi", nulls_equal=True)
    beam_day = beam.filter(on_day)
    beam_closed = beam_day.filter(closed).join(single, on=KEY, how="semi", nulls_equal=True)
    return SparkSide(
        watermark_us=watermark_us,
        rows_on_day=spark.filter(on_day).height,
        open_keys=beam_day.filter(~closed).height,
        mixed_keys=mixed.join(beam_day, on=KEY, how="semi", nulls_equal=True).height,
        diff=diff(beam_closed, spark_closed),
    )


@dataclass
class BeamCheck:
    day: date
    job: str
    beam: BeamTotals
    landing: Diff
    spark: SparkSide
    reference_events: int
    problems: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.problems

    def summary(self) -> list[str]:
        t = self.beam.totals
        on_time, late = int(t["on_time"].sum() or 0), int(t["late"].sum() or 0)
        lines = [
            f"{self.day}  job {self.job}: {t.height:,} keys, {on_time + late:,} events "
            f"({on_time:,} on time + {late:,} late, {self.beam.late_panes:,} late panes, "
            f"{self.beam.empty_panes:,} empty), "
            f"{self.beam.duplicate_panes} duplicate pane(s) removed",
            f"  landing (the rule, every key): {self.landing.compared:,} keys equal, "
            f"{self.reference_events:,} events",
        ]
        s = self.spark
        if s.diff is None:
            lines.append("  spend_by_minute: the day has no rows (not streamed through Kafka)")
        else:
            lines.append(
                f"  spend_by_minute (Spark): {s.diff.compared:,} closed windows equal; "
                f"{s.rows_on_day:,} rows on the day, {s.open_keys:,} keys still open in Spark "
                f"(watermark {s.watermark_us}), {s.mixed_keys:,} holding other landing days"
            )
        lines.append("  OK" if self.ok else "  FAILED: " + "; ".join(self.problems))
        return lines


def check(
    day: date,
    job: str,
    beam_rows: pl.DataFrame,
    landing: pl.DataFrame | None,
    spend: pl.DataFrame,
    events: pl.DataFrame,
    watermark_us: int | None,
) -> BeamCheck:
    beam = beam_totals(beam_rows)
    ref = reference(landing) if landing is not None else pl.DataFrame(schema=REFERENCE_SCHEMA)
    landing_diff = diff(beam.totals, ref)
    spark = spark_side(beam.totals, spend, events, watermark_us, day)
    problems: list[str] = []
    if landing is None:
        problems.append("no landing folder for the day")
    if beam_rows.is_empty():
        problems.append(f"no rows from job {job}")
    if beam.conflicting_panes:
        problems.append(f"{beam.conflicting_panes} pane(s) written twice with different values")
    problems += landing_diff.problems("landing")
    if spark.diff is not None:
        problems += spark.diff.problems("spend_by_minute")
    return BeamCheck(day, job, beam, landing_diff, spark, int(ref["n"].sum() or 0), problems)

"""Landing equals the warehouse, row for row (phase 5 D6; ADR 0033's idea on another cloud).

Pure logic on polars frames, so tests need no Google credentials and no network:

1. **Duplicates first.** Pub/Sub delivers at least once, so the raw table may hold a message
   twice. Two kinds of copy are one message, removed and reported (count and message ids), not
   failed: at-least-once delivery shows up as a number, not an error.
   - **The same `message_id`:** Pub/Sub delivered it to the subscription again.
   - **The same `replay_id` and `_event_seq` under another message id:** the client
     re-published after a transient error, and the first attempt had landed too. `sim stream`
     stamps each run's id on every message, and `_event_seq` is the row's place in its day, so
     the pair names one message of one replay.
2. **Then a multiset comparison** of the data columns: every landing row must appear in the
   warehouse as many times as in landing (landing itself has duplicate rows, ADR 0008), and no
   warehouse row may be left over. The same rows under another `replay_id` are a second replay
   of the day: extra rows, and the check fails. A row with no `replay_id` (published before it
   existed) is named by its message id alone.

3. **Snowflake only: the pipe's refused files.** Snowpipe skips a whole file it can't load
   (ON_ERROR = SKIP_FILE) and records it in COPY_HISTORY. A refused file fails exactly the days
   whose rows it held; one whose days can't be read fails every day checked (ADR 0052). Without
   this, a day could pass while the pipe was refusing that day's late copies.

Rows are compared on a canonical text key, one per row, built the same way on both sides:
decimals at scale 9 (BigQuery's NUMERIC scale; landing's decimal(18,2) widens exactly), instants
as epoch microseconds, dates as ISO text, nulls as `\\N`. A data column the landing day doesn't
have (`merchant_name` or `merchant_descriptor`, whichever the day lacks, ADR 0036) is null on
both sides: the warehouse table has both, and the missing one must be empty.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import polars as pl
from expense_sim.avro import PRODUCER_FIELDS, SCHEMA_PATH

NULL = "\\N"
REPLAY = "_replay_id"  # the message's replay_id attribute, as bigquery.read_day names it
SEP = "\x1f"
KEY = "_row_key"
SAMPLE = 5


def data_columns(schema_path: Path = SCHEMA_PATH) -> list[str]:
    """The contract's columns minus what `sim stream` adds: what landing and the table share."""
    added = {name for name, _ in PRODUCER_FIELDS}
    fields = json.loads(schema_path.read_text())["fields"]
    return [f["name"] for f in fields if f["name"] not in added]


def _canonical(name: str, dtype: pl.DataType) -> pl.Expr:
    col = pl.col(name)
    if isinstance(dtype, pl.Decimal):
        text = col.cast(pl.Decimal(38, 9)).cast(pl.String)
    elif isinstance(dtype, pl.Datetime):
        if dtype.time_zone not in (None, "UTC"):
            raise ValueError(f"{name}: timestamps must be UTC, got {dtype.time_zone}")
        text = col.dt.epoch("us").cast(pl.String)
    else:
        text = col.cast(pl.String)
    return text.fill_null(NULL)


def row_keys(df: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
    """`id` and the canonical key of each row; a column the frame lacks counts as null."""
    exprs = [
        _canonical(c, df.schema[c]) if c in df.columns else pl.lit(NULL, dtype=pl.String)
        for c in columns
    ]
    return df.select(pl.col("id"), pl.concat_str(exprs, separator=SEP).alias(KEY))


@dataclass
class DayCompare:
    day: date
    landing_rows: int
    warehouse_rows: int  # after duplicate message ids were removed
    duplicate_copies: int  # copies removed: rows sharing a message_id with an earlier row
    duplicate_ids: list[str] = field(default_factory=list)  # message ids, a sample
    missing: int = 0  # landing rows the warehouse lacks
    extra: int = 0  # warehouse rows landing lacks
    missing_ids: list[str] = field(default_factory=list)  # transaction ids, a sample
    extra_ids: list[str] = field(default_factory=list)
    failed_files: list[FailedFile] = field(default_factory=list)  # Snowpipe's, for this day

    @property
    def ok(self) -> bool:
        rows_match = self.landing_rows > 0 and self.missing == 0 and self.extra == 0
        return rows_match and not self.failed_files

    def summary(self, side: str) -> str:
        verdict = "ok" if self.ok else "FAIL"
        dups = f"; {self.duplicate_copies} duplicate deliveries removed" * bool(
            self.duplicate_copies
        )
        line = (
            f"{self.day} {side}: {verdict}  landing {self.landing_rows:,}  "
            f"{side} {self.warehouse_rows:,}{dups}"
        )
        if self.landing_rows == 0:
            line += "  (no landing rows: was the day replayed?)"
        if self.missing or self.extra:
            line += f"  missing {self.missing:,}, extra {self.extra:,}"
        if self.failed_files:
            line += f"  {len(self.failed_files)} file(s) refused by the pipe"
        return line


@dataclass(frozen=True)
class FailedFile:
    """A file Snowpipe refused (COPY_HISTORY status other than Loaded)."""

    name: str
    status: str
    error: str
    days: frozenset[date] | None  # the landing days its rows hold; None: unreadable


@dataclass(frozen=True)
class LoadEntry:
    """One COPY_HISTORY row: a load of one file, by the pipe or by a manual COPY."""

    name: str  # as COPY_HISTORY names it; compared by its last path segment
    by_pipe: bool
    status: str
    error: str


def unresolved(entries: list[LoadEntry]) -> list[LoadEntry]:
    """The pipe's refusals that nothing has loaded since. A file counts as refused when the pipe
    failed it and no entry, the pipe's or a manual COPY's, ever `Loaded` it: with
    ON_ERROR = SKIP_FILE a load is all of a file or none of it, so one Loaded entry means its rows
    are in. That is how a recovery (runbooks/gcp.md, `sf gcp-reload`) clears the check. A manual
    COPY that fails on its own is not the pipe's refusal and fails nothing. One entry per file is
    returned, the pipe's latest refusal."""
    loaded = {_base(e.name) for e in entries if e.status == "Loaded"}
    out: dict[str, LoadEntry] = {}
    for e in entries:
        if e.by_pipe and e.status != "Loaded" and _base(e.name) not in loaded:
            out[_base(e.name)] = e
    return list(out.values())


def _base(name: str) -> str:
    return name.rsplit("/", 1)[-1]


def only_days(files: list[FailedFile], days: set[date]) -> bool:
    """Every file was read, and holds exactly `days`: what a probe on its own day must show."""
    return bool(files) and all(f.days is not None and set(f.days) == days for f in files)


def files_failing(files: list[FailedFile], day: date) -> list[FailedFile]:
    """The refused files that fail `day`: those holding its rows, and those that can't be read
    (they might hold anything)."""
    return [f for f in files if f.days is None or day in f.days]


def dedupe_messages(warehouse: pl.DataFrame) -> tuple[pl.DataFrame, int, list[str]]:
    """Keep the first row of each message; return it, the copies removed and a sample of the
    copies' message ids. A message is its replay_id and _event_seq, or its message_id when it
    has no replay_id (see the module's docstring)."""
    if REPLAY in warehouse.columns:
        by_replay = pl.concat_str(
            pl.lit("replay "), pl.col(REPLAY), pl.lit(" seq "), pl.col("_event_seq").cast(pl.String)
        )
        name = pl.coalesce(by_replay, pl.lit("message ") + pl.col("message_id"))
    else:
        name = pl.col("message_id")
    named = warehouse.with_columns(name.alias("_message"))
    copies = named.filter(~pl.col("_message").is_first_distinct())  # the rows removed
    kept = named.unique(subset="_message", keep="first", maintain_order=True).drop("_message")
    removed = warehouse.height - kept.height
    sample = copies["message_id"].unique(maintain_order=True).head(SAMPLE).to_list()
    return kept, removed, sample


def compare_day(
    day: date, landing: pl.DataFrame | None, warehouse: pl.DataFrame, columns: list[str]
) -> DayCompare:
    """`landing`: the day's landing rows (None: no landing folder). `warehouse`: the table's
    rows with `_landing_date = day`, Pub/Sub's `message_id` included."""
    kept, removed, dup_ids = dedupe_messages(warehouse)
    result = DayCompare(
        day,
        landing_rows=0 if landing is None else landing.height,
        warehouse_rows=kept.height,
        duplicate_copies=removed,
        duplicate_ids=dup_ids,
    )
    left = _counts(landing, columns) if landing is not None else _empty_counts()
    right = _counts(kept, columns)
    joined = left.join(right, on=KEY, how="full", coalesce=True, suffix="_wh").with_columns(
        pl.col("n").fill_null(0),
        pl.col("n_wh").fill_null(0),
        pl.coalesce("id", "id_wh").alias("id"),
    )
    short = joined.filter(pl.col("n") > pl.col("n_wh"))
    over = joined.filter(pl.col("n_wh") > pl.col("n"))
    result.missing = int((short["n"] - short["n_wh"]).sum())
    result.extra = int((over["n_wh"] - over["n"]).sum())
    result.missing_ids = short["id"].head(SAMPLE).to_list()
    result.extra_ids = over["id"].head(SAMPLE).to_list()
    return result


def _counts(df: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
    return (
        row_keys(df, columns)
        .group_by(KEY, maintain_order=True)
        .agg(pl.len().cast(pl.Int64).alias("n"), pl.col("id").first())
    )


def _empty_counts() -> pl.DataFrame:
    return pl.DataFrame(schema={KEY: pl.String, "n": pl.Int64, "id": pl.String})

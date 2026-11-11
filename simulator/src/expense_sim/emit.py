"""Write daily batches as partitioned parquet, with metadata columns.

A batch is one table's rows for one simulated day. Each batch is written under
`<root>/<platform>/<table>/dt=YYYY-MM-DD/part-NNNNN.parquet`, split at `max_rows_per_file`.
The clean batch goes to the truth root; the landing root gets what `corrupt.Corruptor` makes of
it (the same rows when `corruption.enabled` is false).
"""

from __future__ import annotations

import re
import shutil
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from expense_sim.config import Spec, Table
from expense_sim.corrupt import Corruptor
from expense_sim.rng import RunRng
from expense_sim.timeutil import MICROS_PER_DAY, UTC_US, epoch_days, timestamps_from_micros

_DECIMAL_RE = re.compile(r"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$")
_SIMPLE = {
    "uuid": pl.String,
    "string": pl.String,
    "integer": pl.Int64,
    "boolean": pl.Boolean,
    "date": pl.Date,
    "timestamp_utc": UTC_US,
}
_EXTRACT_JITTER_MAX_SECONDS = 1800


def polars_dtype(data_type: str) -> pl.DataType:
    if data_type in _SIMPLE:
        return _SIMPLE[data_type]
    m = _DECIMAL_RE.match(data_type)
    if m:
        return pl.Decimal(int(m.group(1)), int(m.group(2)))
    raise ValueError(f"unknown data_type {data_type!r}")


def table_schema(table: Table) -> dict[str, pl.DataType]:
    return {c.name: polars_dtype(c.data_type) for c in table.columns}


def conform(df: pl.DataFrame, table: Table) -> pl.DataFrame:
    """Return `df` with the spec's columns in spec order. Never casts.

    The frame must already have exactly the spec's columns with exactly the spec's types;
    a missing or extra column raises ValueError and a wrong type raises TypeError. Casting here
    would hide generator bugs and break the money rule (cents as int64, decimal(18,2) on
    output): polars happily turns a float 2.675 into 2.68 and 1.005 into 1.00. Generators build
    money with `money.cents_to_decimal`.
    """
    schema = table_schema(table)
    missing = [c for c in schema if c not in df.columns]
    extra = [c for c in df.columns if c not in schema]
    if missing or extra:
        raise ValueError(f"{table.name}: missing columns {missing}, unexpected columns {extra}")
    df = df.select(list(schema))
    wrong = {c: f"{df.schema[c]} (spec: {t})" for c, t in schema.items() if df.schema[c] != t}
    if wrong:
        raise TypeError(f"{table.name}: column types differ from the spec: {wrong}")
    return df


def empty_frame(table: Table) -> pl.DataFrame:
    return pl.DataFrame(schema=table_schema(table))


class Emitter:
    def __init__(
        self,
        spec: Spec,
        platform: str,
        landing_root: Path,
        truth_root: Path,
        rng: RunRng,
        held: dict[str, pl.DataFrame] | None = None,
    ) -> None:
        self.spec = spec
        self.platform = platform
        self.landing_root = landing_root
        self.truth_root = truth_root
        self.rng = rng
        self.held = held if held is not None else {}  # World.held_rows
        self.corruptor = Corruptor(spec, rng)
        self.max_rows = spec.output.max_rows_per_file
        self.files_written: dict[str, int] = {}

    def reset(self) -> None:
        """Remove previous output for this platform so a rerun never mixes with old files."""
        for root in (self.landing_root, self.truth_root):
            shutil.rmtree(root / self.platform, ignore_errors=True)

    def _clear_partition(self, table_name: str, day: date) -> None:
        """A batch replaces its `dt=` partition, so rerunning a day leaves no stale parts."""
        for root in (self.landing_root, self.truth_root):
            shutil.rmtree(root / self.platform / table_name / f"dt={day.isoformat()}", True)

    def emit(self, table_name: str, day: date, df: pl.DataFrame) -> int:
        """Write one batch. `df` has the table's columns plus `_op`. Returns truth rows written.

        Truth gets the clean batch. Landing gets the corrupted one, which can hold rows released
        from earlier days even when today's batch is empty, so there is no early return.
        """
        self._clear_partition(table_name, day)
        if df.height:
            self._write(self.truth_root, table_name, day, self._with_meta(df, table_name, day))
        landing = df
        if self.spec.corruption.enabled:
            landing = self.corruptor.landing_batch(table_name, day, df, self.held)
        if landing.height:
            batch = self._with_meta(landing, table_name, day)
            n_files = self._write(self.landing_root, table_name, day, batch)
            self.files_written[table_name] = n_files + self.files_written.get(table_name, 0)
        return df.height

    def _with_meta(self, df: pl.DataFrame, table_name: str, day: date) -> pl.DataFrame:
        meta = [c.name for c in self.spec.output.metadata_columns]  # _op, _extracted_at, _batch_id
        data_cols = [c for c in df.columns if c not in meta]
        return df.with_columns(
            pl.lit(self._extracted_at(table_name, day)).alias("_extracted_at"),
            pl.lit(f"{self.platform}-{table_name}-{day:%Y%m%d}").alias("_batch_id"),
        ).select(data_cols + meta)

    def _extracted_at(self, table_name: str, day: date):
        rng = self.rng.for_key("extracted_at", table_name, day.toordinal())
        jitter = int(rng.integers(0, _EXTRACT_JITTER_MAX_SECONDS)) * 1_000_000
        micros = (epoch_days(day + timedelta(days=1))) * MICROS_PER_DAY + jitter
        return timestamps_from_micros([micros])[0]

    def _write(self, root: Path, table_name: str, day: date, batch: pl.DataFrame) -> int:
        directory = root / self.platform / table_name / f"dt={day.isoformat()}"
        directory.mkdir(parents=True, exist_ok=True)
        n_files = 0
        for part, offset in enumerate(range(0, batch.height, self.max_rows)):
            path = directory / f"part-{part:05d}.parquet"
            batch.slice(offset, self.max_rows).write_parquet(path, compression="snappy")
            n_files += 1
        return n_files

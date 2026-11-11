"""Damage the landing batch (ADR 0008). Truth is never touched.

`Corruptor.landing_batch` turns one table's clean batch for day d into what lands that day.
Order (ADR 0008, decision 2): value damage -> late holds -> duplicates -> assemble (released
rows, today's rows, same-day copies) -> column rename by arrival day.

Every draw comes from `rng.for_key("corrupt", kind, table, day)` and takes one uniform per row
(or a fixed number per row), so the number of draws never depends on earlier choices and truth
can't move.
"""

from __future__ import annotations

import re
import unicodedata
from datetime import date

import numpy as np
import polars as pl

from expense_sim.config import ColumnTarget, DescriptorNoise, Spec
from expense_sim.rng import RunRng
from expense_sim.timeutil import dates_from_epoch_days, epoch_days

_ALNUM = np.frombuffer(b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ", dtype=np.uint8)
_NOT_DESCRIPTOR = re.compile(r"[^A-Z0-9 ]")
_SPACES = re.compile(r" +")
HELD_EXTRA = {"event_day": pl.Date, "release_date": pl.Date}


def empty_held(schema: dict[str, pl.DataType]) -> pl.DataFrame:
    """A held-rows frame for a batch with this schema (data columns, `_op`)."""
    return pl.DataFrame(schema={**schema, **HELD_EXTRA})


def _variant_expr(name: str, col: pl.Expr) -> pl.Expr:
    if name == "upper":
        return col.str.to_uppercase()
    if name == "lower":
        return col.str.to_lowercase()
    if name == "leading_space":
        return pl.lit(" ") + col
    if name == "trailing_space":
        return col + " "
    if name == "double_space":  # a value with no space falls back to trailing_space
        return (
            pl.when(col.str.contains(" ", literal=True))
            .then(col.str.replace(" ", "  ", literal=True))
            .otherwise(col + " ")
        )
    raise ValueError(f"unknown whitespace_and_case variant {name!r}")


def null_out(df: pl.DataFrame, column: str, hit: np.ndarray) -> pl.DataFrame:
    return df.with_columns(
        pl.when(pl.Series(hit))
        .then(pl.lit(None, dtype=df.schema[column]))
        .otherwise(pl.col(column))
        .alias(column)
    )


def apply_variants(
    df: pl.DataFrame, column: str, hit: np.ndarray, variant_u: np.ndarray, variants: list[str]
) -> pl.DataFrame:
    """One variant per hit row, uniform over `variants` (`variant_u` in [0, 1))."""
    choice = np.minimum((variant_u * len(variants)).astype(np.int64), len(variants) - 1)
    expr = pl.col(column)
    for k, name in enumerate(variants):
        expr = (
            pl.when(pl.Series(hit & (choice == k))).then(_variant_expr(name, pl.col(column)))
        ).otherwise(expr)
    return df.with_columns(expr.alias(column))


def descriptor_name(name: str) -> str:
    """A merchant name as a statement descriptor shows it: upper-case ASCII letters, digits and
    single spaces. Accents are folded (`Café` -> `CAFE`), other characters and punctuation are
    dropped (`Barnes & Noble` -> `BARNES NOBLE`)."""
    ascii_name = unicodedata.normalize("NFKD", name.upper()).encode("ascii", "ignore").decode()
    return _SPACES.sub(" ", _NOT_DESCRIPTOR.sub("", ascii_name)).strip()


def descriptor_rate(target: DescriptorNoise, event_day: date) -> float:
    if target.rate_from is not None and event_day >= target.rate_from.date:
        return target.rate_from.rate
    return target.rate


def apply_descriptors(
    df: pl.DataFrame,
    target: DescriptorNoise,
    hit: np.ndarray,
    prefix_u: np.ndarray,
    reference_u: np.ndarray,
    reference_chars: np.ndarray,
) -> pl.DataFrame:
    """Raw statement descriptors on the hit rows: the name cleaned by `descriptor_name`, a
    prefix and maybe `*REF`, with the *name* cut so the whole fits `max_length`.

    `reference_chars` is (rows, `target.reference_length`) indices into [0-9A-Z]. The cleaning
    runs once per distinct name (names come from the merchant pool), not per row."""
    col = target.column
    prefixes = np.array(list(target.prefixes), dtype=object)
    weights = np.array(list(target.prefixes.values()), dtype=np.float64)
    cum = np.cumsum(weights / weights.sum())
    idx = np.minimum(np.searchsorted(cum, prefix_u, side="right"), len(prefixes) - 1)
    prefix = prefixes[idx].astype(str)
    with_ref = reference_u < target.reference_share
    codes = _ALNUM[reference_chars].copy().view(f"S{target.reference_length}")
    ref = np.where(with_ref, np.char.add("*", codes.reshape(-1).astype(str)), "")
    names = df[col].drop_nulls().unique().to_list()
    cleaned = pl.col(col).replace_strict(
        {name: descriptor_name(name) for name in names}, default=None, return_dtype=pl.String
    )
    work = df.select(
        cleaned.alias("n"),
        pl.Series("p", prefix, dtype=pl.String),
        pl.Series("r", ref, dtype=pl.String),
    ).with_columns(
        (target.max_length - pl.col("p").str.len_chars() - pl.col("r").str.len_chars()).alias(
            "room"
        )
    )
    new = work.select(
        pl.concat_str(
            [
                pl.col("p"),
                pl.col("n").str.slice(0, pl.col("room")).str.strip_chars_end(" "),
                pl.col("r"),
            ]
        )
    ).to_series()
    mask = pl.Series(hit) & df[col].is_not_null()
    return df.with_columns(pl.when(mask).then(new).otherwise(pl.col(col)).alias(col))


class Corruptor:
    def __init__(self, spec: Spec, rng: RunRng) -> None:
        self.cfg = spec.corruption
        self.rng = rng

    def _rng(self, kind: str, table: str, day: date) -> np.random.Generator:
        return self.rng.for_key("corrupt", kind, table, day.toordinal())

    def _targets(self, targets: list, table: str) -> list:
        return [t for t in targets if t.table == table]

    # -- value damage ------------------------------------------------------------------------

    def _damage_values(self, table: str, day: date, df: pl.DataFrame) -> pl.DataFrame:
        cfg, n = self.cfg, df.height
        nulls: list[ColumnTarget] = self._targets(cfg.null_injection, table)
        if nulls:
            u = self._rng("null_injection", table, day).random((n, len(nulls)))
            for i, t in enumerate(nulls):
                df = null_out(df, t.column, u[:, i] < t.rate)
        noisy: list[ColumnTarget] = self._targets(cfg.whitespace_and_case_noise, table)
        if noisy:
            u = self._rng("whitespace_and_case_noise", table, day).random((n, 2 * len(noisy)))
            for i, t in enumerate(noisy):
                df = apply_variants(
                    df,
                    t.column,
                    u[:, 2 * i] < t.rate,
                    u[:, 2 * i + 1],
                    cfg.whitespace_and_case_variants,
                )
        descriptors: list[DescriptorNoise] = self._targets(cfg.descriptor_noise, table)
        if descriptors:
            rng = self._rng("descriptor_noise", table, day)
            for t in descriptors:
                u = rng.random((n, 3))
                chars = rng.integers(0, len(_ALNUM), size=(n, t.reference_length))
                df = apply_descriptors(
                    df, t, u[:, 0] < descriptor_rate(t, day), u[:, 1], u[:, 2], chars
                )
        return df

    # -- the batch ---------------------------------------------------------------------------

    def landing_batch(
        self, table: str, day: date, df: pl.DataFrame, held: dict[str, pl.DataFrame]
    ) -> pl.DataFrame:
        """What lands on `day` for `table`. `df` is the clean batch (data columns + `_op`).
        Updates `held[table]`: releases due rows and queues new ones."""
        cfg, n = self.cfg, df.height
        cols = df.columns
        df = self._damage_values(table, day, df)

        late = cfg.late_arrival
        lo, hi = (int(late.delay_days.min), int(late.delay_days.max)) if late else (1, 1)
        rng = self._rng("late_arrival", table, day)
        is_late = rng.random(n) < (late.rate if late else 0.0)
        late_delay = rng.integers(lo, hi + 1, n)

        rng = self._rng("duplicate", table, day)
        u = rng.random((n, 2))
        dup_delay = rng.integers(lo, hi + 1, n)
        dup = ~is_late & (u[:, 0] < cfg.duplicate_row_rate)
        # Without late_arrival there is no delay distribution, so copies stay in the batch.
        cross = dup & (u[:, 1] < cfg.duplicate_cross_batch_share) & (late is not None)
        same_day = dup & ~cross

        queue = held.get(table)
        if queue is None:
            queue = empty_held(dict(df.schema))
        due = pl.col("release_date") <= day
        released = queue.filter(due).sort("event_day", maintain_order=True).select(cols)

        def hold(mask: np.ndarray, delay: np.ndarray) -> pl.DataFrame:
            rows = df.filter(pl.Series(mask))
            release = dates_from_epoch_days(epoch_days(day) + delay[mask]).alias("release_date")
            return rows.with_columns(pl.lit(day).alias("event_day"), release)

        held[table] = pl.concat(
            [queue.filter(~due), hold(is_late, late_delay), hold(cross, dup_delay)]
        )

        landing = pl.concat(
            [released, df.filter(pl.Series(~is_late)), df.filter(pl.Series(same_day))]
        )
        for drift in cfg.schema_drift:
            if drift.table == table and day >= drift.effective_date:
                landing = landing.rename({drift.from_: drift.to})
        return landing

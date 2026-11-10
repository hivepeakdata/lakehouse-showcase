"""UTC date/time helpers shared by generators and the emitter."""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import polars as pl

_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()
MICROS_PER_DAY = 86_400_000_000
UTC_US = pl.Datetime("us", "UTC")


def epoch_days(d: date) -> int:
    return d.toordinal() - _EPOCH_ORDINAL


def daterange(start: date, end: date):
    """Inclusive range of dates."""
    for i in range((end - start).days + 1):
        yield start + timedelta(days=i)


def timestamps_from_micros(micros: np.ndarray) -> pl.Series:
    """int64 microseconds since the Unix epoch -> UTC timestamp Series."""
    return (
        pl.Series(np.asarray(micros, dtype=np.int64))
        .cast(pl.Datetime("us"))
        .dt.replace_time_zone("UTC")
    )


def random_timestamps_on(rng: np.random.Generator, day: date, n: int) -> pl.Series:
    """`n` timestamps uniformly distributed over `day` (UTC), sorted ascending."""
    micros = epoch_days(day) * MICROS_PER_DAY + np.sort(rng.integers(0, MICROS_PER_DAY, n))
    return timestamps_from_micros(micros)


def dates_from_epoch_days(days: np.ndarray) -> pl.Series:
    return pl.Series(np.asarray(days, dtype=np.int32)).cast(pl.Date)

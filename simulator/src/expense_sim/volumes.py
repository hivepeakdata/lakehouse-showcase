"""How many rows to create on a given day, derived from a table's spec volume."""

from __future__ import annotations

import math
from datetime import date

from expense_sim.config import Table, Volume

_DAYS_PER_MONTH = 30.4375


def target_rows(table: Table, scale: float) -> int:
    """Rows of a `base_rows` table at this scale; the spec's `scaled: false` opts out of scaling."""
    if table.volume.base_rows is None:
        raise ValueError(f"{table.name} has no base_rows volume")
    return round(table.volume.base_rows * (scale if table.scaled else 1.0))


def daily_mean(table: Table, start: date, day: date, scale: float) -> float:
    """Expected rows created on `day` for a `base_rows` volume with `growth`.

    With growth rate g per month, k = ln(1+g)/month and mean(t) = a * exp(k*t) for day index t.
    `a` is solved so the sum over t = 0..T (start .. reference_date) equals base_rows * scale.
    """
    volume: Volume = table.volume
    if volume.base_rows is None or volume.growth is None:
        raise ValueError("daily_mean needs a base_rows volume with growth")
    target = volume.base_rows * (scale if table.scaled else 1.0)
    k = math.log1p(volume.growth.monthly_rate) / _DAYS_PER_MONTH
    horizon = (volume.growth.reference_date - start).days
    a = target * math.expm1(k) / math.expm1(k * (horizon + 1))
    return a * math.exp(k * (day - start).days)

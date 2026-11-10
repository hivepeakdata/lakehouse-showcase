"""One module per table. Each exposes `create(world, day, rng) -> DataFrame` of that day's inserts.

Tables with no entry here are not built yet (see the build slices in docs/simulator-design.md).
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date

import numpy as np
import polars as pl

from expense_sim.generators import accounts, business_entities, merchants
from expense_sim.world import World

Generator = Callable[[World, date, np.random.Generator], pl.DataFrame]

GENERATORS: dict[str, Generator] = {
    "merchants": merchants.create,
    "business_entities": business_entities.create,
    "accounts": accounts.create,
}

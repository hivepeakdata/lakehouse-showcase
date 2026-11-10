"""One module per table.

Generator interface (both optional per table; tables with neither aren't built yet, see the build
slices in docs/simulator-design.md):

- `create(world, day, rng) -> DataFrame`: that day's new rows, with the table's spec columns.
- `advance(world, day, rng) -> DataFrame`: rows of existing entities that changed that day, as full
  updated rows (lifecycle events). Reads current state via `world.table_frame(table)`. The loop
  conforms the result to the spec schema, so column order and types can't drift from `create`'s.

`simulate.py` calls `advance` before `create` for each table, with separate random keys
`(table, "advance", day)` and `(table, day)`, so adding an `advance` never shifts what `create`
draws. Rows from `create` are emitted with `_op = insert`, rows from `advance` with `_op = update`.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date

import numpy as np
import polars as pl

from expense_sim.generators import accounts, business_entities, merchants
from expense_sim.world import World

Generator = Callable[[World, date, np.random.Generator], pl.DataFrame]

CREATORS: dict[str, Generator] = {
    "merchants": merchants.create,
    "business_entities": business_entities.create,
    "accounts": accounts.create,
}

ADVANCERS: dict[str, Generator] = {}

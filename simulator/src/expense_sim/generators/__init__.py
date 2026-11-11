"""One module per table.

Generator interface (both optional per table; tables with neither aren't built yet, see the build
slices in docs/simulator-design.md):

- `create(world, day, rng) -> DataFrame`: that day's new rows, with the table's spec columns.
- `advance(world, day, rng) -> DataFrame`: rows of existing entities that changed that day, as full
  updated rows (lifecycle events). Reads current state via `world.table_frame(table)`. The loop
  conforms the result to the spec schema, so column order and types can't drift from `create`'s.

- `derive(world, day, changes) -> DataFrame` (ADR 0003): after every table has run its `advance`
  and `create` for the day, full rows of this table whose *derived* columns changed. `changes`
  maps each table to `TableChanges` (today's inserted and updated rows), so a deriver looks only at
  what moved today. No `rng`: a deriver is a fixed function of state. It returns only real
  changes, sorted by primary key, with `updated_at` set to the triggering event's time.

`simulate.py` calls `advance` before `create` for each table, with separate random keys
`(table, "advance", day)` and `(table, day)`, so adding an `advance` never shifts what `create`
draws. Rows from `create` are emitted with `_op = insert`, rows from `advance` with `_op = update`;
a derived row replaces any version of the same key already in the day's batch (keeping its `_op`),
otherwise it is an update. Emission happens after the derive phase.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date

import numpy as np
import polars as pl

from expense_sim.generators import (
    account_user_memberships,
    accounts,
    budgets,
    business_entities,
    cards,
    merchants,
    transactions,
    users,
)
from expense_sim.world import TableChanges, World

Generator = Callable[[World, date, np.random.Generator], pl.DataFrame]

CREATORS: dict[str, Generator] = {
    "merchants": merchants.create,
    "business_entities": business_entities.create,
    "accounts": accounts.create,
    "users": users.create,
    "account_user_memberships": account_user_memberships.create,
    "budgets": budgets.create,
    "cards": cards.create,
    "transactions": transactions.create,
}

ADVANCERS: dict[str, Generator] = {
    "accounts": accounts.advance,
    "account_user_memberships": account_user_memberships.advance,
    "budgets": budgets.advance,
    "cards": cards.advance,
    "transactions": transactions.advance,
}

Deriver = Callable[[World, date, dict[str, TableChanges]], pl.DataFrame]

DERIVERS: dict[str, Deriver] = {"users": users.derive, "cards": cards.derive}

# Rows the world forgets once they are emitted: terminal and never read again (ADR 0005, rule 6).
EVICTIONS: dict[str, pl.Expr] = {"transactions": pl.col("status") != "pending"}

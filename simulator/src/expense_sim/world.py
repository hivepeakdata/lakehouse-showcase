"""In-memory simulation state.

Every emitted row (insert or update) is recorded per table as a list of daily chunks, so the
daily loop never re-copies a growing frame. `table_frame` concatenates the chunks and keeps the
latest version of each primary key: that is the current state `advance` functions read.
Besides the tables, the world carries small cross-day state: a counter for unique tax ids and
the queue of accounts that will be opened later for entities that get a second account.
Save/load for the `day` command arrives in slice 5.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

import polars as pl

from expense_sim.config import Platform, Spec
from expense_sim.emit import table_schema
from expense_sim.pools import NamePools, build_name_pools
from expense_sim.rng import RunRng
from expense_sim.volumes import target_rows

PENDING_SCHEMA = {
    "business_entity_id": pl.String,
    "base_name": pl.String,
    "ordinal": pl.Int64,  # 1 = second account, 2 = third, ...
    "due_date": pl.Date,
}


@dataclass
class World:
    spec: Spec
    platform_name: str
    platform: Platform
    start_date: date
    as_of: date
    scale: float
    rng: RunRng
    pools: NamePools

    next_entity_index: int = 0
    pending_accounts: pl.DataFrame = field(
        default_factory=lambda: pl.DataFrame(schema=PENDING_SCHEMA)
    )
    # Rows emitted on the current simulated day (inserts only), by table, for dependent creators.
    emitted: dict[str, pl.DataFrame] = field(default_factory=dict)
    # Every row ever emitted, as daily chunks, by table (inserts and updates, oldest first).
    _chunks: dict[str, list[pl.DataFrame]] = field(default_factory=dict)

    def record(self, table: str, df: pl.DataFrame) -> None:
        """Remember rows (new or updated) so they show up in `table_frame`."""
        if df.height:
            self._chunks.setdefault(table, []).append(df.select(self._columns(table)))

    def table_frame(self, table: str) -> pl.DataFrame:
        """Current state of a table: the latest recorded version of each primary key."""
        spec_table = self.platform.table(table)
        chunks = self._chunks.get(table)
        if not chunks:
            return pl.DataFrame(schema=table_schema(spec_table))
        return pl.concat(chunks).unique(
            subset=[spec_table.primary_key], keep="last", maintain_order=True
        )

    def _columns(self, table: str) -> list[str]:
        return [c.name for c in self.platform.table(table).columns]

    @classmethod
    def create(
        cls,
        spec: Spec,
        platform_name: str,
        start_date: date,
        as_of: date,
        scale: float,
        seed: int,
    ) -> World:
        platform = spec.platforms[platform_name]
        n_merchants = target_rows(platform.table("merchants"), scale)
        return cls(
            spec=spec,
            platform_name=platform_name,
            platform=platform,
            start_date=start_date,
            as_of=as_of,
            scale=scale,
            rng=RunRng(seed),
            pools=build_name_pools(seed, n_merchants),
        )

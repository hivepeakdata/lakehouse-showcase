"""In-memory simulation state.

Slice 1 only needs a little: the merchant catalogue, a counter for unique tax ids, and the
queue of accounts that will be opened later for entities that get a second account. Later
slices add the entity tables as lists of daily chunks (concatenated on demand) so the daily
loop never re-copies a growing frame. Save/load for the `day` command arrives in slice 5.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

import polars as pl

from expense_sim.config import Platform, Spec
from expense_sim.pools import NamePools, build_name_pools
from expense_sim.rng import RunRng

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

    merchants: pl.DataFrame | None = None
    next_entity_index: int = 0
    pending_accounts: pl.DataFrame = field(
        default_factory=lambda: pl.DataFrame(schema=PENDING_SCHEMA)
    )
    # Frames emitted so far on the current simulated day, by table, for dependent generators.
    emitted: dict[str, pl.DataFrame] = field(default_factory=dict)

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
        n_merchants = platform.table("merchants").volume.base_rows or 0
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

"""The daily loop: per simulated day and table, advance existing rows, create new ones, emit."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import polars as pl

from expense_sim.config import Spec
from expense_sim.emit import Emitter, conform
from expense_sim.generators import ADVANCERS, CREATORS
from expense_sim.timeutil import daterange
from expense_sim.world import World


@dataclass
class RunSummary:
    rows: dict[str, int] = field(default_factory=dict)
    files: dict[str, int] = field(default_factory=dict)
    skipped_tables: list[str] = field(default_factory=list)


def run_backfill(
    spec: Spec,
    platform: str,
    start: date,
    as_of: date,
    scale: float,
    seed: int,
    landing_root: Path,
    truth_root: Path,
) -> RunSummary:
    if as_of < start:
        raise ValueError(f"as_of {as_of} is before start {start}")
    world = World.create(spec, platform, start, as_of, scale, seed)
    emitter = Emitter(spec, platform, landing_root, truth_root, world.rng)
    emitter.reset()

    order = world.platform.generation_order
    built = [t for t in order if t in CREATORS or t in ADVANCERS]
    summary = RunSummary(
        rows={t: 0 for t in built},
        skipped_tables=[t for t in order if t not in built],
    )
    for day in daterange(start, as_of):
        world.emitted = {}
        for table in built:
            spec_table = world.platform.table(table)
            batches = []
            advance = ADVANCERS.get(table)
            if advance is not None:
                updated = conform(
                    advance(world, day, world.rng.for_key(table, "advance", day.toordinal())),
                    spec_table,
                )
                world.update(table, updated)
                batches.append(updated.with_columns(_op=pl.lit("update")))
            create = CREATORS.get(table)
            if create is not None:
                created = create(world, day, world.rng.for_key(table, day.toordinal()))
                world.insert(table, created)
                world.emitted[table] = created
                batches.append(created.with_columns(_op=pl.lit("insert")))
            summary.rows[table] += emitter.emit(table, day, pl.concat(batches))
    summary.files = dict(emitter.files_written)
    return summary

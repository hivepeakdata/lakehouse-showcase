"""The daily loop: for each simulated day, run each table's generator and emit the batch."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import polars as pl

from expense_sim.config import Spec
from expense_sim.emit import Emitter
from expense_sim.generators import GENERATORS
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
    summary = RunSummary(
        rows={t: 0 for t in order if t in GENERATORS},
        skipped_tables=[t for t in order if t not in GENERATORS],
    )
    for day in daterange(start, as_of):
        world.emitted = {}
        for table in order:
            generator = GENERATORS.get(table)
            if generator is None:
                continue
            df = generator(world, day, world.rng.for_key(table, day.toordinal()))
            world.emitted[table] = df
            summary.rows[table] += emitter.emit(table, day, df.with_columns(_op=pl.lit("insert")))
    summary.files = dict(emitter.files_written)
    return summary

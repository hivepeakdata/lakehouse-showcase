"""The daily loop (ADR 0003). Each simulated day has three phases:

1. per table in generation order: `advance` existing rows, then `create` new ones;
2. per table in generation order: `derive` columns that follow from other tables' final state;
3. emit every table's batch.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import polars as pl

from expense_sim import state
from expense_sim.config import Spec
from expense_sim.emit import Emitter, conform, empty_frame
from expense_sim.generators import ADVANCERS, CREATORS, DERIVERS, EVICTIONS
from expense_sim.timeutil import daterange
from expense_sim.world import HOMES_SCHEMA, TableChanges, World


@dataclass
class RunSummary:
    rows: dict[str, int] = field(default_factory=dict)
    files: dict[str, int] = field(default_factory=dict)
    skipped_tables: list[str] = field(default_factory=list)


def merge_derived(changes: TableChanges, derived: pl.DataFrame, pk: str) -> TableChanges:
    """Fold derived rows into the day's batch: one row per key (ADR 0003, rule 3).

    A key already inserted today keeps `insert` and a key already updated today stays an update,
    each with the derived version in place; any other key becomes a new update.
    """
    if derived.height == 0:
        return changes
    inserted = changes.inserted.update(
        derived.filter(pl.col(pk).is_in(changes.inserted[pk].implode())),
        on=pk,
        how="left",
        include_nulls=True,
    )
    known = derived.filter(pl.col(pk).is_in(changes.updated[pk].implode()))
    new = derived.filter(
        ~pl.col(pk).is_in(changes.inserted[pk].implode())
        & ~pl.col(pk).is_in(changes.updated[pk].implode())
    )
    updated = changes.updated.update(known, on=pk, how="left", include_nulls=True)
    return TableChanges(inserted, pl.concat([updated, new]))


def built_tables(world: World, stop_after: str | None = None) -> list[str]:
    order = world.platform.generation_order
    if stop_after is not None:
        if stop_after not in order:
            raise ValueError(f"stop_after {stop_after!r} is not a table of {world.platform_name}")
        order = order[: order.index(stop_after) + 1]
    return [t for t in order if t in CREATORS or t in ADVANCERS or t in DERIVERS]


def _new_summary(world: World, built: list[str]) -> RunSummary:
    return RunSummary(
        rows={t: 0 for t in built},
        skipped_tables=[t for t in world.platform.generation_order if t not in built],
    )


def simulate_day(world: World, day: date, emitter: Emitter, built: list[str]) -> dict[str, int]:
    """Run one simulated day and emit its batches. Returns rows emitted per table."""
    world.emitted = {}
    world.new_user_homes = pl.DataFrame(schema=HOMES_SCHEMA)
    world.card_reissues = pl.DataFrame()
    changes: dict[str, TableChanges] = {}
    rows: dict[str, int] = {}

    # Phase 1: lifecycle and creation. Applied to the world at once so later tables see it.
    for table in built:
        spec_table = world.platform.table(table)
        updated = created = empty_frame(spec_table)
        advance = ADVANCERS.get(table)
        if advance is not None:
            updated = conform(
                advance(world, day, world.rng.for_key(table, "advance", day.toordinal())),
                spec_table,
            )
            world.update(table, updated)
        create = CREATORS.get(table)
        if create is not None:
            created = create(world, day, world.rng.for_key(table, day.toordinal()))
            world.insert(table, created)
            world.emitted[table] = created
        changes[table] = TableChanges(inserted=created, updated=updated)

    # Phase 2: derived columns, from the day's final state of the tables they depend on.
    for table in built:
        derive = DERIVERS.get(table)
        if derive is None:
            continue
        spec_table = world.platform.table(table)
        derived = conform(derive(world, day, changes), spec_table)
        world.update(table, derived)
        changes[table] = merge_derived(changes[table], derived, spec_table.primary_key)

    # Phase 3: emit.
    for table in built:
        c = changes[table]
        batch = pl.concat(
            [
                c.updated.with_columns(_op=pl.lit("update")),
                c.inserted.with_columns(_op=pl.lit("insert")),
            ]
        )
        rows[table] = emitter.emit(table, day, batch)
        if table in EVICTIONS:
            world.evict(table, EVICTIONS[table])
    return rows


def run_backfill(
    spec: Spec,
    platform: str,
    start: date,
    as_of: date,
    scale: float,
    seed: int,
    landing_root: Path,
    truth_root: Path,
    stop_after: str | None = None,
    state_root: Path | None = None,
) -> RunSummary:
    """Simulate `start`..`as_of`. `stop_after` builds only the tables up to and including that
    one in generation order (for tests that don't need the later, bigger tables).

    With a `state_root`, the platform's old state is wiped and the last day's snapshot is saved
    (ADR 0007), unless `stop_after` is set: a partial world can't continue."""
    if as_of < start:
        raise ValueError(f"as_of {as_of} is before start {start}")
    world = World.create(spec, platform, start, scale, seed)
    emitter = Emitter(spec, platform, landing_root, truth_root, world.rng, world.held_rows)
    emitter.reset()
    if state_root is not None:
        state.wipe_state(state_root, platform)

    built = built_tables(world, stop_after)
    summary = _new_summary(world, built)
    for day in daterange(start, as_of):
        for table, n in simulate_day(world, day, emitter, built).items():
            summary.rows[table] += n
    summary.files = dict(emitter.files_written)
    if state_root is not None and stop_after is None:
        state.save_snapshot(world, as_of, spec, state_root)
    return summary


def run_day(
    spec: Spec,
    platform: str,
    day: date,
    state_root: Path,
    landing_root: Path,
    truth_root: Path,
) -> RunSummary:
    """Advance one day from the snapshot of the day before, then save snapshot `day`.

    Output is written first and the snapshot is the commit point, so a retry after a crash
    rewrites the same files (ADR 0007). Raises `StateError` before writing anything if the
    saved state can't be used."""
    world = state.load_previous(spec, platform, day, state_root)
    emitter = Emitter(spec, platform, landing_root, truth_root, world.rng, world.held_rows)
    built = built_tables(world)
    summary = _new_summary(world, built)
    summary.rows.update(simulate_day(world, day, emitter, built))
    summary.files = dict(emitter.files_written)
    state.save_snapshot(world, day, spec, state_root)
    return summary

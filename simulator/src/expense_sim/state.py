"""Daily snapshots of the world (ADR 0007): `<state>/<platform>/<YYYY-MM-DD>/`.

A snapshot is written to a temporary folder and renamed into place, so a crash never leaves a
half-written snapshot under a real date. `day` D reads the snapshot of D-1 by date.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from expense_sim.config import Spec
from expense_sim.world import FORMAT_VERSION, World


class StateError(Exception):
    """The saved state can't be used for the requested day."""


def spec_hash(spec: Spec) -> str:
    # serialize_as_any: `params` is typed `BaseModel`, so a plain dump would drop its fields.
    return hashlib.sha256(spec.model_dump_json(serialize_as_any=True).encode()).hexdigest()


def snapshot_dirs(state_root: Path, platform: str) -> list[Path]:
    base = state_root / platform
    if not base.is_dir():
        return []
    return sorted(p for p in base.iterdir() if p.is_dir() and not p.name.startswith("."))


def save_snapshot(world: World, day: date, spec: Spec, state_root: Path) -> Path:
    base = state_root / world.platform_name
    base.mkdir(parents=True, exist_ok=True)
    for leftover in base.glob(".tmp-*"):  # from a crashed run
        shutil.rmtree(leftover, ignore_errors=True)
    tmp = base / f".tmp-{day.isoformat()}-{os.getpid()}"
    tmp.mkdir()
    try:
        world.save(tmp, day, spec_hash(spec))
        final = base / day.isoformat()
        shutil.rmtree(final, ignore_errors=True)  # a rerun of this day
        tmp.rename(final)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    for old in snapshot_dirs(state_root, world.platform_name)[: -spec.output.state_days_kept]:
        shutil.rmtree(old, ignore_errors=True)
    return final


def wipe_state(state_root: Path, platform: str) -> None:
    shutil.rmtree(state_root / platform, ignore_errors=True)


def load_previous(spec: Spec, platform: str, day: date, state_root: Path) -> World:
    """Load the snapshot for `day - 1` after checking it can continue with this spec."""
    prev = day - timedelta(days=1)
    path = state_root / platform / prev.isoformat()
    if not (path / "manifest.json").exists():
        have = snapshot_dirs(state_root, platform)
        latest = f"latest snapshot is {have[-1].name}" if have else "there are no snapshots"
        raise StateError(
            f"no saved state for {prev} (needed to run {day}); {latest}. "
            "Run the missing days in order, or backfill again."
        )
    m = json.loads((path / "manifest.json").read_text())
    problems = []
    if m.get("format_version") != FORMAT_VERSION:
        problems.append(f"format version {m.get('format_version')} (code uses {FORMAT_VERSION})")
    if m.get("platform") != platform:
        problems.append(f"platform {m.get('platform')!r}, not {platform!r}")
    if m.get("day") != prev.isoformat():
        problems.append(f"snapshot day {m.get('day')}, not {prev}")
    if m.get("spec_hash") != spec_hash(spec):
        problems.append("the spec changed since the snapshot was saved")
    if problems:
        raise StateError(
            f"snapshot {prev} can't be used: {'; '.join(problems)}. "
            "Changing inputs needs a new backfill."
        )
    try:
        return World.load(path, spec)
    except (OSError, KeyError, ValueError, pl.exceptions.PolarsError) as e:
        # Saves are atomic, so this means the folder was edited or damaged by hand.
        raise StateError(
            f"snapshot {prev} is damaged ({type(e).__name__}: {e}). Backfill again."
        ) from e

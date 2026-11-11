"""Shared fixtures: one small backfill per test session, plus helpers to read its truth files.

Runs of the real code are cached on disk (`cached_run`) so a test-only edit doesn't regenerate
them; tests that patch generators use `do_run`. The
cache key hashes everything that determines the output: the spec, the simulator source, the
locked dependency versions and the run arguments. Change any of them and the run is rebuilt.
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
import shutil
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path

# Many workers each running polars: one thread per process beats thrashing on the cores.
os.environ.setdefault("POLARS_MAX_THREADS", "1")

import polars as pl  # noqa: E402
import pytest
import yaml
from filelock import FileLock

from expense_sim import generators
from expense_sim.config import DEFAULT_SPEC_PATH, Spec, load_spec
from expense_sim.simulate import RunSummary, run_backfill

SIMULATOR_ROOT = Path(__file__).resolve().parents[1]
PLATFORM = "expense_product"
AS_OF = date(2026, 11, 1)
SCALE = 0.01
SEED = 42


@dataclass
class Run:
    spec: Spec
    summary: RunSummary
    landing: Path
    truth: Path

    def read(self, table: str, root: str = "truth") -> pl.DataFrame:
        return read_table(getattr(self, root), table)

    def inserts(self, table: str) -> pl.DataFrame:
        """Rows as first emitted (one per key), without later `update` versions."""
        return self.read(table).filter(pl.col("_op") == "insert")

    def final_state(self, table: str) -> pl.DataFrame:
        """Last version of each row by primary key (inserts and, later, updates)."""
        pk = self.spec.platforms[PLATFORM].table(table).primary_key
        return final_state(self.read(table), pk)


def read_table(root: Path, table: str) -> pl.DataFrame:
    files = sorted((root / PLATFORM / table).glob("dt=*/part-*.parquet"))
    if not files:
        return pl.DataFrame()
    return pl.concat([pl.read_parquet(f) for f in files])


def final_state(df: pl.DataFrame, pk: str) -> pl.DataFrame:
    return df.sort("_extracted_at").unique(subset=[pk], keep="last", maintain_order=True)


def modified_spec(edit: Callable[[Callable[[str], dict]], None]) -> Spec:
    """Load the real spec, let `edit(table_dict)` change raw tables, and validate the result."""
    raw = copy.deepcopy(yaml.safe_load(DEFAULT_SPEC_PATH.read_text(encoding="utf-8")))
    tables = {t["name"]: t for t in raw["platforms"][PLATFORM]["tables"]}
    edit(tables.__getitem__)
    return Spec.model_validate(raw)


def two_account_spec() -> Spec:
    """Half of all entities get a second account, so the pending-account queue is exercised."""

    def edit(table):
        table("accounts")["volume"]["per_parent"]["distribution"] = {1: 0.5, 2: 0.5}

    return modified_spec(edit)


def do_run(
    tmp: Path,
    as_of: date = AS_OF,
    scale: float = SCALE,
    seed: int = SEED,
    spec: Spec | None = None,
    stop_after: str | None = None,
) -> Run:
    spec = spec or load_spec()
    landing, truth = tmp / "output" / "landing", tmp / "truth"
    summary = run_backfill(
        spec,
        PLATFORM,
        spec.defaults.start_date,
        as_of,
        scale,
        seed,
        landing,
        truth,
        stop_after,
        state_root=tmp / "output" / "state",
    )
    return Run(spec, summary, landing, truth)


# The generator registries as imported. `cached_run` refuses to run while a test has patched
# them, because the cache key can't see a patch and would store fake output under a real key.
_REGISTRIES = {
    "CREATORS": dict(generators.CREATORS),
    "ADVANCERS": dict(generators.ADVANCERS),
    "DERIVERS": dict(generators.DERIVERS),
}


def _cache_key(
    spec: Spec, as_of: date, scale: float, seed: int, stop_after: str | None = None
) -> str:
    h = hashlib.sha256()
    # serialize_as_any: `params` is typed `BaseModel`, so a plain dump would drop its fields.
    h.update(spec.model_dump_json(serialize_as_any=True).encode())
    h.update(f"{PLATFORM}|{as_of}|{scale}|{seed}|{stop_after}|{sys.version}".encode())
    h.update((SIMULATOR_ROOT / "uv.lock").read_bytes())
    src = SIMULATOR_ROOT / "src" / "expense_sim"
    for f in sorted(src.rglob("*")):
        if f.is_file() and "__pycache__" not in f.parts:
            h.update(str(f.relative_to(src)).encode())
            h.update(f.read_bytes())
    return h.hexdigest()[:16]


def cached_run(
    cache: pytest.Cache,
    as_of: date = AS_OF,
    scale: float = SCALE,
    seed: int = SEED,
    spec: Spec | None = None,
    name: str = "default",
    stop_after: str | None = None,
) -> Run:
    """`do_run`, reused across sessions while its inputs are unchanged.

    A run is a pure function of the spec, the simulator code and its arguments, so a stored run
    built by the same code is as good as a fresh one. `name` labels a non-default `spec` (e.g.
    "two_accounts"); building an entry deletes older entries with the same label and arguments.
    `stop_after` builds only the tables up to that one (part of the key).

    Safe across `pytest -n` workers: a file lock per entry makes a second worker asking for the
    same run wait for the first and reuse its result instead of building it again, and each build
    happens in a folder of its own.

    Entries live in `.pytest_cache/d/sim-runs/`. Delete the folder (or run
    `pytest --cache-clear`) to force a rebuild.
    """
    for registry, original in _REGISTRIES.items():
        if getattr(generators, registry) != original:
            raise RuntimeError(f"cached_run with a patched {registry}: call do_run instead")
    spec = spec or load_spec()
    root = Path(cache.mkdir("sim-runs"))
    label = f"{name}-{as_of}-scale{scale}-seed{seed}-{stop_after or 'all'}"
    entry = root / f"{label}-{_cache_key(spec, as_of, scale, seed, stop_after)}"
    summary_file = entry / "summary.json"
    if not summary_file.exists():
        with FileLock(root / f".lock-{entry.name}"):
            if not summary_file.exists():  # another worker may have built it while we waited
                building = root / f".building-{entry.name}"
                shutil.rmtree(building, ignore_errors=True)
                built = do_run(
                    building, as_of=as_of, scale=scale, seed=seed, spec=spec, stop_after=stop_after
                )
                (building / "summary.json").write_text(json.dumps(asdict(built.summary)))
                for old in root.glob(f"{label}-*"):
                    shutil.rmtree(old)
                building.rename(entry)  # atomic: an interrupted build never looks complete
    summary = RunSummary(**json.loads(summary_file.read_text()))
    return Run(spec, summary, entry / "output" / "landing", entry / "truth")


@pytest.fixture(scope="session")
def run(request: pytest.FixtureRequest) -> Run:
    return cached_run(request.config.cache)

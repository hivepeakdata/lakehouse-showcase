"""Shared fixtures: one small backfill per test session, plus helpers to read its truth files."""

from __future__ import annotations

import copy
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl
import pytest
import yaml

from expense_sim.config import DEFAULT_SPEC_PATH, Spec, load_spec
from expense_sim.simulate import RunSummary, run_backfill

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
) -> Run:
    spec = spec or load_spec()
    landing, truth = tmp / "output" / "landing", tmp / "truth"
    summary = run_backfill(
        spec, PLATFORM, spec.defaults.start_date, as_of, scale, seed, landing, truth
    )
    return Run(spec, summary, landing, truth)


@pytest.fixture(scope="session")
def run(tmp_path_factory) -> Run:
    return do_run(tmp_path_factory.mktemp("slice1"))

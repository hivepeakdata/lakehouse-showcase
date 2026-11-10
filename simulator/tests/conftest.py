"""Shared fixtures: one small backfill per test session, plus helpers to read its truth files."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from expense_sim.config import Spec, load_spec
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

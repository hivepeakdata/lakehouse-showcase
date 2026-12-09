"""What the evaluation reads from platforms.yml: the residual columns and the accepted values.

Both come from dbt/scripts/gen_silver_yml.py, the generator of silver's and truth's tests, so the
evaluation avoids exactly the columns reconcile allows to differ (silver-gold D5, ADR 0017) and
nothing is hand-copied (D6). The module is imported by path, as list_metrics imports slice 2's
metrics_catalog.
"""

from __future__ import annotations

import importlib.util
import sys
from functools import cache
from pathlib import Path
from typing import Any

import yaml

from lhs_agent import config

SPEC = config.REPO / "simulator" / "config" / "platforms.yml"
GEN_SILVER = config.REPO / "dbt" / "scripts" / "gen_silver_yml.py"
PLATFORM = "expense_product"


@cache
def _gen_silver(path: Path = GEN_SILVER):
    scripts = str(path.parent)
    added = scripts not in sys.path
    if added:
        sys.path.insert(0, scripts)  # it imports its sibling gen_gold_pii
    try:
        spec = importlib.util.spec_from_file_location("gen_silver_yml", path)
        if spec is None or spec.loader is None:
            raise ImportError(f"cannot load {path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        if added:
            sys.path.remove(scripts)


def load_spec(path: Path = SPEC) -> dict[str, Any]:
    return yaml.safe_load(path.read_text())


def residual_columns(spec: dict[str, Any]) -> dict[str, set[str]]:
    """`table.column` -> the residual classes reconcile allows there (null, case), from the
    spec's corruption section, through the same function that writes the truth tests."""
    classes = _gen_silver()._residual_classes(spec)
    return {
        f"{table}.{column}": set(kinds)
        for table, cols in classes.items()
        for column, kinds in cols.items()
    }


def _column(spec: dict[str, Any], table: str, column: str) -> dict[str, Any]:
    tables = {t["name"]: t for t in spec["platforms"][PLATFORM]["tables"]}
    return next(c for c in tables[table]["columns"] if c["name"] == column)


def accepted_values(spec: dict[str, Any], table: str, column: str) -> list[str]:
    """A column's values (its `values` or its distribution's keys), as silver's tests use them,
    most frequent first where the spec gives a distribution."""
    col = _column(spec, table, column)
    values = _gen_silver()._accepted_values(col)
    dist = col.get("distribution")
    if values and isinstance(dist, dict) and "type" not in dist:
        values = sorted(values, key=lambda v: -float(dist[v]))
    if not values:
        raise ValueError(f"{table}.{column} has no accepted values in the spec")
    return [str(v) for v in values]

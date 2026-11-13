"""Expected landing and bronze schemas, read from the simulator's `platforms.yml` (D5).

The spec is the contract between the simulator and bronze. Only the parts bronze needs are read
here (tables and their columns, the metadata columns, the schema drift entries), with PyYAML
alone, so the Glue job ships no simulator code.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import yaml

LINEAGE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_landing_date", "date"),
    ("_source_file", "string"),
    ("_ingested_at", "timestamp_utc"),
    ("_run_id", "string"),
)
"""Columns bronze adds to every row (ADR 0014). `_ingested_at` and `_run_id` describe the run."""

RUN_COLUMNS = frozenset({"_ingested_at", "_run_id"})
"""Lineage columns that differ between runs; left out of every comparison."""

_DECIMAL_RE = re.compile(r"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$")
_SIMPLE_TYPES = frozenset({"uuid", "string", "integer", "boolean", "date", "timestamp_utc"})


@dataclass(frozen=True)
class Rename:
    """A column renamed upstream from `effective_date` on, by arrival (landing) day (ADR 0008)."""

    table: str
    effective_date: date
    old: str
    new: str


@dataclass(frozen=True)
class TableSpec:
    name: str
    columns: tuple[tuple[str, str], ...]
    """Data columns as the spec names them, in order: (name, spec data_type)."""
    renames: tuple[Rename, ...]

    def landing_columns(
        self, landing_date: date, metadata: tuple[tuple[str, str], ...]
    ) -> tuple[tuple[str, str], ...]:
        """Columns a landing file for `landing_date` must have, in spec order."""
        cols = list(self.columns)
        for r in self.renames:
            if landing_date >= r.effective_date:
                cols = [(r.new if n == r.old else n, t) for n, t in cols]
        return tuple(cols) + metadata

    def bronze_columns(self, metadata: tuple[tuple[str, str], ...]) -> tuple[tuple[str, str], ...]:
        """Bronze columns, in order: data columns with each renamed column right after its
        original (bronze keeps both, D3), then metadata, then lineage columns."""
        cols: list[tuple[str, str]] = []
        for name, data_type in self.columns:
            cols.append((name, data_type))
            cols.extend((r.new, data_type) for r in self.renames if r.old == name)
        return tuple(cols) + metadata + LINEAGE_COLUMNS


@dataclass(frozen=True)
class Spec:
    platform: str
    tables: dict[str, TableSpec]
    metadata_columns: tuple[tuple[str, str], ...]

    def table(self, name: str) -> TableSpec:
        return self.tables[name]


def check_data_type(data_type: str) -> str:
    if data_type in _SIMPLE_TYPES or _DECIMAL_RE.match(data_type):
        return data_type
    raise ValueError(f"unknown data_type {data_type!r}")


def decimal_precision_scale(data_type: str) -> tuple[int, int] | None:
    m = _DECIMAL_RE.match(data_type)
    return (int(m.group(1)), int(m.group(2))) if m else None


def parse_spec(text: str, platform: str = "expense_product") -> Spec:
    raw = yaml.safe_load(text)
    metadata = tuple(
        (c["name"], check_data_type(c["data_type"])) for c in raw["output"]["metadata_columns"]
    )
    corruption = raw.get("corruption") or {}
    drift = corruption.get("schema_drift", []) if corruption.get("enabled", True) else []
    renames: list[Rename] = []
    for d in drift:
        if d["change"] != "rename_column":
            raise ValueError(f"unsupported schema_drift change {d['change']!r}")
        eff = d["effective_date"]
        renames.append(
            Rename(
                table=d["table"],
                effective_date=eff if isinstance(eff, date) else date.fromisoformat(eff),
                old=d["from"],
                new=d["to"],
            )
        )
    tables: dict[str, TableSpec] = {}
    for t in raw["platforms"][platform]["tables"]:
        cols = tuple((c["name"], check_data_type(c["data_type"])) for c in t["columns"])
        names = {n for n, _ in cols}
        own = tuple(r for r in renames if r.table == t["name"])
        for r in own:
            if r.old not in names:
                raise ValueError(f"{t['name']}: rename of unknown column {r.old!r}")
        tables[t["name"]] = TableSpec(name=t["name"], columns=cols, renames=own)
    for r in renames:
        if r.table not in tables:
            raise ValueError(f"schema_drift targets unknown table {r.table!r}")
    return Spec(platform=platform, tables=tables, metadata_columns=metadata)


def load_spec(
    path: str | Path, platform: str = "expense_product", region: str | None = None
) -> Spec:
    """Read the spec from a local path, or from `s3://...` on Glue (pass the region)."""
    from lhs_bronze.landing import open_uri

    uri = str(path) if "://" in str(path) else Path(path).resolve().as_uri()
    filesystem, p = open_uri(uri, region)
    with filesystem.open_input_stream(p) as f:
        return parse_spec(f.read().decode("utf-8"), platform)

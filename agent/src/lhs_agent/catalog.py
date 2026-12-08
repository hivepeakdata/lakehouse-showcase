"""list_tables, describe_table and list_metrics: what the agent learns about gold (D4).

Glue is the truth about what exists and its types (prod lhs_gold, read as lhs-agent). The dbt
manifest adds what dbt knows: descriptions (ADR 0042), keys and joins (from the unique,
not_null and relationships tests), `pii` classes (ADR 0038) and contract versions (ADR 0037).
Glue carries the descriptions too once prod is rebuilt with persist_docs; the manifest is the
source either way, so the agent sees the same text on a stack whose gold predates slice 1.
"""

from __future__ import annotations

import importlib.util
import json
import re
from functools import cached_property
from pathlib import Path
from typing import Any

from lhs_agent import config

TABLE_NAME = re.compile(r"^[a-z][a-z0-9_]{0,127}$")


class CatalogError(ValueError):
    pass


class DbtManifest:
    """Gold's models as dbt declares them (models/gold/), keyed by model name."""

    def __init__(self, target: Path = config.DBT_TARGET) -> None:
        self.path = Path(target) / "manifest.json"

    @cached_property
    def models(self) -> dict[str, dict[str, Any]]:
        if not self.path.exists():
            raise CatalogError(f"{self.path} not found: run `cd dbt && uv run dbt parse` first")
        manifest = json.loads(self.path.read_text())
        nodes = manifest["nodes"].values()
        gold = {
            n["unique_id"]: n
            for n in nodes
            if n["resource_type"] == "model" and n["original_file_path"].startswith("models/gold/")
        }
        out: dict[str, dict[str, Any]] = {}
        for uid, n in gold.items():
            out[n["name"]] = {
                "description": n.get("description") or "",
                "contract_version": (n.get("config", {}).get("meta") or {}).get("contract_version"),
                "columns": {
                    name: {
                        "description": c.get("description") or "",
                        "pii": (c.get("config", {}).get("meta") or c.get("meta") or {}).get("pii"),
                    }
                    for name, c in n["columns"].items()
                },
                "unique": set(),
                "not_null": set(),
                "combinations": [],
                "references": {},
                "_uid": uid,
            }
        by_uid = {m["_uid"]: m for m in out.values()}
        names = {m["_uid"]: name for name, m in out.items()}
        for t in nodes:
            if t["resource_type"] != "test" or t.get("attached_node") not in by_uid:
                continue
            meta = t.get("test_metadata") or {}
            col = t.get("column_name")
            model = by_uid[t["attached_node"]]
            if meta.get("name") in ("unique", "not_null") and col:
                model[meta["name"]].add(col)
            elif meta.get("name") == "unique_combination":  # data_tests/generic, the marts' grain
                cols = (meta.get("kwargs") or {}).get("columns")
                if cols:
                    model["combinations"].append(list(cols))
            elif meta.get("name") == "relationships" and col:
                other = [u for u in t["depends_on"]["nodes"] if u != t["attached_node"]]
                if other and other[0] in names:
                    field = meta["kwargs"].get("field", col)
                    model["references"][col] = f"{names[other[0]]}.{field}"
        return out


def load_metrics_catalog(path: Path = config.METRICS_CATALOG):
    """Slice 2's metrics_catalog module, imported from dbt/scripts (reused, not copied)."""
    spec = importlib.util.spec_from_file_location("metrics_catalog", path)
    if spec is None or spec.loader is None:
        raise CatalogError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Catalog:
    def __init__(
        self,
        glue: Any,
        manifest: DbtManifest,
        tool_config: config.ToolConfig = config.DEFAULT_TOOLS,
        database: str = config.DATABASE,
        dbt_target: Path = config.DBT_TARGET,
    ) -> None:
        self.glue = glue
        self.manifest = manifest
        self.tool_config = tool_config
        self.database = database
        self.dbt_target = Path(dbt_target)

    def _glue_tables(self) -> list[dict[str, Any]]:
        tables = []
        for page in self.glue.get_paginator("get_tables").paginate(DatabaseName=self.database):
            tables += page["TableList"]
        return sorted(tables, key=lambda t: t["Name"])

    def list_tables(self) -> list[dict[str, Any]]:
        out = []
        for t in self._glue_tables():
            row: dict[str, Any] = {"table": t["Name"]}
            if self.tool_config.descriptions:
                dbt = self.manifest.models.get(t["Name"], {})
                row["description"] = dbt.get("description") or t.get("Description", "")
            out.append(row)
        return out

    def describe_table(self, table: str) -> dict[str, Any]:
        table = table.strip().lower()
        if table.startswith(f"{self.database}."):
            table = table[len(self.database) + 1 :]
        if not TABLE_NAME.match(table):
            raise CatalogError(f"not a table name: {table!r}")
        try:
            t = self.glue.get_table(DatabaseName=self.database, Name=table)["Table"]
        except self.glue.exceptions.EntityNotFoundException as e:
            raise CatalogError(f"{self.database}.{table} does not exist; see list_tables") from e
        glue_cols = t["StorageDescriptor"]["Columns"] + t.get("PartitionKeys", [])
        dbt = self.manifest.models.get(table)
        out: dict[str, Any] = {"table": f"{self.database}.{table}"}
        if not self.tool_config.descriptions:
            out["columns"] = [{"name": c["Name"], "type": c["Type"]} for c in glue_cols]
            return out

        dbt_cols = dbt["columns"] if dbt else {}
        out["description"] = (dbt or {}).get("description") or t.get("Description", "")
        out["contract_version"] = (dbt or {}).get("contract_version") or t.get(
            "Parameters", {}
        ).get("contract_version")
        if dbt:
            # Each key is a list of columns: a single unique, not-null column, or a table's
            # grain from its unique_combination test (the marts').
            keys = [[c] for c in sorted(dbt["unique"] & dbt["not_null"])]
            out["unique_keys"] = keys + dbt["combinations"]
            out["references"] = dict(sorted(dbt["references"].items()))
        cols = []
        for c in glue_cols:
            d = dbt_cols.get(c["Name"], {})
            col = {
                "name": c["Name"],
                "type": c["Type"],
                "description": d.get("description") or c.get("Comment", ""),
            }
            if d.get("pii"):
                col["pii"] = d["pii"]
            cols.append(col)
        out["columns"] = cols
        return out

    def list_metrics(self) -> list[dict[str, Any]]:
        path = self.dbt_target / "semantic_manifest.json"
        if not path.exists():
            raise CatalogError(f"{path} not found: run `cd dbt && uv run dbt parse` first")
        return load_metrics_catalog().load_metrics(path)

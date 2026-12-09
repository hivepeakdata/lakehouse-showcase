"""The semantic view Cortex Analyst reads, generated from dbt, never hand-copied (D8).

Everything comes from `dbt parse`'s output, through the same readers the agent uses:

- tables, columns and their descriptions (ADR 0042), keys and joins: dbt's manifest, read by the
  agent's `DbtManifest` (lhs_agent.catalog);
- the ten metrics (ADR 0043): the semantic manifest, read by slice 2's `metrics_catalog`
  (dbt/scripts), the same function behind the agent's `list_metrics`.

So Cortex Analyst gets what the agent's arm 3 gets: every gold table, every column described,
and the metrics defined once. Written to snowflake/semantic/lhs_gold.yaml (Snowflake's semantic
view YAML) and created with SYSTEM$CREATE_SEMANTIC_VIEW_FROM_YAML by `sf semantic`.

A metric's SQL is the measure's own expression, aggregated as MetricFlow does (every measure is a
sum today), and a ratio is its numerator over its denominator, both in double so the division
keeps its digits (slice 4's decimal finding, in Snowflake's terms). An aggregation the generator
doesn't know fails rather than guessing.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import yaml
from lhs_agent.catalog import DbtManifest, load_metrics_catalog

from lhs_sf import config

VIEW_NAME = "LHS_GOLD"
VIEW_DESCRIPTION = (
    "The gold layer of an expense-management product's lakehouse: accounts with their business "
    "entity, users (personal data masked), cards, budgets, merchants, transactions, and two "
    "marts. Money is in US dollars, timestamps are UTC. Each dimension table has one "
    "unknown-member row (is_unknown_member = true) that facts point to when their parent is "
    "missing; exclude it when counting real entities."
)
_NUMERIC = re.compile(r"(bigint|integer|double|decimal\(\d+,\s*\d+\))")
_TIME = re.compile(r"(date|timestamp\(\d\))")
_AGGS = {"sum": "SUM"}


def _data_types(target: Path) -> dict[str, dict[str, str]]:
    """model -> column -> declared data_type (the enforced contract's, ADR 0037)."""
    manifest = json.loads((target / "manifest.json").read_text())
    return {
        n["name"]: {c: (col.get("data_type") or "") for c, col in n["columns"].items()}
        for n in manifest["nodes"].values()
        if n["resource_type"] == "model" and n["original_file_path"].startswith("models/gold/")
    }


def _primary_key(model: dict[str, Any], columns: list[str]) -> list[str] | None:
    single = [c for c in columns if c in model["unique"] and c in model["not_null"]]
    if single:
        return [single[0]]
    if model["combinations"]:
        return list(model["combinations"][0])
    return None


def _measure_sql(measure: dict[str, Any]) -> str:
    agg = _AGGS.get(measure["agg"])
    if agg is None:
        raise ValueError(f"measure {measure['name']}: no rule for aggregation {measure['agg']}")
    return f"{agg}({measure['expr']})"


def metric_sql(metric: dict[str, Any], by_name: dict[str, dict[str, Any]]) -> str:
    if metric["type"] == "simple":
        (measure,) = metric["measures"]
        return _measure_sql(measure)
    if metric["type"] == "ratio":
        num, den = (by_name[n.strip()] for n in metric["formula"].split("/"))
        return (
            f"CAST({metric_sql(num, by_name)} AS DOUBLE) / "
            f"NULLIF(CAST({metric_sql(den, by_name)} AS DOUBLE), 0)"
        )
    raise ValueError(f"metric {metric['name']}: no rule for type {metric['type']}")


def metric_name(name: str, columns: dict[str, str]) -> str:
    """A semantic view's names are unique per table, and a metric may share its name with a
    column (budget_amount, the measure over mart_budget_period_spend.budget_amount): the metric
    then takes a `_metric` suffix."""
    return f"{name}_metric" if name in columns else name


def build(target: Path = config.DBT_TARGET) -> dict[str, Any]:
    models = DbtManifest(target).models
    types = _data_types(target)
    metrics = load_metrics_catalog().load_metrics(target / "semantic_manifest.json")
    by_name = {m["name"]: m for m in metrics}

    keys = {name: _primary_key(m, list(types[name])) for name, m in models.items()}
    owner_of_key = {pk[0]: name for name, pk in keys.items() if pk and len(pk) == 1}

    tables, relationships = [], []
    for name in sorted(models):
        model = models[name]
        table: dict[str, Any] = {
            "name": name,
            "description": model["description"],
            "base_table": {
                "database": config.DATABASE,
                "schema": config.GOLD_SCHEMA,
                "table": name,
            },
        }
        if keys[name]:
            table["primary_key"] = {"columns": keys[name]}
        dims, times, facts = [], [], []
        for col, data_type in types[name].items():
            entry = {
                "name": col,
                "expr": col,
                "description": model["columns"].get(col, {}).get("description", ""),
            }
            if _TIME.fullmatch(data_type):
                times.append(entry)
            elif _NUMERIC.fullmatch(data_type):
                facts.append(entry)
            elif data_type in ("varchar", "boolean"):
                dims.append(entry)
            else:
                raise ValueError(f"{name}.{col}: no rule for data type {data_type!r}")
        for key, group in (("dimensions", dims), ("time_dimensions", times), ("facts", facts)):
            if group:
                table[key] = group
        own = [m for m in metrics if m["model"] == name]
        if own:
            table["metrics"] = [
                {
                    "name": metric_name(m["name"], types[name]),
                    "expr": metric_sql(m, by_name),
                    "description": m["description"],
                }
                for m in own
            ]
        tables.append(table)

        # Joins: dbt's relationships tests, plus any column named as another table's one-column
        # primary key (account_key, user_key, ...). Never to itself (a refund's purchase).
        refs = {col: ref.split(".") for col, ref in model["references"].items()}
        for col in types[name]:
            other = owner_of_key.get(col)
            if other and other != name and col not in refs:
                refs[col] = [other, col]
        for col, (other, field) in sorted(refs.items()):
            if other == name or keys.get(other) != [field]:
                continue
            relationships.append(
                {
                    "name": f"{name}__{col}",
                    "left_table": name,
                    "right_table": other,
                    "relationship_columns": [{"left_column": col, "right_column": field}],
                }
            )
    return {
        "name": VIEW_NAME,
        "description": VIEW_DESCRIPTION,
        "tables": tables,
        "relationships": relationships,
    }


HEADER = (
    "# Generated by `sf semantic --write` (snowflake/src/lhs_sf/semantic.py) from dbt's manifest\n"
    "# and semantic manifest: do not edit. Cortex Analyst's semantic view over lhs_gold (ADR 0047).\n"
)


def render(target: Path = config.DBT_TARGET) -> str:
    return HEADER + yaml.safe_dump(build(target), sort_keys=False, width=100, allow_unicode=True)

"""The metrics, as the agent's list_metrics tool reads them (phase 4 D2, ADR 0043).

Reads dbt's semantic manifest (target/semantic_manifest.json, written by `dbt parse`, which needs
no AWS) and returns one plain record per metric: its name, label and description, the gold model
it reads, how it is computed (each measure's aggregation and SQL expression, and the formula of a
ratio), its time dimension and the dimensions it can be grouped by, named as `mf query --group-by`
takes them. The definitions themselves live in models/semantic/_metrics.yml; nothing is copied.

    uv run dbt parse && uv run python scripts/metrics_catalog.py   # prints the list as JSON
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MANIFEST = ROOT / "target" / "semantic_manifest.json"


def _semantic_model_dimensions(model: dict[str, Any], entity: str) -> list[str]:
    return [f"{entity}__{d['name']}" for d in model["dimensions"]]


def _primary_entity(model: dict[str, Any]) -> str:
    if model.get("primary_entity"):
        return model["primary_entity"]
    return next(e["name"] for e in model["entities"] if e["type"] == "primary")


def _dimensions(model: dict[str, Any], by_primary: dict[str, dict[str, Any]]) -> list[str]:
    """metric_time, the model's own dimensions, and those of models its foreign entities reach."""
    dims = ["metric_time"] + _semantic_model_dimensions(model, _primary_entity(model))
    for entity in model["entities"]:
        other = by_primary.get(entity["name"])
        if entity["type"] == "foreign" and other is not None:
            dims += _semantic_model_dimensions(other, entity["name"])
    return dims


def load_metrics(manifest_path: Path = DEFAULT_MANIFEST) -> list[dict[str, Any]]:
    manifest = json.loads(Path(manifest_path).read_text())
    models = manifest["semantic_models"]
    by_measure = {m["name"]: (sm, m) for sm in models for m in sm["measures"]}
    by_primary = {_primary_entity(sm): sm for sm in models}

    metrics = []
    for metric in sorted(manifest["metrics"], key=lambda m: m["name"]):
        params = metric["type_params"]
        inputs = [by_measure[i["name"]] for i in params["input_measures"]]
        sources = {sm["name"]: sm for sm, _ in inputs}
        if len(sources) != 1:
            raise ValueError(f"{metric['name']}: measures from more than one semantic model")
        (model,) = sources.values()
        record: dict[str, Any] = {
            "name": metric["name"],
            "label": metric["label"],
            "description": metric["description"],
            "type": metric["type"],
            "model": model["node_relation"]["alias"],
            "measures": [
                {"name": m["name"], "agg": m["agg"], "expr": m["expr"]} for _, m in inputs
            ],
            "time_dimension": model["defaults"]["agg_time_dimension"],
            "dimensions": _dimensions(model, by_primary),
        }
        if metric["type"] == "ratio":
            record["formula"] = f"{params['numerator']['name']} / {params['denominator']['name']}"
        metrics.append(record)
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    args = parser.parse_args()
    print(json.dumps(load_metrics(args.manifest), indent=2))


if __name__ == "__main__":
    main()

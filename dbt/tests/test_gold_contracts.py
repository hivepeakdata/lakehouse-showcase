"""Gold's enforced contracts (ADR 0037), silver's pii meta and the ODCS files, without AWS."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import jsonschema
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import gen_contracts  # noqa: E402
import gen_silver_yml  # noqa: E402

SPEC = ROOT.parent / "simulator" / "config" / "platforms.yml"
ODCS_SCHEMA = ROOT / "tests" / "schemas" / "odcs-json-schema-v3.2.0-20261029.json"
VERSION_RE = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")
# Types gold may declare: Athena's own spelling, so dbt's `cast(null as <type>)` for the
# contract check runs, and contract_types_exact compares like with like.
ATHENA_TYPE_RE = re.compile(
    r"^(varchar|boolean|date|bigint|integer|double|timestamp\(6\)|decimal\(\d+,\d+\))$"
)


def gold_models() -> list[dict]:
    return yaml.safe_load(gen_contracts.GOLD_YML.read_text())["models"]


def spec_pii() -> dict[str, dict[str, str]]:
    """Column name -> {table: class} for every classified spec column."""
    out: dict[str, dict[str, str]] = {}
    for t in yaml.safe_load(SPEC.read_text())["platforms"]["expense_product"]["tables"]:
        for c in t["columns"]:
            if c.get("pii"):
                out.setdefault(c["name"], {})[t["name"]] = c["pii"]
    return out


def column_pii(col: dict) -> str | None:
    return ((col.get("config") or {}).get("meta") or {}).get("pii")


# --- Gold's declarations --------------------------------------------------------------------


def test_every_gold_model_has_an_enforced_versioned_contract() -> None:
    files = {p.stem for p in (ROOT / "models" / "gold").glob("*.sql")}
    models = {m["name"]: m for m in gold_models()}
    assert set(models) == files
    for name, m in models.items():
        cfg = m.get("config") or {}
        assert cfg.get("contract") == {"enforced": True}, name
        assert VERSION_RE.match(str((cfg.get("meta") or {}).get("contract_version"))), name
        assert "contract_types_exact" in (m.get("data_tests") or []), name
        for c in m["columns"]:
            assert ATHENA_TYPE_RE.match(c.get("data_type", "")), (name, c["name"])


def test_gold_declares_the_spec_pii_classes() -> None:
    """A gold column named like a classified spec column carries the spec's class (ADR 0038):
    gold declares it, the spec decides it. Names identify columns across the layers (gold
    renames none of these), and each name is classified in one spec table only."""
    pii = spec_pii()
    assert all(len(tables) == 1 for tables in pii.values()), pii
    for m in gold_models():
        for c in m["columns"]:
            expected = next(iter(pii[c["name"]].values())) if c["name"] in pii else None
            assert column_pii(c) == expected, (m["name"], c["name"])


def test_gold_pii_is_where_d4_says() -> None:
    found = {
        f"{m['name']}.{c['name']}": column_pii(c)
        for m in gold_models()
        for c in m["columns"]
        if column_pii(c)
    }
    assert found == {
        "dim_user.first_name": "direct",
        "dim_user.last_name": "direct",
        "dim_user.email": "direct",
        "dim_account.legal_name": "quasi",
        "dim_account.tax_id": "sensitive",
        "dim_card.last_four": "quasi",
    }


# --- Silver's pii meta (generated) ----------------------------------------------------------


def test_silver_meta_carries_every_spec_pii_class() -> None:
    models = {m["name"]: m for m in yaml.safe_load(gen_silver_yml.render())["models"]}
    for name, tables in spec_pii().items():
        for table, cls in tables.items():
            for model in (f"{table}_versions", table):
                col = next(c for c in models[model]["columns"] if c["name"] == name)
                assert col["config"] == {"meta": {"pii": cls}}, (model, name)
    classified = {
        (m["name"], c["name"]) for m in models.values() for c in m["columns"] if "config" in c
    }
    assert len(classified) == 2 * sum(len(t) for t in spec_pii().values())


# --- ODCS files (generated) -----------------------------------------------------------------


def test_contract_files_are_up_to_date() -> None:
    expected = gen_contracts.render()
    on_disk = {p.name: p.read_text() for p in gen_contracts.OUT_DIR.glob("*.odcs.yaml")}
    assert on_disk == expected, (
        "contracts/gold/ is out of date: run `uv run python scripts/gen_contracts.py` in dbt/"
    )


@pytest.mark.parametrize("name", sorted(gen_contracts.render()))
def test_contract_file_is_valid_odcs(name: str) -> None:
    """Against the published ODCS JSON schema (a dated snapshot of v3.2.0, vendored so the test
    needs no network)."""
    schema = json.loads(ODCS_SCHEMA.read_text())
    doc = yaml.safe_load(gen_contracts.render()[name])
    assert doc["apiVersion"] in schema["properties"]["apiVersion"]["enum"]
    jsonschema.Draft201909Validator(schema).validate(doc)


def test_contract_file_matches_the_declaration() -> None:
    for m in gold_models():
        doc = yaml.safe_load(gen_contracts.render()[f"{m['name']}.odcs.yaml"])
        assert doc["version"] == m["config"]["meta"]["contract_version"]
        (obj,) = doc["schema"]
        props = {p["name"]: p for p in obj["properties"]}
        assert list(props) == [c["name"] for c in m["columns"]]
        for c in m["columns"]:
            assert props[c["name"]]["physicalType"] == c["data_type"]
            assert props[c["name"]].get("classification") == column_pii(c)


def test_keys_come_from_the_tests() -> None:
    def keys(name: str) -> list[str]:
        (obj,) = yaml.safe_load(gen_contracts.render()[f"{name}.odcs.yaml"])["schema"]
        ps = [p for p in obj["properties"] if p.get("primaryKey")]
        return [p["name"] for p in sorted(ps, key=lambda p: p["primaryKeyPosition"])]

    assert keys("dim_user") == ["user_key"]
    assert keys("fct_transactions") == ["transaction_id"]
    assert keys("mart_budget_period_spend") == ["budget_key", "period_start"]


def test_a_type_without_a_logical_type_fails() -> None:
    with pytest.raises(ValueError, match="no ODCS logicalType"):
        gen_contracts._logical("varbinary")


@pytest.mark.parametrize(
    "spoil",
    [
        lambda d: d.pop("id"),
        lambda d: d.update(owner="me"),  # not an ODCS field
        lambda d: d["schema"][0]["properties"][0].update(logicalType="varchar"),
        lambda d: d.update(team=[{"name": "no username"}]),
    ],
)
def test_the_odcs_schema_check_rejects_a_bad_document(spoil) -> None:
    schema = json.loads(ODCS_SCHEMA.read_text())
    doc = yaml.safe_load(gen_contracts.render()["dim_user.odcs.yaml"])
    spoil(doc)
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.Draft201909Validator(schema).validate(doc)

"""Staging selects every spec column of its table (platforms.yml is the contract), without AWS."""

from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT.parent / "simulator" / "config" / "platforms.yml"
# Columns staging renames on purpose (D4): spec name -> staging name.
RENAMED = {("transactions", "merchant_name"): "merchant_descriptor_raw"}
LINEAGE = [
    "_op",
    "_extracted_at",
    "_batch_id",
    "_landing_date",
    "_source_file",
    "_ingested_at",
    "_run_id",
]


def _tables() -> list[dict]:
    spec = yaml.safe_load(SPEC.read_text())
    return spec["platforms"]["expense_product"]["tables"]


@pytest.mark.parametrize("table", _tables(), ids=lambda t: t["name"])
def test_staging_selects_every_spec_column(table: dict) -> None:
    sql = (ROOT / "models" / "staging" / f"stg_{table['name']}.sql").read_text()
    assert "lineage_columns()" in sql
    for col in table["columns"]:
        name = RENAMED.get((table["name"], col["name"]), col["name"])
        assert f"{name}" in sql, f"stg_{table['name']} is missing {name}"


def test_lineage_macro_matches_bronze_columns() -> None:
    macro = (ROOT / "macros" / "staging_columns.sql").read_text()
    for col in LINEAGE:
        assert col in macro


def test_every_spec_table_is_a_source() -> None:
    sources = yaml.safe_load((ROOT / "models" / "staging" / "_sources.yml").read_text())
    names = {t["name"] for t in sources["sources"][0]["tables"]}
    assert names == {t["name"] for t in _tables()}

"""lhs_gold_pii and gold's masking against the spec (ADR 0038), without AWS."""

from __future__ import annotations

import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import gen_gold_pii  # noqa: E402
import gen_silver_yml  # noqa: E402

SPEC = ROOT.parent / "simulator" / "config" / "platforms.yml"


def restricted_spec_columns() -> dict[str, str]:
    """Column name -> class, for every spec column classed direct or sensitive."""
    spec = yaml.safe_load(SPEC.read_text())
    return {
        c["name"]: c["pii"]
        for t in spec["platforms"]["expense_product"]["tables"]
        for c in t["columns"]
        if c.get("pii") in ("direct", "sensitive")
    }


def gold_yml() -> dict[str, dict]:
    doc = yaml.safe_load((ROOT / "models" / "gold" / "_gold.yml").read_text())
    return {m["name"]: m for m in doc["models"]}


def test_generated_files_are_up_to_date() -> None:
    expected = gen_gold_pii.render()
    on_disk = {p.name: p.read_text() for p in gen_gold_pii.OUT_DIR.iterdir()}
    assert on_disk == expected, (
        "models/gold_pii/ is out of date: run `uv run python scripts/gen_gold_pii.py` in dbt/"
    )


def test_lookups_are_where_d5_says() -> None:
    found = {
        t["model"]: (t["key"], [c["name"] for c in t["columns"]], t["masked"])
        for t in gen_gold_pii.pii_tables()
    }
    assert found == {
        "dim_user_pii": ("user_key", ["first_name", "last_name", "email"], "dim_user"),
        "dim_business_entity_pii": ("business_entity_key", ["tax_id"], "dim_account"),
    }


def test_every_restricted_column_has_a_mask_rule_and_nothing_else() -> None:
    project = yaml.safe_load((ROOT / "dbt_project.yml").read_text())
    assert set(project["vars"]["pii_masks"]) == set(restricted_spec_columns())


def test_gold_masks_every_restricted_column_it_publishes() -> None:
    """Each restricted column is in its masked gold model through pii_mask, never raw."""
    for t in gen_gold_pii.pii_tables():
        sql = (ROOT / "models" / "gold" / f"{t['masked']}.sql").read_text()
        columns = {c["name"] for c in gold_yml()[t["masked"]]["columns"]}
        for c in t["columns"]:
            assert c["name"] in columns, (t["masked"], c["name"])
            assert re.search(rf"pii_mask\('{c['name']}'[^}}]*\}}\}} as {c['name']}\b", sql), (
                t["masked"],
                c["name"],
            )


def test_lf_tags_cover_every_lookup_column_with_a_spec_class() -> None:
    """A column without an LF-Tag is invisible to a role granted by tag (ADR 0039)."""
    restricted = restricted_spec_columns()
    for t in gen_gold_pii.pii_tables():
        tags = gen_gold_pii._lf_tags(t)
        tagged = {col: cls for cls, cols in tags.items() for col in cols}
        assert set(tagged) == {t["key"]} | {c["name"] for c in t["columns"]}
        assert tagged[t["key"]] == gen_gold_pii.KEY_TAG
        for c in t["columns"]:
            assert tagged[c["name"]] == restricted[c["name"]]
        assert set(tags) <= set(gen_gold_pii.RESTRICTED)


def test_lookups_are_tagged_under_prod_only() -> None:
    for name, text in gen_gold_pii.render().items():
        if name.endswith(".sql"):
            assert "'enabled': target.name == 'prod'" in text, name


def test_reconcile_checks_both_copies_of_every_lookup() -> None:
    truth = {m["name"]: m for m in yaml.safe_load(gen_silver_yml.render_truth())["models"]}
    for t in gen_gold_pii.pii_tables():
        tests = [
            next(iter(x.values()))
            for x in truth[f"truth_{t['table']}"]["data_tests"]
            if "gold_pii_matches_truth" in x
        ]
        assert len(tests) == 1, t["table"]
        args = tests[0]["arguments"]
        assert args["pii"] == f"ref('{t['model']}')"
        assert args["masked"] == f"ref('{t['masked']}')"
        assert args["columns"] == [c["name"] for c in t["columns"]]

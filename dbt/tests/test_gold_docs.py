"""Gold's descriptions (phase 4 D1, ADR 0042), without AWS: every gold model and column is
described, the spec-sourced text is generated and up to date, and every description fits a Glue
column comment."""

from __future__ import annotations

import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import gen_gold_docs  # noqa: E402


def gold_models() -> list[dict]:
    return yaml.safe_load(gen_gold_docs.GOLD_YML.read_text())["models"]


def test_spec_docs_are_up_to_date() -> None:
    assert gen_gold_docs.OUT.read_text() == gen_gold_docs.render(), (
        "models/gold/_spec_docs.md is out of date: run `uv run python scripts/gen_gold_docs.py`"
        " in dbt/"
    )


def test_every_gold_column_is_described() -> None:
    """An undescribed gold column fails CI, as an untyped one does (ADR 0037)."""
    docs = gen_gold_docs.blocks()
    missing = [
        f"{m['name']}.{c['name']}"
        for m in gold_models()
        for c in m["columns"]
        if not gen_gold_docs.resolve(c.get("description"), docs)
    ]
    assert not missing, f"gold columns without a description: {missing}"


def test_every_gold_model_is_described() -> None:
    assert all(gen_gold_docs.resolve(m.get("description")) for m in gold_models())


def test_doc_references_resolve() -> None:
    """Every doc() in _gold.yml names a generated block (dbt would refuse to parse otherwise,
    but only with AWS-free `dbt parse`; this says which column)."""
    docs = gen_gold_docs.blocks()
    for m in gold_models():
        for c in m["columns"]:
            for name in gen_gold_docs.DOC_RE.findall(c.get("description") or ""):
                assert name in docs, (m["name"], c["name"], name)


def test_descriptions_fit_a_glue_comment() -> None:
    """Glue keeps 255 characters of a column comment; persist_docs would cut the rest."""
    docs = gen_gold_docs.blocks()
    long = {
        f"{m['name']}.{c['name']}": len(text)
        for m in gold_models()
        for c in m["columns"]
        if len(text := gen_gold_docs.resolve(c.get("description"), docs))
        > gen_gold_docs.MAX_COLUMN_CHARS
    }
    assert not long, long


# How gold's models rename a spec column they carry through: the entity as a prefix
# (cards.type is dim_card.card_type, budgets.amount is mart_budget_period_spend.budget_amount).
PREFIX = {"accounts": "account", "budgets": "budget", "cards": "card", "merchants": "merchant"}


def test_spec_sourced_columns_keep_their_name_or_prefix_it() -> None:
    """A doc reference is the column's lineage: gold keeps the spec column's name or prefixes
    it with its entity. Catches a reference pasted onto the wrong column."""
    for m in gold_models():
        for c in m["columns"]:
            for name in gen_gold_docs.DOC_RE.findall(c.get("description") or ""):
                _, table, column = name.split("__")
                allowed = {column, f"{PREFIX.get(table, table)}_{column}"}
                assert c["name"] in allowed, (m["name"], c["name"], name)


def test_no_semicolon_in_column_descriptions() -> None:
    """The Iceberg comment post-hook (macros/iceberg_docs.sql) sends each description in an
    Athena DDL literal, and Athena refuses a query with a `;` before more text, even inside a
    literal. The macro fails the build on one; this says so before a build."""
    docs = gen_gold_docs.blocks()
    found = [
        f"{m['name']}.{c['name']}"
        for m in gold_models()
        for c in m["columns"]
        if ";" in gen_gold_docs.resolve(c.get("description"), docs)
    ]
    assert not found, found

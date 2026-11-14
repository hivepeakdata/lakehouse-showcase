"""Gold's spec-derived settings and properties, without AWS."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT.parent / "simulator" / "config" / "platforms.yml"


def _vars() -> dict:
    return yaml.safe_load((ROOT / "dbt_project.yml").read_text())["vars"]


def _transactions(spec: dict) -> dict:
    tables = spec["platforms"]["expense_product"]["tables"]
    return next(t for t in tables if t["name"] == "transactions")


def test_windows_match_the_spec() -> None:
    """The orphan and settlement windows are platforms.yml's, not hand-copied guesses."""
    spec = yaml.safe_load(SPEC.read_text())
    params = _transactions(spec)["params"]
    assert _vars()["max_delay_days"] == spec["corruption"]["late_arrival"]["delay_days"]["max"]
    assert _vars()["max_settle_days"] == max(
        params["clear_days"]["max"], params["cancel_days"]["max"]
    )


def test_every_gold_model_has_properties() -> None:
    props = yaml.safe_load((ROOT / "models" / "gold" / "_gold.yml").read_text())
    models = {m["name"] for m in props["models"]}
    files = {p.stem for p in (ROOT / "models" / "gold").glob("*.sql")}
    assert models == files


def test_every_fact_key_resolves_to_a_dimension() -> None:
    """Each *_key on fct_transactions has relationships, not_null and dimension_key_resolved."""
    props = yaml.safe_load((ROOT / "models" / "gold" / "_gold.yml").read_text())
    fct = next(m for m in props["models"] if m["name"] == "fct_transactions")
    keys = [c for c in fct["columns"] if c["name"].endswith("_key")]
    assert {c["name"] for c in keys} == {
        "account_key",
        "card_key",
        "budget_key",
        "user_key",
        "merchant_key",
    }
    for col in keys:
        names = {t if isinstance(t, str) else next(iter(t)) for t in col["data_tests"]}
        assert names == {"not_null", "relationships", "dimension_key_resolved"}, col["name"]

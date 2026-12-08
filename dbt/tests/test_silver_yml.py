"""The checked-in silver properties file matches the spec (D5), without AWS."""

import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import gen_silver_yml  # noqa: E402


def test_silver_yml_matches_the_spec() -> None:
    assert gen_silver_yml.OUT.read_text() == gen_silver_yml.render(), (
        "models/silver/_silver.yml is out of date: run `uv run python scripts/gen_silver_yml.py`"
    )


def test_truth_yml_matches_the_spec() -> None:
    assert gen_silver_yml.TRUTH_OUT.read_text() == gen_silver_yml.render_truth(), (
        "models/truth/_truth.yml is out of date: run `uv run python scripts/gen_silver_yml.py`"
    )


def test_truth_models_match_the_spec() -> None:
    """One copy per truth table, read once per reconcile by that table's tests (ADR 0024)."""
    expected = gen_silver_yml.render_truth_models()
    on_disk = {p.name: p.read_text() for p in gen_silver_yml.TRUTH_DIR.glob("truth_*.sql")}
    assert on_disk == expected, (
        "models/truth/truth_*.sql are out of date: run `uv run python scripts/gen_silver_yml.py`"
    )
    sources = {
        t["name"] for t in yaml.safe_load(gen_silver_yml.render_truth())["sources"][0]["tables"]
    }
    models = {m["name"] for m in yaml.safe_load(gen_silver_yml.render_truth())["models"]}
    assert models == {f"truth_{t}" for t in sources}
    assert {n.removesuffix(".sql") for n in expected} == models


def test_every_silver_model_has_properties() -> None:
    models = {m["name"] for m in yaml.safe_load(gen_silver_yml.OUT.read_text())["models"]}
    files = {p.stem for p in (ROOT / "models" / "silver").glob("*.sql")}
    assert models == files


def _model(name: str) -> dict:
    models = yaml.safe_load(gen_silver_yml.render())["models"]
    return next(m for m in models if m["name"] == name)


def _tests(model: dict, column: str) -> list:
    return next(c["data_tests"] for c in model["columns"] if c["name"] == column)


def test_listed_values_win_over_distribution_keys() -> None:
    status = _tests(_model("transactions_versions"), "status")
    assert status == [
        {"accepted_values": {"arguments": {"values": ["pending", "cleared", "canceled"]}}}
    ]
    country = _tests(_model("merchants_versions"), "country")[0]["accepted_values"]
    assert "other" not in country["arguments"]["values"]


def test_injected_nulls_get_fill_and_residual_tests() -> None:
    tests = _tests(_model("users_versions"), "email")
    assert {"filled_across_versions": {"arguments": {"key": "id"}}} in tests
    assert {"null_share_at_most": {"arguments": {"max_share": 0.001}}} in tests


def test_keys() -> None:
    changing = _model("cards_versions")
    assert {"unique_combination": {"arguments": {"columns": ["id", "updated_at"]}}} in changing[
        "data_tests"
    ]
    assert {"valid_history": {"arguments": {"key": "id"}}} in changing["data_tests"]
    assert _tests(_model("business_entities_versions"), "id") == ["unique", "not_null"]
    assert _tests(_model("cards"), "id") == ["unique", "not_null"]


def _truth_tests(table: str) -> list[dict]:
    models = yaml.safe_load(gen_silver_yml.render_truth())["models"]
    return next(m["data_tests"] for m in models if m["name"] == f"truth_{table}")


def _by_name(tests: list[dict]) -> dict[str, dict]:
    return {body["name"]: body["arguments"] for t in tests for body in t.values()}


def test_every_silver_table_is_reconciled() -> None:
    """Each spec table: its versions table and its current table against truth (D7)."""
    truth = yaml.safe_load(gen_silver_yml.render_truth())
    source = truth["sources"][0]
    assert source["schema"] == "lhs_truth"
    assert all("data_tests" not in t for t in source["tables"])  # tests read the copies
    silver = set()
    for model in truth["models"]:
        for args in _by_name(model["data_tests"]).values():
            if "silver" in args:  # gold_pii_matches_truth checks gold (test_gold_pii.py)
                silver.add(args["silver"])
    files = {p.stem for p in (ROOT / "models" / "silver").glob("*.sql")}
    assert silver == {f"ref('{f}')" for f in files}


def test_reconciliation_window_is_the_maximum_delay() -> None:
    tests = _by_name(_truth_tests("cards"))
    assert tests["truth_cards_versions"]["window_days"] == 5
    assert tests["truth_cards_versions"]["key"] == ["id", "updated_at"]
    assert tests["truth_cards_current"]["key"] == ["id"]
    assert tests["truth_cards_current"]["current"] is True
    assert "allowed" not in tests["truth_cards_versions"]  # no residual class: exact


def test_residual_classes_and_thresholds() -> None:
    tx = _by_name(_truth_tests("transactions"))
    assert tx["truth_transactions_versions"]["allowed"] == {
        "merchant_id": ["null"],
        "merchant_name": ["null", "case"],  # rebuilt from merchants.name via merchant_id
    }
    assert tx["truth_transactions_merchant_id_null_residuals"]["max_share"] == 0.003
    assert tx["truth_transactions_merchant_name_null_residuals"]["max_share"] == 0.003
    assert not any(n.startswith("truth_transactions_merchant_name_case") for n in tx)

    merchants = _by_name(_truth_tests("merchants"))
    assert merchants["truth_merchants_versions"]["allowed"] == {"name": ["case"]}
    # 2% noise x 2 of 5 variants change case x 1.5 tolerance
    assert merchants["truth_merchants_name_case_residuals"]["max_share"] == 0.012

    users = _by_name(_truth_tests("users"))
    assert users["truth_users_email_null_residuals"]["max_share"] == 0.001


def _spec() -> dict:
    return yaml.safe_load(gen_silver_yml.SPEC.read_text())


def _tx_columns(spec: dict) -> list[dict]:
    tables = spec["platforms"][gen_silver_yml.PLATFORM]["tables"]
    return next(t for t in tables if t["name"] == "transactions")["columns"]


def test_descriptor_classes_follow_the_source_columns() -> None:
    """merchant_name inherits null only from merchant_id's injection and case only from
    merchants.name's noise: without them, it must match truth exactly."""
    spec = _spec()
    spec["corruption"]["null_injection"] = [
        e for e in spec["corruption"]["null_injection"] if e["column"] != "merchant_id"
    ]
    spec["corruption"]["whitespace_and_case_noise"] = []
    assert "transactions" not in gen_silver_yml._residual_classes(spec)


def test_descriptor_without_a_referencing_id_is_an_error() -> None:
    spec = _spec()
    cols = _tx_columns(spec)
    del next(c for c in cols if c["name"] == "merchant_id")["references"]
    with pytest.raises(ValueError, match="merchant_id"):
        gen_silver_yml._residual_classes(spec)

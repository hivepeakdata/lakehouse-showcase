"""The checked-in silver properties file matches the spec (D5), without AWS."""

import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import gen_silver_yml  # noqa: E402


def test_silver_yml_matches_the_spec() -> None:
    assert gen_silver_yml.OUT.read_text() == gen_silver_yml.render(), (
        "models/silver/_silver.yml is out of date: run `uv run python scripts/gen_silver_yml.py`"
    )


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

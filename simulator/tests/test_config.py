"""Spec validation tests. These run without generating any data."""

import copy

import pytest
import yaml
from pydantic import ValidationError

from expense_sim.config import DEFAULT_SPEC_PATH, Spec, load_spec


@pytest.fixture(scope="module")
def raw_spec() -> dict:
    with open(DEFAULT_SPEC_PATH, encoding="utf-8") as f:
        return yaml.safe_load(f)


def _platform(raw: dict) -> dict:
    return raw["platforms"]["expense_product"]


def _table(raw: dict, name: str) -> dict:
    return next(t for t in _platform(raw)["tables"] if t["name"] == name)


def test_spec_loads():
    spec = load_spec()
    platform = spec.platforms["expense_product"]
    assert platform.generation_order[0] == "merchants"
    assert platform.table("transactions").primary_key == "id"


def test_every_reference_points_backwards_in_generation_order():
    platform = load_spec().platforms["expense_product"]
    position = {n: i for i, n in enumerate(platform.generation_order)}
    for table in platform.tables:
        for dep in table.dependencies:
            assert position[dep] < position[table.name], (table.name, dep)


def test_rejects_unknown_reference(raw_spec):
    raw = copy.deepcopy(raw_spec)
    col = next(c for c in _table(raw, "cards")["columns"] if c["name"] == "budget_id")
    col["references"]["table"] = "budget"  # typo
    with pytest.raises(ValidationError, match="unknown table budget"):
        Spec.model_validate(raw)


def test_rejects_child_before_parent(raw_spec):
    raw = copy.deepcopy(raw_spec)
    order = _platform(raw)["generation_order"]
    order.remove("cards")
    order.insert(order.index("budgets"), "cards")
    with pytest.raises(ValidationError, match="cards must come after budgets"):
        Spec.model_validate(raw)


def test_rejects_weights_not_summing_to_one(raw_spec):
    raw = copy.deepcopy(raw_spec)
    col = next(c for c in _table(raw, "cards")["columns"] if c["name"] == "type")
    col["distribution"] = {"virtual": 0.9, "physical": 0.2}
    with pytest.raises(ValidationError, match="weights sum to"):
        Spec.model_validate(raw)


def test_rejects_typo_in_column_key(raw_spec):
    raw = copy.deepcopy(raw_spec)
    col = next(c for c in _table(raw, "accounts")["columns"] if c["name"] == "name")
    col["nullabel"] = True
    with pytest.raises(ValidationError):
        Spec.model_validate(raw)


def test_rejects_lognormal_without_sigma(raw_spec):
    raw = copy.deepcopy(raw_spec)
    col = next(c for c in _table(raw, "accounts")["columns"] if c["name"] == "credit_limit")
    del col["distribution"]["sigma"]
    with pytest.raises(ValidationError, match="requires"):
        Spec.model_validate(raw)


def _params(raw: dict, table: str) -> dict:
    return _table(raw, table)["params"]


def test_rejects_misspelled_param_key(raw_spec):
    raw = copy.deepcopy(raw_spec)
    p = _params(raw, "business_entities")
    p["two_word_name_shar"] = p.pop("two_word_name_share")
    with pytest.raises(ValidationError, match="two_word_name_shar"):
        Spec.model_validate(raw)


def test_rejects_missing_param_key(raw_spec):
    raw = copy.deepcopy(raw_spec)
    del _params(raw, "merchants")["max_age_days"]
    with pytest.raises(ValidationError, match="max_age_days"):
        Spec.model_validate(raw)


def test_rejects_missing_params_block(raw_spec):
    raw = copy.deepcopy(raw_spec)
    del _table(raw, "accounts")["params"]
    with pytest.raises(ValidationError, match="trade_name_shorten_rate"):
        Spec.model_validate(raw)


def test_rejects_legal_suffix_weights_not_summing_to_one(raw_spec):
    raw = copy.deepcopy(raw_spec)
    _params(raw, "business_entities")["legal_suffix_weights"] = {"LLC": 1.0, "Inc.": 0.5}
    with pytest.raises(ValidationError, match="weights sum to"):
        Spec.model_validate(raw)


def test_rejects_out_of_range_param(raw_spec):
    raw = copy.deepcopy(raw_spec)
    _params(raw, "accounts")["trade_name_shorten_rate"] = 1.5
    with pytest.raises(ValidationError, match="trade_name_shorten_rate"):
        Spec.model_validate(raw)


def test_rejects_params_on_a_table_that_takes_none(raw_spec):
    raw = copy.deepcopy(raw_spec)
    _table(raw, "cards")["params"] = {"anything": 1}
    with pytest.raises(ValidationError, match="unexpected params"):
        Spec.model_validate(raw)

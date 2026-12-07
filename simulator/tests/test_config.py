"""Spec validation tests. These run without generating any data."""

import copy

import pytest
import yaml
from pydantic import ValidationError

from expense_sim import config
from expense_sim.config import DEFAULT_SPEC_PATH, Spec, TransactionParams, load_spec
from expense_sim.pools import OTHER_COUNTRIES
from tests.conftest import PLATFORM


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
    col = next(c for c in _table(raw, "transactions")["columns"] if c["name"] == "amount")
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


def test_rejects_params_on_a_table_that_takes_none(raw_spec, monkeypatch):
    # Every table has params since slice 4, so pretend merchants takes none.
    monkeypatch.delitem(config.TABLE_PARAMS, "merchants")
    raw = copy.deepcopy(raw_spec)
    with pytest.raises(ValidationError, match="unexpected params"):
        Spec.model_validate(raw)


@pytest.mark.parametrize(
    ("table", "key", "value", "message"),
    [
        ("budgets", "owner_role_weights", {"admin": 0.5, "cardholder": 0.5}, "must match"),
        ("cards", "cardholder_role_weights", {"admin": 0.5, "owner": 0.5}, "must match"),
        ("cards", "cancel_hazard_per_day", {"virtual": 0.001}, "must match"),
        ("cards", "reissue_on_expiry_share", {"virtual": 0.0, "physical": 1.5}, r"\[0, 1\]"),
        ("cards", "unfreeze_days", {"type": "uniform", "min": 1, "max": 14.5}, "whole-day"),
        ("budgets", "one_time_duration_days", {"type": "uniform", "min": 0, "max": 90}, ">= 1"),
    ],
)
def test_rejects_bad_budget_and_card_params(raw_spec, table, key, value, message):
    raw = copy.deepcopy(raw_spec)
    _params(raw, table)[key] = value
    with pytest.raises(ValidationError, match=message):
        Spec.model_validate(raw)


@pytest.mark.parametrize(
    ("key", "value", "message"),
    [
        ("band_factor", {"1-10": 1.0}, "must match"),
        ("industry_factor", {"54": 1.0, "99": 1.0}, "must match"),
        ("category_median_amount", {"meals": 35}, "must match"),
        ("weekday_factor", [1.0] * 6, "at least 7"),
        ("clear_days", {"type": "uniform", "min": 1, "max": 9}, "invariant 4"),
        ("refund_delay_days", {"type": "uniform", "min": 0, "max": 30}, ">= 1"),
        ("country_currency", {"US": "USD", "CA": "CAD"}, "misses"),
        ("currencies", {"CAD": {"usd_rate": 0.73, "decimals": 2}}, "without a rate"),
    ],
)
def test_rejects_bad_transaction_params(raw_spec, key, value, message):
    raw = copy.deepcopy(raw_spec)
    _params(raw, "transactions")[key] = value
    with pytest.raises(ValidationError, match=message):
        Spec.model_validate(raw)


def test_every_merchant_country_has_a_currency():
    """The catch-all "other" country is filled from a pool the spec can't see."""
    params = load_spec().platforms[PLATFORM].table("transactions").params_as(TransactionParams)
    assert set(OTHER_COUNTRIES) <= set(params.country_currency)


def test_merchant_country_values_are_the_drawn_countries():
    """`values` (silver's accepted values) is exactly what the generator can emit."""
    country = load_spec().platforms[PLATFORM].table("merchants").column("country")
    drawn = set(country.distribution) - {"other"} | set(OTHER_COUNTRIES)
    assert set(country.values) == drawn


def test_values_must_cover_the_distribution(raw_spec):
    raw = copy.deepcopy(raw_spec)
    status = next(c for c in _table(raw, "transactions")["columns"] if c["name"] == "status")
    status["values"] = ["pending", "cleared"]
    with pytest.raises(ValidationError, match="values miss drawn values"):
        Spec.model_validate(raw)


def test_other_is_a_real_value_without_a_pool(raw_spec):
    """merchants.category's "other" is a category, not a pool: `values` must list it."""
    raw = copy.deepcopy(raw_spec)
    category = next(c for c in _table(raw, "merchants")["columns"] if c["name"] == "category")
    category["values"] = [k for k in category["distribution"] if k != "other"]
    with pytest.raises(ValidationError, match=r"values miss drawn values \['other'\]"):
        Spec.model_validate(raw)


def _descriptor(corruption: dict) -> dict:
    return corruption["descriptor_noise"][0]


@pytest.mark.parametrize(
    ("edit", "message"),
    [
        (lambda c: c["late_arrival"].update(delay_days={"type": "uniform", "min": 1, "max": 5.5}),
         "whole-day"),
        (lambda c: c["late_arrival"].update(delay_days={"type": "uniform", "min": 0, "max": 5}),
         ">= 1"),
        (lambda c: c["schema_drift"][0].update({"from": "no_such_column"}), "unknown column"),
        (lambda c: c["schema_drift"][0].update(to="merchant_id"), "existing column"),
        (lambda c: c["schema_drift"][0].update(change="drop_column"), "rename_column"),
        (lambda c: c["null_injection"].append({"table": "users", "column": "nope", "rate": 0.1}),
         "unknown column"),
        (lambda c: c["null_injection"].append({"table": "users", "column": "id", "rate": 0.1}),
         "primary key"),
        (lambda c: c["whitespace_and_case_noise"].append(
            {"table": "transactions", "column": "amount", "rate": 0.1}), "string column"),
        (lambda c: c.update(whitespace_and_case_variants=[]), "needs whitespace_and_case_variants"),
        (lambda c: c.update(whitespace_and_case_variants=["upper", "upper"]), "repeats"),
        (lambda c: c.update(whitespace_and_case_variants=["shout"]), "upper"),
        (lambda c: _descriptor(c).update(prefixes={"": 0.5, "SQ *": 0.4}), "weights sum to"),
        (lambda c: _descriptor(c).update(max_length=4), "no room"),
        # Longest prefix 'PAYPAL *' (8) + '*' + 6-char reference = 15: no room at 15.
        (lambda c: _descriptor(c).update(max_length=15), "no room"),
        (lambda c: _descriptor(c).update(reference_length=14), "no room"),
        (lambda c: _descriptor(c).update(reference_length=0), "greater than 0"),
        (lambda c: _descriptor(c).update(column="merchant_id_x"), "unknown column"),
        (lambda c: c["schema_drift"][0].pop("contract_version"), "contract_version"),
        (lambda c: c["schema_drift"][0].update(contract_version="2.1"), "starts N.0"),
        (lambda c: c["schema_drift"][0].update(contract_version="1.0"), "starts N.0"),
        (lambda c: c["schema_drift"][0].update(contract_version="3.0"), "past the table's"),
    ],
)  # fmt: skip
def test_rejects_bad_corruption(raw_spec, edit, message):
    raw = copy.deepcopy(raw_spec)
    edit(raw["corruption"])
    with pytest.raises(ValidationError, match=message):
        Spec.model_validate(raw)


def test_descriptor_sizes_accept_one_character_of_name(raw_spec):
    raw = copy.deepcopy(raw_spec)
    _descriptor(raw["corruption"]).update(max_length=16)  # 8 + 7 + one name character
    Spec.model_validate(raw)


def test_descriptor_rate_switches_on_the_drift_date():
    """Owner decision (a): 30% raw descriptors before the rename, all of them from it on."""
    c = load_spec().corruption
    (desc,) = c.descriptor_noise
    (drift,) = c.schema_drift
    assert (desc.table, desc.column) == (drift.table, drift.from_)
    assert desc.rate_from is not None and desc.rate_from.date == drift.effective_date
    assert (desc.rate, desc.rate_from.rate) == (0.3, 1.0)


# --- Contracts (phase 3 slice 2: ADR 0036 versions, ADR 0038 pii classes) -------------------


def test_every_table_has_a_contract_version():
    for t in load_spec().platforms[PLATFORM].tables:
        assert config.parse_contract_version(t.contract_version) >= (1, 0), t.name


def test_transactions_is_v2_since_the_rename():
    """The 2024-07-01 rename is breaking (ADR 0036): it started transactions' major version 2."""
    spec = load_spec()
    (drift,) = spec.corruption.schema_drift
    assert drift.table == "transactions" and drift.contract_version == "2.0"
    assert spec.platforms[PLATFORM].table("transactions").contract_version.startswith("2.")


@pytest.mark.parametrize("bad", ["1", "1.0.0", "v1.0", "01.0", "1.x", ""])
def test_rejects_malformed_contract_version(raw_spec, bad):
    raw = copy.deepcopy(raw_spec)
    _table(raw, "users")["contract_version"] = bad
    with pytest.raises(ValidationError, match="major.minor"):
        Spec.model_validate(raw)


def test_rejects_a_table_without_contract_version(raw_spec):
    raw = copy.deepcopy(raw_spec)
    del _table(raw, "users")["contract_version"]
    with pytest.raises(ValidationError, match="contract_version"):
        Spec.model_validate(raw)


def test_pii_classes_are_phase3_d4s():
    """Exactly the classification the owner decided (phase 3 D4); everything else is none."""
    found = {
        f"{t.name}.{c.name}": c.pii
        for t in load_spec().platforms[PLATFORM].tables
        for c in t.columns
        if c.pii is not None
    }
    assert found == {
        "users.first_name": "direct",
        "users.last_name": "direct",
        "users.email": "direct",
        "business_entities.tax_id": "sensitive",
        "business_entities.legal_name": "quasi",
        "business_entities.duns_number": "quasi",
        "cards.last_four": "quasi",
    }


@pytest.mark.parametrize("bad", ["Direct", "secret", "none", True])
def test_rejects_unknown_pii_class(raw_spec, bad):
    raw = copy.deepcopy(raw_spec)
    col = next(c for c in _table(raw, "users")["columns"] if c["name"] == "email")
    col["pii"] = bad
    with pytest.raises(ValidationError, match="pii"):
        Spec.model_validate(raw)

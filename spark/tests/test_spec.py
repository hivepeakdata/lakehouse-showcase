"""The expected schemas bronze derives from platforms.yml (D3, D5). No Spark."""

from __future__ import annotations

from datetime import date

import pytest
import yaml

from lhs_bronze.spec import LINEAGE_COLUMNS, parse_spec
from tests.conftest import SPEC_PATH

META = ["_op", "_extracted_at", "_batch_id"]


def names(cols) -> list[str]:
    return [n for n, _ in cols]


def test_every_table_is_read(spec):
    assert set(spec.tables) == {
        "merchants",
        "business_entities",
        "accounts",
        "users",
        "account_user_memberships",
        "budgets",
        "cards",
        "transactions",
    }
    assert names(spec.metadata_columns) == META


def test_transactions_landing_columns_follow_the_rename_by_landing_day(spec):
    t = spec.table("transactions")
    before = names(t.landing_columns(date(2024, 6, 30), spec.metadata_columns))
    after = names(t.landing_columns(date(2024, 7, 1), spec.metadata_columns))
    assert "merchant_name" in before and "merchant_descriptor" not in before
    assert "merchant_descriptor" in after and "merchant_name" not in after
    assert before.index("merchant_name") == after.index("merchant_descriptor")
    assert before[-3:] == META == after[-3:]


def test_bronze_columns_keep_both_merchant_columns_then_metadata_then_lineage(spec):
    cols = names(spec.table("transactions").bronze_columns(spec.metadata_columns))
    i = cols.index("merchant_name")
    assert cols[i + 1] == "merchant_descriptor"
    assert cols[-7:] == META + names(LINEAGE_COLUMNS)
    assert len(cols) == len(set(cols))


def test_tables_without_drift_have_one_shape(spec):
    t = spec.table("accounts")
    assert t.landing_columns(date(2020, 1, 1), ()) == t.landing_columns(date(2026, 1, 1), ())


def _raw() -> dict:
    return yaml.safe_load(SPEC_PATH.read_text())


def test_drift_ignored_when_corruption_is_off():
    raw = _raw()
    raw["corruption"]["enabled"] = False
    spec = parse_spec(yaml.safe_dump(raw))
    assert spec.table("transactions").renames == ()


def test_unknown_data_type_is_refused():
    raw = _raw()
    raw["platforms"]["expense_product"]["tables"][0]["columns"][0]["data_type"] = "blob"
    with pytest.raises(ValueError, match="unknown data_type"):
        parse_spec(yaml.safe_dump(raw))


def test_rename_of_unknown_column_is_refused():
    raw = _raw()
    raw["corruption"]["schema_drift"][0]["from"] = "no_such_column"
    with pytest.raises(ValueError, match="rename of unknown column"):
        parse_spec(yaml.safe_dump(raw))

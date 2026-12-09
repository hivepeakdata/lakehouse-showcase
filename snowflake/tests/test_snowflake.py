"""No Snowflake, no AWS: the reading rules, the generated semantic view, the set-up files and the
fingerprint's Snowflake forms."""

from __future__ import annotations

import datetime as dt
import os
from decimal import Decimal

import pytest
import yaml
from lhs_agent.eval.score import score
from lhs_md import fingerprint as fp

from lhs_sf import config, cortex, semantic, setup

# --- reading an answer from a result ------------------------------------------------------------


@pytest.mark.parametrize(
    ("kind", "rows", "want"),
    [
        ("count", [[19]], "19"),
        ("count", [["2026-05", 61]], "61"),
        ("money", [[Decimal("90636.93")]], "90636.93"),
        ("rate", [[0.02851234]], "0.02851234"),
        ("date", [[dt.date(2026, 9, 8), 412]], "2026-09-08"),
        ("date", [[dt.datetime(2026, 9, 8, 0, 0), 412]], "2026-09-08"),
        ("month", [[dt.date(2026, 7, 1), Decimal("3.5")]], "2026-07"),
        ("month", [["2026-07", Decimal("3.5")]], "2026-07"),
        ("list", [["Adkins Design", Decimal(1)], ["Burke Robotics", Decimal(2)]],
         "Adkins Design | Burke Robotics"),
        ("money_list", [[dt.date(2026, 7, 1), Decimal("1.50")], [dt.date(2026, 8, 1), 2]],
         "1.50 | 2"),
    ],
)  # fmt: skip
def test_read_answer(kind, rows, want):
    assert cortex.read_answer(kind, rows) == (want, "")


def test_read_answer_refuses_the_wrong_shape():
    assert cortex.read_answer("count", [[1], [2]])[0] is None
    assert cortex.read_answer("count", [["text only"]])[0] is None
    assert cortex.read_answer("count", [[True]])[0] is None  # a boolean is not a count
    assert cortex.read_answer("date", [[5]])[0] is None
    assert cortex.read_answer("list", [])[0] is None


def test_a_read_answer_is_scored_by_the_same_rules():
    value, _ = cortex.read_answer("rate", [[0.0285123]])
    assert score("rate", "0.0285", f"text\nANSWER: {value}").correct
    value, _ = cortex.read_answer("list", [["7011"], ["7311"], ["8931"]])
    assert score("list", ["7011", "7311", "8931"], f"ANSWER: {value}").correct


def test_cost_at_list_price():
    u = cortex.CortexUsage(messages=1, warehouse_s=36.0)
    assert u.credits == pytest.approx(0.067 + 0.01)
    assert u.cost_usd == pytest.approx((0.067 + 0.01) * 3.0)


def test_jwt_account():
    assert cortex._account_for_jwt("myorg-lhs_trial") == "MYORG-LHS_TRIAL"
    assert cortex.base_url({"account": "myorg-lhs_trial"}) == (
        "https://myorg-lhs-trial.snowflakecomputing.com"
    )


# --- the semantic view ----------------------------------------------------------------------------

# Skipped locally without a parse; never in CI, which runs `dbt parse` first.
needs_dbt = pytest.mark.skipif(
    not (config.DBT_TARGET / "semantic_manifest.json").exists() and not os.environ.get("CI"),
    reason="run `cd dbt && uv run dbt parse` first",
)


@needs_dbt
def test_semantic_view_has_every_gold_table_column_and_metric():
    view = semantic.build()
    tables = {t["name"]: t for t in view["tables"]}
    assert len(tables) == 9
    n_cols = sum(
        len(t.get(k, []))
        for t in tables.values()
        for k in ("dimensions", "time_dimensions", "facts")
    )
    assert n_cols == 104
    assert all(
        c["description"]
        for t in tables.values()
        for k in ("dimensions", "time_dimensions", "facts")
        for c in t.get(k, [])
    )
    metrics = {m["name"] for t in tables.values() for m in t.get("metrics", [])}
    assert len(metrics) == 10 and {"spend", "refund_rate", "active_cards"} <= metrics
    joins = {(r["left_table"], r["right_table"]) for r in view["relationships"]}
    assert ("fct_transactions", "dim_account") in joins
    assert all(left != right for left, right in joins)


@needs_dbt
def test_ratio_metrics_divide_in_double():
    view = semantic.build()
    m = {m["name"]: m for t in view["tables"] for m in t.get("metrics", [])}
    assert m["refund_rate"]["expr"].startswith("CAST(SUM(")
    assert "AS DOUBLE) / NULLIF(CAST(SUM(" in m["refund_rate"]["expr"]


@needs_dbt
def test_semantic_yaml_is_up_to_date():
    assert config.SEMANTIC_YAML.read_text() == semantic.render()
    assert yaml.safe_load(config.SEMANTIC_YAML.read_text())["name"] == semantic.VIEW_NAME


# --- the set-up files ---------------------------------------------------------------------------


def test_setup_files_render_with_no_placeholder_left():
    values = {
        **setup.aws_values("123456789012"),
        "volume_external_id": "lhs_snowflake_ab12345",
        "sync_interval_seconds": 300,
        "cortex_public_key": "MIIB",
    }
    for name in ("10_trust.sql", "20_objects.sql"):
        stmts = setup.statements(setup.render(name, values))
        assert stmts and not any("${" in s for s in stmts)
    trust = setup.render("10_trust.sql", values)
    assert (
        "ALLOW_WRITES = FALSE" in trust
        and "s3://lhs-123456789012-lakehouse/warehouse/lhs_gold/" in trust
    )
    objects = setup.render("20_objects.sql", values)
    assert "ALLOWED_WRITE_OPERATIONS = NONE" in objects
    assert "ALLOWED_NAMESPACES = ('lhs_gold')" in objects


def test_tfvars():
    out = setup.tfvars({"iam_user_arns": ["arn:aws:iam::1:user/x"], "external_ids": ["a", "b"]})
    assert 'iam_user_arns = ["arn:aws:iam::1:user/x"]' in out
    assert 'external_ids  = ["a", "b"]' in out


def test_describe_flattens_json_values():
    out: dict[str, str] = {}
    setup._flatten(
        "STORAGE_LOCATION_1",
        '{"NAME":"lhs-gold","STORAGE_AWS_IAM_USER_ARN":"arn:aws:iam::1:user/x",'
        '"STORAGE_AWS_EXTERNAL_ID":"lhs_snowflake_ab"}',
        out,
    )
    assert out["STORAGE_AWS_IAM_USER_ARN"] == "arn:aws:iam::1:user/x"
    assert out["STORAGE_AWS_EXTERNAL_ID"] == "lhs_snowflake_ab"


# --- the fingerprint's Snowflake forms ----------------------------------------------------------


@pytest.mark.parametrize(
    ("type_name", "family"),
    [
        ("VARCHAR(134217728)", "text"),
        ("NUMBER(19,0)", "int"),
        ("NUMBER(18,2)", "decimal"),
        ("NUMBER(38,2)", "decimal"),
        ("FLOAT", "double"),
        ("BOOLEAN", "bool"),
        ("DATE", "date"),
        ("TIMESTAMP_NTZ(6)", "timestamp"),
    ],
)
def test_snowflake_families(type_name, family):
    assert fp.snowflake_family(type_name) == family


def test_unknown_snowflake_type_fails():
    with pytest.raises(ValueError):
        fp.snowflake_family("TIMESTAMP_LTZ(6)")


def test_snowflake_sql_shape():
    sql = fp.snowflake_sql([("a", "text"), ("b", "double")], 'LHS."lhs_gold"."t"')
    assert sql.startswith("SELECT COUNT(*), COALESCE(SUM(TO_NUMBER(SUBSTR(MD5(CONCAT_WS(CHR(31)")
    assert "BITSHIFTRIGHT" in sql and sql.endswith('FROM LHS."lhs_gold"."t"')
